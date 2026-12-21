"""
cli.py - Entry point: orchestrates Stage 1 -> Stage 2 -> Stage 3, then writes output.

Usage
-----
  python -m knot_shore init     [--chain NAME|PATH] [--seed N] --output ./output
  python -m knot_shore run      [--chain NAME|PATH] [--seed N] --output ./output
                                [--date YYYY-MM-DD] [--no-realism]
  python -m knot_shore backfill [--chain NAME|PATH] [--seed N] --output ./output
                                [--start-date YYYY-MM-DD | --end-date YYYY-MM-DD]
                                [--days N] [--no-realism]
  python -m knot_shore reports  [--chain NAME|PATH] --date YYYY-MM-DD --output ./output
  python -m knot_shore generate-chain --stores N --output PATH [--chain-id ID]
                                [--seed N] [--mix PROFILE=WEIGHT,...]
                                [--initial M] [--start YYYY-MM-DD]

--chain names a built-in chain (reference-8, the default, or knot-shore)
or the path to a chain folder or chain.yaml. --seed defaults to the
chain's seed. A store generates rows only on dates it is open.

Commands
--------
  init
    Generate dimension tables and the promotion schedule for the chain's
    calendar window (by default the whole supported range,
    CALENDAR_START to CALENDAR_END).
    Safe to re-run - skips files that already exist.

  run
    Resolve the eight target dates for the given anchor: the trailing
    seven-day window (anchor through anchor-6) plus the same calendar
    date one year prior.  Anchor defaults to today; override with --date.
    For each date: skip if exists -> Stage 1 -> Stage 2 (optional) ->
    Stage 3 -> write CSVs.
    Generate store reports for the anchor date only.
    Update manifest.json.

  backfill
    Generate a contiguous historical date range (no T-365). Defaults
    to the canonical 2024-01-01 through 2025-12-31 window. Anchor
    either edge with --start-date or --end-date (mutually exclusive)
    and length with --days. Reuses the same Stage 1 -> Stage 2 -> Stage 3
    pipeline as `run`; does not generate store reports.

  reports
    (Re-)generate store report files for a specific date.
    Requires daily CSV data to already exist for that date.

  generate-chain
    Write a chain.yaml of N stores from a profile mix and a seed (see
    chain_generator.py). Generates no data; pass the file to --chain.
"""

from __future__ import annotations

import argparse
import math
import sys
import time
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from types import ModuleType

import pandas as pd
import structlog

from knot_shore.chain import DEFAULT_CHAIN, Chain, ChainError, load_chain
from knot_shore.observability import configure_logging
from knot_shore.output import load_promotions, update_manifest

configure_logging()
logger = structlog.get_logger(__name__)


# ---------------------------------------------------------------------------
# Backfill defaults - canonical window 2024-01-01 through 2025-12-31.
# Two full calendar years: 366 days of 2024 (leap) plus 365 of 2025.
# ---------------------------------------------------------------------------

DEFAULT_BACKFILL_END_DATE = date(2025, 12, 31)
DEFAULT_BACKFILL_DAYS = 731


def resolve_backfill_dates(
    start_date: date | None,
    end_date: date | None,
    days: int,
) -> list[date]:
    """Resolve the contiguous list of dates for a backfill run.

    Exactly one of start_date or end_date may be provided. If neither
    is provided, the canonical end_date (DEFAULT_BACKFILL_END_DATE) is
    used. The window length is governed by `days`.

    The returned list is sorted ascending and strictly contiguous:
    no T-365 date, no gaps.

    Raises
    ------
    ValueError
        If both start_date and end_date are provided, or if days < 1.
    """
    if start_date is not None and end_date is not None:
        raise ValueError(
            "--start-date and --end-date are mutually exclusive."
        )
    if days < 1:
        raise ValueError(f"days must be a positive integer (got {days}).")

    if start_date is not None:
        anchor_start = start_date
        return [anchor_start + timedelta(days=i) for i in range(days)]

    anchor_end = end_date if end_date is not None else DEFAULT_BACKFILL_END_DATE
    # Inclusive of anchor_end, going back days-1 steps
    return [anchor_end - timedelta(days=days - 1 - i) for i in range(days)]


# ---------------------------------------------------------------------------
# Shared pipeline runner
# ---------------------------------------------------------------------------

def _run_pipeline(
    target_dates: list[date],
    promos_df: pd.DataFrame,
    seed: int,
    output_dir: Path,
    no_realism: bool,
    generate_reports_for: date | None,
    chain: Chain | None = None,
) -> list[date]:
    """Run Stage 1 -> 2 -> 3 for a list of target dates and write the output.

    Only the stores open on a date are generated for it. A date on which
    no store is open still gets its folder, with header-only files.

    Parameters
    ----------
    target_dates:
        Dates to process (in any order; each is checked for existence).
    promos_df:
        Full promotion schedule.
    seed:
        Global random seed.
    output_dir:
        Root output directory.
    no_realism:
        When True, skip Stage 2 (the bundled economic fixture is not read).
    generate_reports_for:
        If not None, generate store reports for this specific date after writing.
        Pass None to skip report generation.
    chain:
        The chain to generate (defaults to reference-8).

    Returns
    -------
    The dates that were freshly written (dates whose folder already
    existed are skipped and do not appear here).
    """
    from knot_shore import anomalies, realism  # noqa: PLC0415
    from knot_shore.config import DEPARTMENTS  # noqa: PLC0415
    from knot_shore.output import (  # noqa: PLC0415
        ANOMALY_LOG_COLUMNS,
        DEPT_OUTPUT_COLUMNS,
        daily_dir_for,
        write_daily,
    )
    from knot_shore.reports import generate_all_reports  # noqa: PLC0415
    from knot_shore.sales_generator import (  # noqa: PLC0415
        STORE_SUMMARY_COLUMNS,
        generate_day,
    )

    if chain is None:
        chain = load_chain()
    generated: list[date] = []

    # Long pipelines (notably `backfill`, which processes ~731 dates) emit
    # periodic progress at every PROGRESS_INTERVAL completed dates. Short
    # pipelines (`run`, 8 dates) stay below the threshold and emit nothing
    # - the existing started/complete events bookend them adequately.
    PROGRESS_INTERVAL = 25
    pipeline_start = time.monotonic()
    total = len(target_dates)

    def _maybe_emit_progress(i: int) -> None:
        completed = i + 1
        if total > PROGRESS_INTERVAL and completed % PROGRESS_INTERVAL == 0:
            logger.info(
                "backfill_progress",
                dates_completed=completed,
                dates_total=total,
                elapsed_ms=int((time.monotonic() - pipeline_start) * 1000),
            )

    for i, target_date in enumerate(target_dates):
        date_dir = daily_dir_for(output_dir, target_date)
        if date_dir.exists():
            logger.debug("date_skipped_exists", date=target_date.isoformat())
            if target_date == generate_reports_for:
                logger.info(
                    "reports_skipped",
                    date=target_date.isoformat(),
                    reason="daily_data_exists",
                    hint="use the reports command to re-render them",
                )
            _maybe_emit_progress(i)
            continue

        open_stores = chain.engine_stores(on=target_date)
        if not open_stores:
            # Nothing trades yet (or any more): an empty day, not a missing one.
            dept_df = pd.DataFrame(columns=DEPT_OUTPUT_COLUMNS)
            summary_df = pd.DataFrame(columns=STORE_SUMMARY_COLUMNS)
            anomaly_log_df = pd.DataFrame(columns=ANOMALY_LOG_COLUMNS)
        else:
            # Stage 1
            dept_df, summary_df = generate_day(
                target_date=target_date,
                stores=open_stores,
                departments=DEPARTMENTS,
                promos_df=promos_df,
                global_seed=seed,
                profiles=chain.profiles,
            )

            # Stage 2 (optional)
            if not no_realism and realism.is_available():
                dept_df, summary_df = realism.adjust(
                    dept_df=dept_df,
                    summary_df=summary_df,
                    target_date=target_date,
                    force_disable=False,
                )

            # Stage 3: anomaly injection, only ever into stores open today
            dept_df, summary_df, anomaly_log_df = anomalies.inject(
                dept_df=dept_df,
                summary_df=summary_df,
                target_date=target_date,
                global_seed=seed,
            )

        # Write CSVs
        written = write_daily(
            target_date=target_date,
            dept_df=dept_df,
            summary_df=summary_df,
            anomaly_log_df=anomaly_log_df,
            output_dir=output_dir,
        )

        if written:
            generated.append(target_date)

        # Store reports - only for the explicitly requested date
        if generate_reports_for is not None and target_date == generate_reports_for and written:
            generate_all_reports(
                target_date=target_date,
                dept_df=dept_df,
                summary_df=summary_df,
                promos_df=promos_df,
                output_dir=output_dir,
                anomaly_log_df=anomaly_log_df,
                chain=chain,
            )
            logger.info("reports_written", date=target_date.isoformat())

        _maybe_emit_progress(i)

    return generated


# ---------------------------------------------------------------------------
# Command: init
# ---------------------------------------------------------------------------

def cmd_init(
    seed: int | None,
    output_dir: Path,
    chain: Chain | None = None,
    rebuild_manifest: bool = False,
) -> None:
    """Write dim_stores, dim_departments, dim_calendar and the promotion schedule.

    The calendar covers the chain's window. The promotion schedule is
    drawn for the whole supported range and then cut to the window, so a
    date's promotions depend only on the seed, never on the window.
    """
    from knot_shore.dimensions import (  # noqa: PLC0415
        generate_dim_calendar,
        generate_dim_departments,
        generate_dim_stores,
    )
    from knot_shore.output import (  # noqa: PLC0415  # noqa: PLC0415
        _dates_on_disk,
        dimensions_exist,
        promotions_exist,
        read_manifest,
        require_manifest_for_existing_dates,
        write_dimensions,
        write_initial_manifest,
        write_promotions,
    )
    from knot_shore.promotions import generate_promotions  # noqa: PLC0415

    require_manifest_for_existing_dates(output_dir, rebuild_manifest)

    chain = chain if chain is not None else load_chain()
    seed = chain.seed if seed is None else seed
    window = chain.calendar

    if dimensions_exist(output_dir):
        logger.info("dimensions_skipped_exist", command="init")
    else:
        logger.info("dimensions_generating", command="init", chain=chain.chain_id)
        stores_df = generate_dim_stores(chain)
        depts_df = generate_dim_departments()
        calendar_df = generate_dim_calendar(window.start, window.end)
        write_dimensions(stores_df, depts_df, calendar_df, output_dir)

    if promotions_exist(output_dir):
        logger.info("promotions_skipped_exist", command="init")
    else:
        logger.info("promotions_generating", command="init", seed=seed)
        promos_df = generate_promotions(seed=seed)
        promos_df = promos_df[
            (promos_df["end_date"] >= window.start) & (promos_df["start_date"] <= window.end)
        ].reset_index(drop=True)
        write_promotions(promos_df, output_dir)
        logger.info(
            "promotions_generated",
            command="init",
            promo_count=len(promos_df),
        )

    if read_manifest(output_dir) is None and _dates_on_disk(output_dir):
        # --rebuild-manifest was passed: leave the manifest absent so the next
        # run with the flag rebuilds the dates and counts from the folders.
        logger.info("manifest_left_for_rebuild", command="init")
    elif write_initial_manifest(output_dir, seed, chain.chain_id, chain.definition_sha256):
        logger.info("manifest_written", command="init", chain=chain.chain_id)

    logger.info("init_complete", command="init")


# ---------------------------------------------------------------------------
# Command: run
# ---------------------------------------------------------------------------

def cmd_run(
    seed: int | None,
    output_dir: Path,
    anchor: date,
    no_realism: bool,
    rebuild_manifest: bool = False,
    chain: Chain | None = None,
) -> None:
    from knot_shore import realism  # noqa: PLC0415
    from knot_shore.date_resolver import (  # noqa: PLC0415
        check_initialised_range,
        check_supported_range,
        resolve_required_dates,
    )
    from knot_shore.output import (  # noqa: PLC0415
        calendar_range,
        dimensions_exist,
        load_promotions,
        promotions_exist,
        update_manifest,
    )

    chain = chain if chain is not None else load_chain()
    seed = chain.seed if seed is None else seed
    target_dates = resolve_required_dates(anchor)
    _check_chain_range(target_dates, chain, check_supported_range)
    _require_init(output_dir, dimensions_exist, promotions_exist)
    check_initialised_range(target_dates, *calendar_range(output_dir))
    _require_same_chain(output_dir, chain)

    promos_df = load_promotions(output_dir)

    use_realism = _check_realism(no_realism, realism)
    _require_same_provenance(
        output_dir, chain, seed, realism.provenance(no_realism), rebuild_manifest
    )

    generated = _run_pipeline(
        target_dates=target_dates,
        promos_df=promos_df,
        seed=seed,
        output_dir=output_dir,
        no_realism=no_realism,
        generate_reports_for=anchor,
        chain=chain,
    )

    update_manifest(
        output_dir=output_dir,
        run_dates=target_dates,
        realism_active=use_realism,
        global_seed=seed,
        command="run",
        rebuild=rebuild_manifest,
        realism_provenance=realism.provenance(no_realism),
        chain_id=chain.chain_id,
        chain_definition_sha256=chain.definition_sha256,
    )

    logger.info(
        "run_complete",
        command="run",
        dates_generated=len(generated),
        dates_attempted=len(target_dates),
    )


# ---------------------------------------------------------------------------
# Command: backfill
# ---------------------------------------------------------------------------

def cmd_backfill(
    seed: int | None,
    output_dir: Path,
    start_date: date | None,
    end_date: date | None,
    days: int,
    no_realism: bool,
    rebuild_manifest: bool = False,
    chain: Chain | None = None,
) -> None:
    """Generate a contiguous range of dates for historical backfill.

    Reuses the same _run_pipeline that cmd_run uses; differs only in
    the date list (purely contiguous, no T-365) and in not generating
    store reports.

    Default window when neither start_date nor end_date is provided:
    DEFAULT_BACKFILL_END_DATE (2025-12-31) ending, DEFAULT_BACKFILL_DAYS
    (731) length, producing 2024-01-01 through 2025-12-31.
    """
    from knot_shore import realism  # noqa: PLC0415
    from knot_shore.date_resolver import (  # noqa: PLC0415
        check_initialised_range,
        check_supported_range,
    )
    from knot_shore.output import (  # noqa: PLC0415
        calendar_range,
        dimensions_exist,
        promotions_exist,
    )

    chain = chain if chain is not None else load_chain()
    seed = chain.seed if seed is None else seed
    target_dates = resolve_backfill_dates(
        start_date=start_date, end_date=end_date, days=days
    )
    _check_chain_range(target_dates, chain, check_supported_range)
    _require_init(output_dir, dimensions_exist, promotions_exist)
    check_initialised_range(target_dates, *calendar_range(output_dir))
    _require_same_chain(output_dir, chain)

    promos_df = load_promotions(output_dir)
    use_realism = _check_realism(no_realism, realism)
    _require_same_provenance(
        output_dir, chain, seed, realism.provenance(no_realism), rebuild_manifest
    )

    logger.info(
        "backfill_started",
        command="backfill",
        chain=chain.chain_id,
        target_date_count=len(target_dates),
        start_date=target_dates[0].isoformat(),
        end_date=target_dates[-1].isoformat(),
    )

    generated = _run_pipeline(
        target_dates=target_dates,
        promos_df=promos_df,
        seed=seed,
        output_dir=output_dir,
        no_realism=no_realism,
        generate_reports_for=None,
        chain=chain,
    )

    update_manifest(
        output_dir=output_dir,
        run_dates=target_dates,
        realism_active=use_realism,
        global_seed=seed,
        command="backfill",
        rebuild=rebuild_manifest,
        realism_provenance=realism.provenance(no_realism),
        chain_id=chain.chain_id,
        chain_definition_sha256=chain.definition_sha256,
    )

    logger.info(
        "backfill_complete",
        command="backfill",
        dates_generated=len(generated),
        dates_attempted=len(target_dates),
    )


# ---------------------------------------------------------------------------
# Command: reports
# ---------------------------------------------------------------------------

def cmd_reports(anchor: date, output_dir: Path, chain: Chain | None = None) -> None:
    from knot_shore.output import daily_dir_for, load_promotions  # noqa: PLC0415
    from knot_shore.reports import generate_all_reports  # noqa: PLC0415

    daily_dir = daily_dir_for(output_dir, anchor)
    date_str = anchor.isoformat()

    if not daily_dir.exists():
        logger.error(
            "daily_data_missing",
            date=date_str,
            path=str(daily_dir),
            hint="run 'python -m knot_shore run' first",
        )
        sys.exit(1)

    dept_df = pd.read_csv(daily_dir / "department_sales.csv", encoding="utf-8")
    summary_df = pd.read_csv(daily_dir / "store_summary.csv", encoding="utf-8")

    anomaly_path = daily_dir / "anomaly_log.csv"
    anomaly_log_df = (
        pd.read_csv(anomaly_path, encoding="utf-8")
        if anomaly_path.exists()
        else pd.DataFrame()
    )

    promos_df = (
        load_promotions(output_dir)
        if _promotions_exist(output_dir)
        else pd.DataFrame()
    )

    chain = chain if chain is not None else load_chain()
    _require_same_chain(output_dir, chain)

    generate_all_reports(
        target_date=anchor,
        dept_df=dept_df,
        summary_df=summary_df,
        promos_df=promos_df,
        output_dir=output_dir,
        anomaly_log_df=anomaly_log_df,
        chain=chain,
    )
    logger.info("reports_written", command="reports", date=date_str)


# ---------------------------------------------------------------------------
# Command: generate-chain
# ---------------------------------------------------------------------------

def cmd_generate_chain(
    output: Path,
    n_stores: int,
    seed: int,
    chain_id: str | None = None,
    mix: dict[str, float] | None = None,
    initial: int | None = None,
    start: date | None = None,
) -> Path:
    """Write a generated chain.yaml to output (a file path or a folder). Never overwrites."""
    from knot_shore.chain import CHAIN_FILE  # noqa: PLC0415
    from knot_shore.chain_generator import (  # noqa: PLC0415
        DEFAULT_START,
        chain_to_yaml,
        generate_chain,
    )

    path = output / CHAIN_FILE if output.is_dir() or not output.suffix else output
    if path.exists():
        raise ChainError(f"{path} already exists; choose another path")
    try:
        definition = generate_chain(
            chain_id=chain_id or f"generated-{n_stores}",
            n_stores=n_stores,
            seed=seed,
            mix=mix,
            initial=initial,
            start=start or DEFAULT_START,
        )
    except (ValueError, KeyError) as exc:
        raise ChainError(str(exc)) from None
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(chain_to_yaml(definition), encoding="utf-8", newline="\n")
    logger.info(
        "chain_generated",
        command="generate-chain",
        path=str(path),
        stores=n_stores,
        chain=definition.chain_id,
    )
    return path


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _require_init(
    output_dir: Path,
    dimensions_exist: Callable[[Path], bool],
    promotions_exist: Callable[[Path], bool],
) -> None:
    """Exit with an error if init has not been run."""
    if not dimensions_exist(output_dir):
        logger.error(
            "dimensions_missing",
            path=str(output_dir),
            hint="run 'python -m knot_shore init' first",
        )
        sys.exit(1)
    if not promotions_exist(output_dir):
        logger.error(
            "promotions_missing",
            path=str(output_dir),
            hint="run 'python -m knot_shore init' first",
        )
        sys.exit(1)


def _check_chain_range(
    dates: list[date], chain: Chain, check: Callable[..., None]
) -> None:
    """Refuse dates outside the chain's calendar window."""
    from knot_shore.config import CALENDAR_END, CALENDAR_START  # noqa: PLC0415

    window = chain.calendar
    if (window.start, window.end) == (CALENDAR_START, CALENDAR_END):
        check(dates)
    else:
        check(dates, window.start, window.end, f"chain {chain.chain_id!r}'s calendar")


def _require_same_chain(output_dir: Path, chain: Chain) -> None:
    """Refuse to add a chain's dates to a folder initialised for another chain.

    dim_stores is written once by init; generating a different store list
    into the same folder would leave daily files that disagree with it.
    """
    from knot_shore.output import initialised_store_ids  # noqa: PLC0415

    folder_ids = sorted(initialised_store_ids(output_dir))
    if folder_ids != chain.store_ids():
        raise ChainError(
            f"output folder {output_dir} was initialised for a different chain: its "
            f"dim_stores has {len(folder_ids)} stores, chain {chain.chain_id!r} has "
            f"{len(chain.stores)}. Pass the --chain used for init, or init a fresh folder."
        )


def _require_same_provenance(
    output_dir: Path,
    chain: Chain,
    seed: int,
    realism_provenance: dict[str, str | None],
    rebuild: bool = False,
) -> None:
    """Refuse a run that differs from the manifest in chain, seed or realism source."""
    from knot_shore.output import check_provenance  # noqa: PLC0415

    check_provenance(
        output_dir,
        chain_id=chain.chain_id,
        chain_definition_sha256=chain.definition_sha256,
        seed=seed,
        realism_provenance=realism_provenance,
        rebuild=rebuild,
    )


def _check_realism(no_realism: bool, realism_module: ModuleType) -> bool:
    """Log realism engine status and return whether it is active."""
    use_realism = (not no_realism) and realism_module.is_available()
    if use_realism:
        logger.info("realism_engine_active", stage=2)
    else:
        logger.info(
            "realism_engine_skipped",
            stage=2,
            reason="cli_flag" if no_realism else "engine_unavailable",
        )
    return use_realism


def _promotions_exist(output_dir: Path) -> bool:
    return (output_dir / "promotions" / "promotions.csv").exists()


# ---------------------------------------------------------------------------
# Argument parser and main
# ---------------------------------------------------------------------------

def _positive_int(raw: str) -> int:
    """argparse type for --days, so a bad value is a usage error not a traceback."""
    value = int(raw)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be a positive integer (got {value})")
    return value


def _iso_date(raw: str) -> date:
    """argparse type for date options, with a message that names the format."""
    try:
        return date.fromisoformat(raw)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"expected a date as YYYY-MM-DD (got {raw!r})"
        ) from None


def _mix(raw: str) -> dict[str, float]:
    """argparse type for --mix: comma-separated profile=weight pairs."""
    mix: dict[str, float] = {}
    for part in raw.split(","):
        name, sep, weight = part.partition("=")
        try:
            value = float(weight)
        except ValueError:
            value = -1.0
        if not sep or not name.strip() or not math.isfinite(value) or value <= 0:
            raise argparse.ArgumentTypeError(
                f"expected profile=weight pairs with positive weights (got {raw!r})"
            )
        mix[name.strip()] = value
    return mix


def _seed(raw: str) -> int:
    """argparse type for --seed: random streams are keyed on non-negative integers."""
    value = int(raw)
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be a non-negative integer (got {value})")
    return value


_CHAIN_HELP = (
    f"Chain to generate: a built-in name or the path to a chain folder or "
    f"chain.yaml (default {DEFAULT_CHAIN})."
)
_SEED_HELP = "Global random seed (default: the chain's seed)."


def _add_chain(p: argparse.ArgumentParser) -> None:
    p.add_argument("--chain", default=DEFAULT_CHAIN, metavar="NAME|PATH", help=_CHAIN_HELP)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m knot_shore",
        description="Knot Shore Grocery - daily operational data generator.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # ---- init ----
    init_p = sub.add_parser("init", help="Generate dimensions and promotion schedule.")
    _add_chain(init_p)
    init_p.add_argument("--seed", type=_seed, default=None, help=_SEED_HELP)
    init_p.add_argument("--output", type=Path, default=Path("./output"), help="Output directory.")
    init_p.add_argument(
        "--rebuild-manifest",
        action="store_true",
        default=False,
        help=(
            "Allow init in a folder that holds date folders but has lost its "
            "manifest.json; the manifest is then rebuilt by the next run or backfill "
            "that also passes this flag."
        ),
    )

    # ---- run ----
    run_p = sub.add_parser(
        "run",
        help=(
            "Generate daily data for the anchor date, the six preceding days, "
            "and the same calendar date one year prior (eight dates total)."
        ),
    )
    _add_chain(run_p)
    run_p.add_argument("--seed", type=_seed, default=None, help=_SEED_HELP)
    run_p.add_argument("--output", type=Path, default=Path("./output"))
    run_p.add_argument(
        "--date",
        type=_iso_date,
        default=None,
        help="Override anchor date (YYYY-MM-DD). Defaults to today.",
    )
    run_p.add_argument(
        "--no-realism",
        action="store_true",
        default=False,
        help="Disable the Stage 2 realism engine, so the bundled economic fixture is not read.",
    )
    run_p.add_argument(
        "--rebuild-manifest",
        action="store_true",
        default=False,
        help=(
            "Force a full re-scan of every previously generated date when "
            "updating manifest.json (use when the manifest has drifted "
            "from on-disk state)."
        ),
    )

    # ---- backfill ----
    bf_p = sub.add_parser(
        "backfill",
        help=(
            "Generate a contiguous historical date range. Defaults to the "
            "canonical 2024-01-01 through 2025-12-31 window. Useful for "
            "populating downstream pipeline fixtures in one invocation."
        ),
    )
    _add_chain(bf_p)
    bf_p.add_argument("--seed", type=_seed, default=None, help=_SEED_HELP)
    bf_p.add_argument("--output", type=Path, default=Path("./output"))

    # Mutually exclusive group for start vs end date - argparse handles the
    # "both provided" rejection automatically.
    bf_anchor = bf_p.add_mutually_exclusive_group()
    bf_anchor.add_argument(
        "--start-date",
        type=_iso_date,
        default=None,
        help=(
            "First date of the range (YYYY-MM-DD). The range extends forward "
            "by --days. Mutually exclusive with --end-date."
        ),
    )
    bf_anchor.add_argument(
        "--end-date",
        type=_iso_date,
        default=None,
        help=(
            "Last date of the range (YYYY-MM-DD). The range extends backward "
            "by --days. Defaults to 2025-12-31. Mutually exclusive with "
            "--start-date."
        ),
    )
    bf_p.add_argument(
        "--days",
        type=_positive_int,
        default=DEFAULT_BACKFILL_DAYS,
        help=f"Length of the range in days (default {DEFAULT_BACKFILL_DAYS}).",
    )
    bf_p.add_argument(
        "--no-realism",
        action="store_true",
        default=False,
        help="Disable the Stage 2 realism engine, so the bundled economic fixture is not read.",
    )
    bf_p.add_argument(
        "--rebuild-manifest",
        action="store_true",
        default=False,
        help=(
            "Force a full re-scan of every previously generated date when "
            "updating manifest.json (use when the manifest has drifted "
            "from on-disk state)."
        ),
    )

    # ---- reports ----
    rep_p = sub.add_parser("reports", help="(Re-)generate store reports for a date.")
    _add_chain(rep_p)
    rep_p.add_argument(
        "--date",
        type=_iso_date,
        required=True,
        help="Date to generate reports for (YYYY-MM-DD).",
    )
    rep_p.add_argument("--output", type=Path, default=Path("./output"))

    # ---- generate-chain ----
    gen_p = sub.add_parser(
        "generate-chain",
        help="Write a chain.yaml of N stores from a profile mix and a seed.",
    )
    gen_p.add_argument("--stores", type=_positive_int, required=True, help="Number of stores.")
    gen_p.add_argument(
        "--output", type=Path, required=True,
        help="chain.yaml path, or a folder to write chain.yaml into. Never overwritten.",
    )
    gen_p.add_argument("--chain-id", default=None, help="Chain id (default generated-N).")
    gen_p.add_argument("--seed", type=_seed, default=42, help="Layout seed, also the chain's seed.")
    gen_p.add_argument(
        "--mix", type=_mix, default=None, metavar="PROFILE=WEIGHT,...",
        help="Profile weights (default suburban-family=2,urban-dense=1,value-market=1).",
    )
    gen_p.add_argument(
        "--initial", type=_positive_int, default=None,
        help="Stores open on --start; the rest open evenly through the calendar (default all).",
    )
    gen_p.add_argument(
        "--start", type=_iso_date, default=None,
        help="Date the initial stores open (default 2024-01-01).",
    )

    return parser


def main(argv: list[str] | None = None) -> None:
    from knot_shore.date_resolver import DateOutOfRangeError  # noqa: PLC0415
    from knot_shore.output import ProvenanceError  # noqa: PLC0415

    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        _dispatch(args)
    except (DateOutOfRangeError, ChainError, ProvenanceError) as exc:
        parser.error(str(exc))


def _dispatch(args: argparse.Namespace) -> None:
    if args.command == "generate-chain":
        cmd_generate_chain(
            output=args.output,
            n_stores=args.stores,
            seed=args.seed,
            chain_id=args.chain_id,
            mix=args.mix,
            initial=args.initial,
            start=args.start,
        )
        return

    chain = load_chain(args.chain)

    if args.command == "init":
        cmd_init(
            seed=args.seed,
            output_dir=args.output,
            chain=chain,
            rebuild_manifest=args.rebuild_manifest,
        )

    elif args.command == "run":
        anchor = args.date or date.today()
        cmd_run(
            seed=args.seed,
            output_dir=args.output,
            anchor=anchor,
            no_realism=args.no_realism,
            rebuild_manifest=args.rebuild_manifest,
            chain=chain,
        )

    elif args.command == "backfill":
        cmd_backfill(
            seed=args.seed,
            output_dir=args.output,
            start_date=args.start_date,
            end_date=args.end_date,
            days=args.days,
            no_realism=args.no_realism,
            rebuild_manifest=args.rebuild_manifest,
            chain=chain,
        )

    elif args.command == "reports":
        cmd_reports(anchor=args.date, output_dir=args.output, chain=chain)


if __name__ == "__main__":
    main()
