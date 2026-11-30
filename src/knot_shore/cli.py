"""
cli.py - Entry point: orchestrates Stage 1 -> Stage 2 -> Stage 3, then writes output.

Usage
-----
  python -m knot_shore init     --seed 42 --output ./output
  python -m knot_shore run      --seed 42 --output ./output [--date YYYY-MM-DD] [--no-realism]
  python -m knot_shore backfill --seed 42 --output ./output
                                [--start-date YYYY-MM-DD | --end-date YYYY-MM-DD]
                                [--days N] [--no-realism]
  python -m knot_shore reports  --date YYYY-MM-DD --output ./output

Commands
--------
  init
    Generate dimension tables and the promotion schedule for the whole
    supported range (CALENDAR_START to CALENDAR_END).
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
"""

from __future__ import annotations

import argparse
import sys
import time
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from types import ModuleType

import pandas as pd
import structlog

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
) -> list[date]:
    """Run Stage 1 -> 2 -> 3 for a list of target dates and write the output.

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
        When True, skip Stage 2 even if DB is configured.
    generate_reports_for:
        If not None, generate store reports for this specific date after writing.
        Pass None to skip report generation.

    Returns
    -------
    The dates that were freshly written (dates whose folder already
    existed are skipped and do not appear here).
    """
    from knot_shore import anomalies, realism  # noqa: PLC0415
    from knot_shore.config import DEPARTMENTS, STORES  # noqa: PLC0415
    from knot_shore.output import daily_dir_for, write_daily  # noqa: PLC0415
    from knot_shore.reports import generate_all_reports  # noqa: PLC0415
    from knot_shore.sales_generator import generate_day  # noqa: PLC0415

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

        # Stage 1
        dept_df, summary_df = generate_day(
            target_date=target_date,
            stores=STORES,
            departments=DEPARTMENTS,
            promos_df=promos_df,
            global_seed=seed,
        )

        # Stage 2 (optional)
        if not no_realism and realism.is_available():
            dept_df, summary_df = realism.adjust(
                dept_df=dept_df,
                summary_df=summary_df,
                target_date=target_date,
                force_disable=False,
            )

        # Stage 3: anomaly injection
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
            )
            logger.info("reports_written", date=target_date.isoformat())

        _maybe_emit_progress(i)

    return generated


# ---------------------------------------------------------------------------
# Command: init
# ---------------------------------------------------------------------------

def cmd_init(seed: int, output_dir: Path) -> None:
    from knot_shore.dimensions import (  # noqa: PLC0415
        generate_dim_calendar,
        generate_dim_departments,
        generate_dim_stores,
    )
    from knot_shore.output import (  # noqa: PLC0415
        dimensions_exist,
        promotions_exist,
        write_dimensions,
        write_promotions,
    )
    from knot_shore.promotions import generate_promotions  # noqa: PLC0415

    if dimensions_exist(output_dir):
        logger.info("dimensions_skipped_exist", command="init")
    else:
        logger.info("dimensions_generating", command="init")
        stores_df = generate_dim_stores()
        depts_df = generate_dim_departments()
        calendar_df = generate_dim_calendar()
        write_dimensions(stores_df, depts_df, calendar_df, output_dir)

    if promotions_exist(output_dir):
        logger.info("promotions_skipped_exist", command="init")
    else:
        logger.info("promotions_generating", command="init", seed=seed)
        promos_df = generate_promotions(seed=seed)
        write_promotions(promos_df, output_dir)
        logger.info(
            "promotions_generated",
            command="init",
            promo_count=len(promos_df),
        )

    logger.info("init_complete", command="init")


# ---------------------------------------------------------------------------
# Command: run
# ---------------------------------------------------------------------------

def cmd_run(
    seed: int,
    output_dir: Path,
    anchor: date,
    no_realism: bool,
    rebuild_manifest: bool = False,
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

    target_dates = resolve_required_dates(anchor)
    check_supported_range(target_dates)
    _require_init(output_dir, dimensions_exist, promotions_exist)
    check_initialised_range(target_dates, *calendar_range(output_dir))

    promos_df = load_promotions(output_dir)

    use_realism = _check_realism(no_realism, realism)

    generated = _run_pipeline(
        target_dates=target_dates,
        promos_df=promos_df,
        seed=seed,
        output_dir=output_dir,
        no_realism=no_realism,
        generate_reports_for=anchor,
    )

    update_manifest(
        output_dir=output_dir,
        run_dates=target_dates,
        realism_active=use_realism,
        global_seed=seed,
        command="run",
        rebuild=rebuild_manifest,
        realism_provenance=realism.provenance(no_realism),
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
    seed: int,
    output_dir: Path,
    start_date: date | None,
    end_date: date | None,
    days: int,
    no_realism: bool,
    rebuild_manifest: bool = False,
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

    target_dates = resolve_backfill_dates(
        start_date=start_date, end_date=end_date, days=days
    )
    check_supported_range(target_dates)
    _require_init(output_dir, dimensions_exist, promotions_exist)
    check_initialised_range(target_dates, *calendar_range(output_dir))

    promos_df = load_promotions(output_dir)
    use_realism = _check_realism(no_realism, realism)

    logger.info(
        "backfill_started",
        command="backfill",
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
    )

    update_manifest(
        output_dir=output_dir,
        run_dates=target_dates,
        realism_active=use_realism,
        global_seed=seed,
        command="backfill",
        rebuild=rebuild_manifest,
        realism_provenance=realism.provenance(no_realism),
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

def cmd_reports(anchor: date, output_dir: Path) -> None:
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

    generate_all_reports(
        target_date=anchor,
        dept_df=dept_df,
        summary_df=summary_df,
        promos_df=promos_df,
        output_dir=output_dir,
        anomaly_log_df=anomaly_log_df,
    )
    logger.info("reports_written", command="reports", date=date_str)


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


def _seed(raw: str) -> int:
    """argparse type for --seed: random streams are keyed on non-negative integers."""
    value = int(raw)
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be a non-negative integer (got {value})")
    return value


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m knot_shore",
        description="Knot Shore Grocery - daily operational data generator.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # ---- init ----
    init_p = sub.add_parser("init", help="Generate dimensions and promotion schedule.")
    init_p.add_argument("--seed", type=_seed, default=42, help="Global random seed (default 42).")
    init_p.add_argument("--output", type=Path, default=Path("./output"), help="Output directory.")

    # ---- run ----
    run_p = sub.add_parser(
        "run",
        help=(
            "Generate daily data for the anchor date, the six preceding days, "
            "and the same calendar date one year prior (eight dates total)."
        ),
    )
    run_p.add_argument("--seed", type=_seed, default=42)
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
        help="Disable Stage 2 realism engine even if KNOT_SHORE_DB_URL is set.",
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
    bf_p.add_argument("--seed", type=_seed, default=42)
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
        help="Disable Stage 2 realism engine even if KNOT_SHORE_DB_URL is set.",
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
    rep_p.add_argument(
        "--date",
        type=_iso_date,
        required=True,
        help="Date to generate reports for (YYYY-MM-DD).",
    )
    rep_p.add_argument("--output", type=Path, default=Path("./output"))

    return parser


def main(argv: list[str] | None = None) -> None:
    from knot_shore.date_resolver import DateOutOfRangeError  # noqa: PLC0415

    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        _dispatch(args)
    except DateOutOfRangeError as exc:
        parser.error(str(exc))


def _dispatch(args: argparse.Namespace) -> None:
    if args.command == "init":
        cmd_init(seed=args.seed, output_dir=args.output)

    elif args.command == "run":
        anchor = args.date or date.today()
        cmd_run(
            seed=args.seed,
            output_dir=args.output,
            anchor=anchor,
            no_realism=args.no_realism,
            rebuild_manifest=args.rebuild_manifest,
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
        )

    elif args.command == "reports":
        cmd_reports(anchor=args.date, output_dir=args.output)


if __name__ == "__main__":
    main()
