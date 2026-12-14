"""
output.py - Write DataFrames to CSV files and update manifest.json.

This is the ONLY module that touches the filesystem for data output.

Directory layout for daily data:
  output/daily/{YYYY}/{MM}/{DD}/
    department_sales.csv
    store_summary.csv
    anomaly_log.csv

Responsibilities:
  - Write dimension tables (run once via init)
  - Write promotion schedule (run once via init)
  - Write daily date folder per date; skip if folder already exists (no overwrite)
  - Update manifest.json (accumulates run history)

Encoding: UTF-8, comma-delimited CSV, LF line endings on every OS. No Parquet.
Helper columns (see _DEPT_HELPER_COLS) are stripped from dept_df before
writing; they are Stage 1 scaffolding, not part of the output schema.
"""

from __future__ import annotations

import json
import os
import shutil
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import structlog

from knot_shore.config import GENERATOR_VERSION, GLOBAL_SEED

logger = structlog.get_logger(__name__)

# Columns to strip from dept_df before writing to CSV (Stage 1 helper cols)
_DEPT_HELPER_COLS = {
    "discount_pct",
    "vendor_funding",
    "margin_rate",
    "avg_ticket_base",
    "items_per_transaction",
    "sales_noise",
    "ticket_noise",
    "units_noise",
}

# Canonical output schema for department_sales.csv
DEPT_OUTPUT_COLUMNS = [
    "date_key", "store_id", "department_id",
    "gross_sales", "discount_amount", "net_sales",
    "cogs", "gross_margin", "gross_margin_pct",
    "transactions", "units_sold", "avg_ticket",
    "discount_rate", "promo_flag",
]

# Column order for anomaly_log.csv
ANOMALY_LOG_COLUMNS: list[str] = [
    "date_key", "store_id", "department_id", "anomaly_type", "description",
]

# Anomaly type labels tracked in manifest.json under anomaly_summary.by_type
_ANOMALY_TYPES: tuple[str, ...] = (
    "integrity_breach",
    "missing_department",
    "margin_outlier",
    "duplicate_row",
)


def daily_dir_for(output_dir: Path, target_date: date) -> Path:
    """Return the output directory for a specific date.

    Layout: output_dir/daily/{YYYY}/{MM}/{DD}/
    """
    return (
        output_dir
        / "daily"
        / f"{target_date.year:04d}"
        / f"{target_date.month:02d}"
        / f"{target_date.day:02d}"
    )


def _tmp_path(path: Path) -> Path:
    return path.with_name(path.name + ".tmp")


def _write_csv(df: pd.DataFrame, path: Path) -> None:
    """Write a CSV with LF line endings on every operating system.

    The bytes go to ``<name>.tmp`` and are renamed into place, so a failure
    part way never leaves a cut-off file under the real name. A leftover
    ``.tmp`` is overwritten by the next write.
    """
    tmp = _tmp_path(path)
    df.to_csv(tmp, index=False, encoding="utf-8", lineterminator="\n")
    os.replace(tmp, path)


def _write_json(data: dict[str, Any], path: Path) -> None:
    """Write indented JSON with an LF ending, through a temporary file and a rename."""
    tmp = _tmp_path(path)
    with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(data, fh, indent=2)
        fh.write("\n")
    os.replace(tmp, path)


def _strip_helpers(dept_df: pd.DataFrame) -> pd.DataFrame:
    """Remove internal helper columns before writing department_sales CSV."""
    drop_cols = [c for c in _DEPT_HELPER_COLS if c in dept_df.columns]
    return dept_df.drop(columns=drop_cols)


# ---------------------------------------------------------------------------
# Dimension and promotion writers (called once by init)
# ---------------------------------------------------------------------------

def write_dimensions(
    stores_df: pd.DataFrame,
    departments_df: pd.DataFrame,
    calendar_df: pd.DataFrame,
    output_dir: Path,
) -> None:
    """Write the three dimension CSVs under output_dir/dimensions/.

    Skips any file that already exists.
    """
    dim_dir = output_dir / "dimensions"
    dim_dir.mkdir(parents=True, exist_ok=True)

    _write_if_new(stores_df, dim_dir / "dim_stores.csv", "dim_stores")
    _write_if_new(departments_df, dim_dir / "dim_departments.csv", "dim_departments")
    _write_if_new(calendar_df, dim_dir / "dim_calendar.csv", "dim_calendar")


def write_promotions(promos_df: pd.DataFrame, output_dir: Path) -> None:
    """Write promotions.csv under output_dir/promotions/.

    Skips if the file already exists.
    """
    promo_dir = output_dir / "promotions"
    promo_dir.mkdir(parents=True, exist_ok=True)
    _write_if_new(promos_df, promo_dir / "promotions.csv", "promotions")


def _write_if_new(df: pd.DataFrame, path: Path, label: str) -> None:
    if path.exists():
        logger.info("file_skipped_exists", file=label, path=str(path))
        return
    _write_csv(df, path)
    logger.info("file_written", file=label, rows=len(df), path=str(path))


# ---------------------------------------------------------------------------
# Daily output writer
# ---------------------------------------------------------------------------

def write_daily(
    target_date: date,
    dept_df: pd.DataFrame,
    summary_df: pd.DataFrame,
    anomaly_log_df: pd.DataFrame,
    output_dir: Path,
) -> bool:
    """Write daily CSVs to output_dir/daily/{YYYY}/{MM}/{DD}/.

    Returns True if files were written, False if the folder already existed
    (skipped, no overwrite).

    The three files are written into a sibling staging folder ``DD.partial``
    and moved into place with one rename, so a crash never leaves a date
    folder that later runs would skip as complete. A leftover staging
    folder is discarded and rewritten.
    """
    daily_dir = daily_dir_for(output_dir, target_date)
    date_str = target_date.isoformat()

    if daily_dir.exists():
        logger.warning("daily_folder_exists_skipped", date=date_str, path=str(daily_dir))
        return False

    staging = daily_dir.with_name(daily_dir.name + ".partial")
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)

    # Strip Stage 1 helper columns and enforce canonical column order
    dept_out = _strip_helpers(dept_df)
    dept_out = dept_out[[c for c in DEPT_OUTPUT_COLUMNS if c in dept_out.columns]]

    _write_csv(dept_out, staging / "department_sales.csv")
    _write_csv(summary_df, staging / "store_summary.csv")
    # anomaly_log is always written; headers only when nothing was injected
    _write_csv(anomaly_log_df.reindex(columns=ANOMALY_LOG_COLUMNS), staging / "anomaly_log.csv")

    os.replace(staging, daily_dir)

    logger.debug(
        "wrote_daily_output",
        date=date_str,
        dept_rows=len(dept_out),
        summary_rows=len(summary_df),
        anomaly_rows=len(anomaly_log_df),
    )
    return True


# ---------------------------------------------------------------------------
# Manifest updater
# ---------------------------------------------------------------------------

def update_manifest(
    output_dir: Path,
    run_dates: list[date],
    realism_active: bool,
    global_seed: int = GLOBAL_SEED,
    command: str = "run",
    rebuild: bool = False,
    realism_provenance: dict[str, str | None] | None = None,
    chain_id: str | None = None,
    chain_definition_sha256: str | None = None,
) -> None:
    """Read, update, and write manifest.json.

    Row counts (``cumulative_row_counts``, ``anomaly_summary``) are updated
    incrementally: only dates that this invocation adds to
    ``dates_generated`` have their CSVs scanned, and the counts are added
    to whatever the previous manifest reported. Pass ``rebuild=True`` to
    force a full rebuild from the ``daily/YYYY/MM/DD`` folders on disk:
    the date list and every count are recomputed from the files, so it
    recovers a manifest that is lost, truncated or stale (e.g., a date
    folder was deleted manually without regeneration). A missing or
    unreadable manifest next to existing date folders is rebuilt the
    same way.

    Field semantics:
      ``dates_generated``         - cumulative union of every date the
                                    engine has produced output for, across
                                    all invocations. Source of truth for
                                    "what data is on disk".
      ``last_invocation_dates``   - the date list passed to this single
                                    invocation. Scoped to the most recent
                                    `run` or `backfill` call only; not a
                                    rolling history.
      ``last_command``            - which command produced
                                    `last_invocation_dates`
                                    ('run' or 'backfill'), or 'init' while
                                    no dates exist yet.
      ``realism_source``          - what fed Stage 2 in the last
                                    invocation: 'database',
                                    'bundled_fixture', 'none' or
                                    'disabled'.
      ``realism_fixture_sha256``  - SHA-256 of the bundled fixture when
                                    it was the source, else null.
      ``chain_id``                - the chain the last invocation
                                    generated.
      ``chain_definition_sha256`` - SHA-256 of that chain's chain.yaml
                                    (places.yaml is presentation and is
                                    not part of it).

    The distinction matters: after a 731-day backfill that ran on top of
    earlier `run` output, `dates_generated` contains everything, but
    `last_invocation_dates` only reflects the 731 backfilled dates.
    """
    manifest_path = output_dir / "manifest.json"

    manifest = read_manifest(output_dir)
    if manifest is None:
        # No manifest, or one that cannot be read. If date folders are already
        # on disk, the counts must come from them, not from this run alone.
        if manifest_path.exists():
            logger.warning("manifest_unreadable_starting_fresh", path=str(manifest_path))
        if _dates_on_disk(output_dir):
            logger.warning("manifest_rebuilt_from_disk", path=str(manifest_path))
            rebuild = True
        manifest = _empty_manifest(global_seed)

    existing_dates: set[str] = set(manifest.get("dates_generated", []))
    new_date_strs = [d.isoformat() for d in run_dates]
    newly_added_strs = [ds for ds in new_date_strs if ds not in existing_dates]
    for ds in newly_added_strs:
        manifest["dates_generated"].append(ds)
    existing_dates.update(newly_added_strs)

    manifest["last_run"] = datetime.now(timezone.utc).isoformat()
    manifest["last_invocation_dates"] = new_date_strs
    manifest["last_command"] = command
    manifest["realism_engine"] = realism_active
    provenance = realism_provenance or {}
    manifest["realism_source"] = provenance.get("realism_source")
    manifest["realism_fixture_sha256"] = provenance.get("realism_fixture_sha256")
    manifest["chain_id"] = chain_id
    manifest["chain_definition_sha256"] = chain_definition_sha256
    manifest["generator_version"] = GENERATOR_VERSION
    manifest["global_seed"] = global_seed
    manifest["total_dates_generated"] = len(manifest["dates_generated"])

    if rebuild:
        # Full reconciliation: take the date list from the folder tree, not
        # from the manifest (which may be lost, truncated or stale), re-scan
        # every date and start the counters from zero.
        manifest["dates_generated"] = _dates_on_disk(output_dir)
        manifest["total_dates_generated"] = len(manifest["dates_generated"])
        dates_to_scan: list[str] = list(manifest["dates_generated"])
        dept_total = 0
        summary_total = 0
        disk_total = 0
        disk_by_type: dict[str, int] = {k: 0 for k in _ANOMALY_TYPES}
    else:
        # Incremental: only scan the dates this invocation is adding, and
        # carry the existing counters forward. Bulk backfills go from
        # O(N) file opens per call (where N = all dates ever generated)
        # to O(k) (where k = newly-added dates this call).
        dates_to_scan = newly_added_strs
        prior_counts = manifest.get("cumulative_row_counts", {})
        dept_total = int(prior_counts.get("department_sales", 0))
        summary_total = int(prior_counts.get("store_summary", 0))
        prior_anomaly = manifest.get("anomaly_summary", {})
        disk_total = int(prior_anomaly.get("total_injected", 0))
        prior_by_type = prior_anomaly.get("by_type", {})
        disk_by_type = {k: int(prior_by_type.get(k, 0)) for k in _ANOMALY_TYPES}

    for ds in dates_to_scan:
        d = date.fromisoformat(ds)
        daily = daily_dir_for(output_dir, d)
        dept_path = daily / "department_sales.csv"
        summary_path = daily / "store_summary.csv"
        anomaly_path = daily / "anomaly_log.csv"

        if dept_path.exists():
            try:
                with open(dept_path, encoding="utf-8") as fh:
                    dept_total += sum(1 for _ in fh) - 1
            except OSError:
                pass
        if summary_path.exists():
            try:
                with open(summary_path, encoding="utf-8") as fh:
                    summary_total += sum(1 for _ in fh) - 1
            except OSError:
                pass
        if anomaly_path.exists():
            try:
                adf = pd.read_csv(anomaly_path, encoding="utf-8")
                disk_total += len(adf)
                if not adf.empty and "anomaly_type" in adf.columns:
                    for k in _ANOMALY_TYPES:
                        disk_by_type[k] += int((adf["anomaly_type"] == k).sum())
            except (pd.errors.EmptyDataError, OSError):
                pass

    manifest["cumulative_row_counts"] = {
        "department_sales": dept_total,
        "store_summary": summary_total,
    }
    manifest["anomaly_summary"] = {
        "total_injected": disk_total,
        "by_type": disk_by_type,
    }

    output_dir.mkdir(parents=True, exist_ok=True)
    _write_json(manifest, manifest_path)
    logger.info("manifest_updated", path=str(manifest_path))


class ProvenanceError(ValueError):
    """A run would mix settings that manifest.json describes with one value each."""


def read_manifest(output_dir: Path) -> dict[str, Any] | None:
    """Return the folder's manifest, or None when there is none or it cannot be read."""
    path = output_dir / "manifest.json"
    if not path.exists():
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except (json.JSONDecodeError, OSError):
        return None
    return data if isinstance(data, dict) else None


def require_manifest_for_existing_dates(output_dir: Path, rebuild: bool) -> None:
    """Refuse a folder that holds date folders but has no readable manifest.

    Nothing then records what generated the dates, so any later run would
    relabel them. ``rebuild`` (``--rebuild-manifest``) accepts that, and the
    manifest is rebuilt from the folders by the next run or backfill.
    """
    if read_manifest(output_dir) is None and _dates_on_disk(output_dir) and not rebuild:
        raise ProvenanceError(
            f"output folder {output_dir} holds date folders but its manifest.json is "
            f"missing or unreadable, so nothing records what generated them. Pass "
            f"--rebuild-manifest to rebuild the manifest from the folders (it will then "
            f"record the seed and realism source of the next run), or use a new output "
            f"folder."
        )


def check_provenance(
    output_dir: Path,
    *,
    chain_id: str,
    chain_definition_sha256: str,
    seed: int,
    realism_provenance: dict[str, str | None],
    rebuild: bool = False,
) -> None:
    """Refuse a run whose chain, seed or realism source differs from the manifest.

    manifest.json records one chain hash, one seed and one realism source for
    every date in the folder. If a new run differed, the manifest would
    describe the earlier dates with the new run's values, and the folder would
    hold data from two generators under one label. A field the manifest does
    not record (an older folder, or no dates yet for the realism fields) is
    not compared.

    A folder that holds date folders but has no readable manifest, or a
    manifest that lists no dates, is refused unless ``rebuild`` is set,
    because nothing records what generated them.

    Raises
    ------
    ProvenanceError
        Naming each field that differs, with the recorded and the new value.
    """
    manifest = read_manifest(output_dir)
    if manifest is None:
        require_manifest_for_existing_dates(output_dir, rebuild)
        return
    if not manifest.get("dates_generated") and _dates_on_disk(output_dir) and not rebuild:
        # A first run wrote date folders and stopped before recording them, so
        # the manifest is still the one init wrote and names no realism source.
        raise ProvenanceError(
            f"output folder {output_dir} holds date folders that its manifest.json does "
            f"not list (a run stopped before recording them), so nothing records the "
            f"realism source that generated them. Pass --rebuild-manifest to rebuild the "
            f"manifest from the folders (it will then record the seed and realism source "
            f"of the next run), or use a new output folder."
        )

    differences: list[str] = []

    def compare(label: str, recorded: Any, new: Any) -> None:
        if recorded is not None and recorded != new:
            differences.append(f"{label}: the folder has {recorded}, this run has {new}")

    compare("chain id", manifest.get("chain_id"), chain_id)
    compare(
        "chain definition hash", manifest.get("chain_definition_sha256"), chain_definition_sha256
    )
    compare("seed", manifest.get("global_seed"), seed)
    if manifest.get("dates_generated"):
        compare(
            "realism source", manifest.get("realism_source"), realism_provenance["realism_source"]
        )
        compare(
            "realism fixture hash",
            manifest.get("realism_fixture_sha256"),
            realism_provenance["realism_fixture_sha256"],
        )

    if differences:
        raise ProvenanceError(
            f"output folder {output_dir} was generated with different settings "
            f"({'; '.join(differences)}). One folder holds one chain, seed and realism "
            f"source, because manifest.json records a single value for each. "
            f"Use a new output folder."
        )


def _dates_on_disk(output_dir: Path) -> list[str]:
    """ISO dates of every daily/YYYY/MM/DD folder under output_dir, ascending.

    Staging folders (``DD.partial``) and folders whose names are not a real
    date are ignored.
    """
    found: list[str] = []
    for folder in (output_dir / "daily").glob("????/??/??"):
        if not folder.is_dir():
            continue
        try:
            year, month = int(folder.parent.parent.name), int(folder.parent.name)
            found.append(date(year, month, int(folder.name)).isoformat())
        except ValueError:
            continue
    return sorted(found)


def write_initial_manifest(
    output_dir: Path, global_seed: int, chain_id: str, chain_definition_sha256: str
) -> bool:
    """Write a manifest that names the chain, with no dates, if none exists yet.

    Lets a reader see which chain an output folder belongs to after ``init``
    alone. An existing manifest is never touched, so ``init`` on a populated
    folder keeps its counts and last invocation. Returns True when written.
    """
    manifest_path = output_dir / "manifest.json"
    if manifest_path.exists():
        return False
    manifest = _empty_manifest(global_seed)
    manifest["last_run"] = datetime.now(timezone.utc).isoformat()
    manifest["last_command"] = "init"
    manifest["chain_id"] = chain_id
    manifest["chain_definition_sha256"] = chain_definition_sha256
    output_dir.mkdir(parents=True, exist_ok=True)
    _write_json(manifest, manifest_path)
    return True


def _empty_manifest(global_seed: int) -> dict[str, Any]:
    return {
        "last_run": "",
        "last_invocation_dates": [],
        "last_command": "",
        "realism_engine": False,
        "realism_source": None,
        "realism_fixture_sha256": None,
        "chain_id": None,
        "chain_definition_sha256": None,
        "generator_version": GENERATOR_VERSION,
        "global_seed": global_seed,
        "dates_generated": [],
        "total_dates_generated": 0,
        "cumulative_row_counts": {"department_sales": 0, "store_summary": 0},
        "anomaly_summary": {
            "total_injected": 0,
            "by_type": {
                "integrity_breach": 0,
                "missing_department": 0,
                "margin_outlier": 0,
                "duplicate_row": 0,
            },
        },
    }


# ---------------------------------------------------------------------------
# Loader helpers (used by CLI to check init state)
# ---------------------------------------------------------------------------

def dimensions_exist(output_dir: Path) -> bool:
    """Return True if all three dimension files have been written."""
    dim_dir = output_dir / "dimensions"
    return all(
        (dim_dir / f).exists()
        for f in ("dim_stores.csv", "dim_departments.csv", "dim_calendar.csv")
    )


def promotions_exist(output_dir: Path) -> bool:
    """Return True if the promotions file has been written."""
    return (output_dir / "promotions" / "promotions.csv").exists()


def calendar_range(output_dir: Path) -> tuple[date, date]:
    """Return the first and last date_key in this folder's dim_calendar.csv."""
    keys = pd.read_csv(output_dir / "dimensions" / "dim_calendar.csv", usecols=["date_key"])
    return (date.fromisoformat(keys["date_key"].min()), date.fromisoformat(keys["date_key"].max()))


def initialised_store_ids(output_dir: Path) -> list[int]:
    """Store ids in this folder's dim_stores.csv, in file order."""
    ids = pd.read_csv(output_dir / "dimensions" / "dim_stores.csv", usecols=["store_id"])
    return [int(i) for i in ids["store_id"]]


def load_promotions(output_dir: Path) -> pd.DataFrame:
    """Load the promotions CSV and parse date columns."""
    path = output_dir / "promotions" / "promotions.csv"
    df = pd.read_csv(path, encoding="utf-8")
    df["start_date"] = pd.to_datetime(df["start_date"]).dt.date
    df["end_date"] = pd.to_datetime(df["end_date"]).dt.date
    return df
