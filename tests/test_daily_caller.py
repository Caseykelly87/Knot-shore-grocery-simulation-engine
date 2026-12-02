"""
test_daily_caller.py

The contract a daily caller relies on: `init` once in a fresh output
folder, then `run --date D` with the same seed, writes exactly the date
folders that a `backfill` covering those dates writes. It holds for any
supported anchor date, including the first and last, a leap day, and a
date past the end of the bundled economic fixture, and it holds when the
caller runs day after day into the same folder.

`test_seeding.py` pins the same identity for one mid-range anchor; these
tests cover the edges of the supported range and the day-after-day case.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import pytest

import knot_shore.realism as realism
from knot_shore.cli import cmd_backfill, cmd_init, cmd_run
from knot_shore.config import GLOBAL_SEED
from knot_shore.date_resolver import resolve_required_dates
from knot_shore.output import daily_dir_for


@pytest.fixture(autouse=True)
def bundled_fixture_only(monkeypatch):
    """No database: Stage 2 reads the bundled fixture, as a daily caller's does."""
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism.clear_cache()
    yield
    realism.clear_cache()


def _folder_bytes(folder: Path) -> dict[str, bytes]:
    return {p.name: p.read_bytes() for p in sorted(folder.glob("*.csv"))}


def _backfill_dates(output_dir: Path, dates: list[date]) -> None:
    """Backfill exactly `dates` (any set) as contiguous runs of whole days."""
    ordered = sorted(set(dates))
    start = ordered[0]
    previous = ordered[0]
    for current in [*ordered[1:], None]:
        if current is None or current != previous + timedelta(days=1):
            cmd_backfill(
                seed=GLOBAL_SEED, output_dir=output_dir, start_date=start,
                end_date=None, days=(previous - start).days + 1, no_realism=False,
            )
            if current is not None:
                start = current
        if current is not None:
            previous = current


def _assert_same_folders(run_dir: Path, bf_dir: Path, dates: list[date]) -> None:
    for d in dates:
        a = _folder_bytes(daily_dir_for(run_dir, d))
        b = _folder_bytes(daily_dir_for(bf_dir, d))
        assert sorted(a) == ["anomaly_log.csv", "department_sales.csv", "store_summary.csv"], d
        assert a == b, d


@pytest.mark.parametrize(
    "anchor",
    [
        date(2024, 1, 1),    # earliest anchor: its year-ago date is the first supported day
        date(2024, 2, 29),   # leap day: year-ago date falls back to 2023-02-28
        date(2026, 11, 30),  # past the end of the bundled fixture: forward-filled series
        date(2030, 12, 31),  # last supported day
    ],
    ids=lambda d: d.isoformat(),
)
def test_run_matches_backfill_at_the_edges(tmp_path, anchor):
    dates = resolve_required_dates(anchor)
    run_dir, bf_dir = tmp_path / "run", tmp_path / "backfill"

    cmd_init(seed=GLOBAL_SEED, output_dir=run_dir)
    cmd_run(seed=GLOBAL_SEED, output_dir=run_dir, anchor=anchor, no_realism=False)

    realism.clear_cache()
    cmd_init(seed=GLOBAL_SEED, output_dir=bf_dir)
    _backfill_dates(bf_dir, dates)

    _assert_same_folders(run_dir, bf_dir, dates)
    for name in ("dimensions", "promotions"):
        for path in sorted((run_dir / name).glob("*.csv")):
            assert path.read_bytes() == (bf_dir / name / path.name).read_bytes(), path.name

    for out in (run_dir, bf_dir):
        manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
        assert manifest["realism_source"] == "bundled_fixture"


def test_daily_runs_into_one_folder_match_backfill(tmp_path):
    first, second = date(2026, 11, 29), date(2026, 11, 30)
    dates = sorted(set(resolve_required_dates(first)) | set(resolve_required_dates(second)))
    run_dir, bf_dir = tmp_path / "run", tmp_path / "backfill"

    cmd_init(seed=GLOBAL_SEED, output_dir=run_dir)
    cmd_run(seed=GLOBAL_SEED, output_dir=run_dir, anchor=first, no_realism=False)
    cmd_run(seed=GLOBAL_SEED, output_dir=run_dir, anchor=second, no_realism=False)

    realism.clear_cache()
    cmd_init(seed=GLOBAL_SEED, output_dir=bf_dir)
    _backfill_dates(bf_dir, dates)

    _assert_same_folders(run_dir, bf_dir, dates)
