"""Tests for cmd_backfill against a real output folder.

A short backfill writes one folder per date in the window, no year-ago
date and no store reports, and the manifest reflects exactly what is on
disk.
"""

from __future__ import annotations

import json
from datetime import date, timedelta

import pandas as pd
import pytest

from knot_shore.cli import cmd_backfill, cmd_init

START = date(2025, 7, 1)
DAYS = 7


@pytest.fixture(scope="module")
def backfilled(tmp_path_factory):
    out = tmp_path_factory.mktemp("backfill")
    cmd_init(seed=42, output_dir=out)
    cmd_backfill(
        seed=42, output_dir=out, start_date=START, end_date=None, days=DAYS,
        no_realism=True,
    )
    return out


def test_writes_one_folder_per_date_and_nothing_else(backfilled):
    folders = sorted(p.relative_to(backfilled / "daily").as_posix()
                     for p in (backfilled / "daily").glob("*/*/*"))
    expected = [(START + timedelta(days=i)).strftime("%Y/%m/%d") for i in range(DAYS)]
    assert folders == expected  # contiguous, and no 2024-07-01 year-ago folder


def test_writes_no_store_reports(backfilled):
    assert not (backfilled / "reports").exists()


def test_every_folder_has_eight_stores(backfilled):
    for p in backfilled.rglob("store_summary.csv"):
        assert sorted(pd.read_csv(p)["store_id"]) == list(range(1, 9))


def test_manifest_matches_disk(backfilled):
    manifest = json.loads((backfilled / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["last_command"] == "backfill"
    assert manifest["realism_source"] == "disabled"
    assert manifest["total_dates_generated"] == DAYS
    dept_rows = sum(len(pd.read_csv(p)) for p in backfilled.rglob("department_sales.csv"))
    anomalies = sum(len(pd.read_csv(p)) for p in backfilled.rglob("anomaly_log.csv"))
    assert manifest["cumulative_row_counts"] == {
        "department_sales": dept_rows,
        "store_summary": DAYS * 8,
    }
    assert manifest["anomaly_summary"]["total_injected"] == anomalies


def test_second_backfill_skips_existing_dates(backfilled):
    before = {p: p.stat().st_mtime_ns for p in backfilled.rglob("*.csv")}
    cmd_backfill(
        seed=42, output_dir=backfilled, start_date=START, end_date=None, days=DAYS,
        no_realism=True,
    )
    after = {p: p.stat().st_mtime_ns for p in backfilled.rglob("*.csv")}
    assert before == after


def test_requires_init(tmp_path):
    with pytest.raises(SystemExit) as exc_info:
        cmd_backfill(
            seed=42, output_dir=tmp_path, start_date=START, end_date=None, days=1,
            no_realism=True,
        )
    assert exc_info.value.code == 1
