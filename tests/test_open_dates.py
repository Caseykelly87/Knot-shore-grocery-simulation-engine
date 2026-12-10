"""
test_open_dates.py - A store produces data only while it is open.

A store generates rows on dates d with open_date <= d, and d < close_date
when it has one. Before it opens and after it closes it has no row in
any daily file, no anomaly and no report; the other stores are not
affected. A date on which no store trades still gets its folder, with
header-only files, so downstream readers see an empty day rather than a
missing one.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest
import yaml

from knot_shore.chain import load_chain
from knot_shore.cli import cmd_backfill, cmd_init, cmd_run
from knot_shore.output import daily_dir_for

O_FALLON_OPENS = date(2024, 4, 22)  # knot-shore store 21


def _daily(out: Path, d: date, table: str) -> pd.DataFrame:
    return pd.read_csv(daily_dir_for(out, d) / f"{table}.csv")


@pytest.fixture(scope="module")
def around_an_opening(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("knot-shore-opening")
    chain = load_chain("knot-shore")
    cmd_init(seed=None, output_dir=out, chain=chain)
    cmd_backfill(
        seed=None, output_dir=out, start_date=O_FALLON_OPENS - timedelta(days=3),
        end_date=None, days=6, no_realism=True, chain=chain,
    )
    return out


def test_a_store_has_no_rows_before_its_open_date(around_an_opening):
    for offset in range(-3, 0):
        d = O_FALLON_OPENS + timedelta(days=offset)
        for table in ("store_summary", "department_sales", "anomaly_log"):
            assert 21 not in set(_daily(around_an_opening, d, table)["store_id"]), (d, table)
        assert sorted(_daily(around_an_opening, d, "store_summary")["store_id"]) == list(
            range(1, 21)
        )


def test_a_store_trades_from_its_open_date(around_an_opening):
    for offset in range(0, 3):
        d = O_FALLON_OPENS + timedelta(days=offset)
        assert sorted(_daily(around_an_opening, d, "store_summary")["store_id"]) == list(
            range(1, 22)
        )
        dept = _daily(around_an_opening, d, "department_sales")
        assert dept[dept["store_id"] == 21]["department_id"].nunique() >= 9


def test_manifest_counts_only_open_store_days(around_an_opening):
    manifest = json.loads((around_an_opening / "manifest.json").read_text())
    assert manifest["cumulative_row_counts"]["store_summary"] == 3 * 20 + 3 * 21


def test_opening_a_store_does_not_change_the_others(around_an_opening, tmp_path):
    """Stores 1-20 on the opening day equal a chain that never adds store 21."""
    live = load_chain("knot-shore")
    data = yaml.safe_load(live.source.read_text())  # type: ignore[union-attr]
    data["stores"] = [s for s in data["stores"] if s["store_id"] <= 20]
    folder = tmp_path / "twenty"
    folder.mkdir()
    (folder / "chain.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
    twenty = load_chain(folder)
    out = tmp_path / "out"
    cmd_init(seed=None, output_dir=out, chain=twenty)
    cmd_backfill(seed=None, output_dir=out, start_date=O_FALLON_OPENS, end_date=None,
                 days=1, no_realism=True, chain=twenty)
    for table in ("store_summary", "department_sales"):
        with_21 = _daily(around_an_opening, O_FALLON_OPENS, table)
        with_21 = with_21[with_21["store_id"] <= 20]
        without = _daily(out, O_FALLON_OPENS, table)
        cols = list(without.columns)
        pd.testing.assert_frame_equal(
            with_21.sort_values(cols).reset_index(drop=True),
            without.sort_values(cols).reset_index(drop=True),
        )


def _tiny_chain(tmp_path: Path, stores: list[dict[str, object]]) -> Path:
    folder = tmp_path / "tiny"
    folder.mkdir()
    (folder / "chain.yaml").write_text(
        yaml.safe_dump({"chain_id": "tiny", "stores": stores}), encoding="utf-8"
    )
    return folder


def _store(store_id: int, open_date: str, close_date: str | None = None) -> dict[str, object]:
    s: dict[str, object] = {
        "store_id": store_id, "profile": "urban-dense", "sqft": 26_000,
        "base_daily_revenue": 60_000.0, "open_date": open_date,
    }
    if close_date:
        s["close_date"] = close_date
    return s


def test_a_store_stops_on_its_close_date(tmp_path):
    chain = load_chain(
        _tiny_chain(tmp_path, [_store(1, "2020-01-01"), _store(2, "2020-01-01", "2025-03-02")])
    )
    out = tmp_path / "out"
    cmd_init(seed=None, output_dir=out, chain=chain)
    cmd_backfill(seed=None, output_dir=out, start_date=date(2025, 3, 1), end_date=None,
                 days=2, no_realism=True, chain=chain)
    assert _daily(out, date(2025, 3, 1), "store_summary")["store_id"].tolist() == [1, 2]
    assert _daily(out, date(2025, 3, 2), "store_summary")["store_id"].tolist() == [1]


def test_a_day_with_no_open_store_is_written_empty(tmp_path):
    chain = load_chain(_tiny_chain(tmp_path, [_store(1, "2025-03-02")]))
    out = tmp_path / "out"
    cmd_init(seed=None, output_dir=out, chain=chain)
    cmd_backfill(seed=None, output_dir=out, start_date=date(2025, 3, 1), end_date=None,
                 days=2, no_realism=True, chain=chain)
    empty = date(2025, 3, 1)
    for table in ("store_summary", "department_sales", "anomaly_log"):
        assert _daily(out, empty, table).empty, table
    assert list(_daily(out, empty, "store_summary").columns) == list(
        _daily(out, date(2025, 3, 2), "store_summary").columns
    )
    assert list(_daily(out, empty, "department_sales").columns) == list(
        _daily(out, date(2025, 3, 2), "department_sales").columns
    )
    manifest = json.loads((out / "manifest.json").read_text())
    assert manifest["cumulative_row_counts"]["store_summary"] == 1


def test_reports_cover_only_stores_open_on_the_anchor(tmp_path):
    chain = load_chain(_tiny_chain(tmp_path, [_store(1, "2020-01-01"), _store(2, "2025-06-10")]))
    out = tmp_path / "out"
    cmd_init(seed=None, output_dir=out, chain=chain)
    for anchor in (date(2025, 6, 9), date(2025, 6, 10)):
        cmd_run(seed=None, output_dir=out, anchor=anchor, no_realism=True, chain=chain)
    before = sorted(p.name for p in (out / "reports" / "2025-06-09").iterdir())
    on = sorted(p.name for p in (out / "reports" / "2025-06-10").iterdir())
    assert before == ["store_001_report.txt"]
    assert on == ["store_001_report.txt", "store_002_report.txt"]
