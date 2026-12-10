"""
test_supported_range.py

The engine covers CALENDAR_START through CALENDAR_END: dim_calendar has a
row for every date and the promotion schedule has promotions in every
month. A date outside that range would silently get no promotions and no
calendar row, so `run` and `backfill` refuse it before writing anything.
"""

from __future__ import annotations

import json
from datetime import date

import pytest

from knot_shore.cli import cmd_backfill, cmd_init, cmd_run, main
from knot_shore.config import CALENDAR_END, CALENDAR_START
from knot_shore.date_resolver import DateOutOfRangeError, check_supported_range


def test_every_month_in_range_has_promotions(promos_df):
    months = {(d.year, d.month) for d in promos_df["start_date"]}
    expected = {
        (y, m) for y in range(CALENDAR_START.year, CALENDAR_END.year + 1) for m in range(1, 13)
    }
    assert months == expected


def test_in_range_dates_pass():
    check_supported_range([CALENDAR_START, CALENDAR_END])


@pytest.mark.parametrize("bad", [date(2022, 12, 31), date(2031, 1, 1)])
def test_out_of_range_dates_raise(bad):
    with pytest.raises(DateOutOfRangeError, match="2023-01-01 to 2030-12-31"):
        check_supported_range([date(2025, 1, 1), bad])


def test_run_rejects_anchor_past_range_and_writes_nothing(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    with pytest.raises(DateOutOfRangeError):
        cmd_run(seed=42, output_dir=tmp_path, anchor=date(2031, 1, 1), no_realism=True)
    assert not (tmp_path / "daily").exists()
    # only init's manifest exists: the rejected run recorded nothing
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest["last_command"] == "init"
    assert manifest["dates_generated"] == []


def test_run_rejects_anchor_whose_year_ago_date_is_out_of_range(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    with pytest.raises(DateOutOfRangeError, match="2022-12-31"):
        cmd_run(seed=42, output_dir=tmp_path, anchor=date(2023, 12, 31), no_realism=True)


def test_backfill_rejects_window_crossing_range_end(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    with pytest.raises(DateOutOfRangeError):
        cmd_backfill(
            seed=42, output_dir=tmp_path, start_date=date(2030, 12, 30),
            end_date=None, days=5, no_realism=True,
        )
    assert not (tmp_path / "daily").exists()


def test_cli_reports_out_of_range_as_usage_error(tmp_path, capsys):
    main(["init", "--output", str(tmp_path)])
    with pytest.raises(SystemExit) as exc_info:
        main(["run", "--date", "2031-06-01", "--output", str(tmp_path), "--no-realism"])
    assert exc_info.value.code == 2
    assert "outside the supported range" in capsys.readouterr().err


def _simulate_older_init(out):
    """Truncate dim_calendar to 2026-12-31, as an init from an older version left it."""
    import pandas as pd

    path = out / "dimensions" / "dim_calendar.csv"
    cal = pd.read_csv(path)
    cal[cal["date_key"] <= "2026-12-31"].to_csv(path, index=False, lineterminator="\n")


def test_run_refuses_dates_past_the_folders_own_calendar(tmp_path, capsys):
    """A folder initialised by an older version must not get promotion-free data."""
    main(["init", "--output", str(tmp_path)])
    _simulate_older_init(tmp_path)
    with pytest.raises(SystemExit) as exc_info:
        main(["run", "--date", "2028-07-15", "--output", str(tmp_path), "--no-realism"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "2026-12-31" in err
    assert "re-run init in a fresh output directory" in err
    assert not (tmp_path / "daily").exists()


def test_backfill_refuses_dates_past_the_folders_own_calendar(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    _simulate_older_init(tmp_path)
    with pytest.raises(DateOutOfRangeError):
        cmd_backfill(
            seed=42, output_dir=tmp_path, start_date=date(2026, 12, 30),
            end_date=None, days=3, no_realism=True,
        )
    assert not (tmp_path / "daily").exists()


def test_dates_inside_an_older_calendar_still_run(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    _simulate_older_init(tmp_path)
    cmd_run(seed=42, output_dir=tmp_path, anchor=date(2026, 12, 31), no_realism=True)
    assert (tmp_path / "daily" / "2026" / "12" / "31").exists()
