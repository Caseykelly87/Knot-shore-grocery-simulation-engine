"""Tests for the daily output directory layout.

The layout is the contract the downstream ETL source adapter walks, so
it is pinned here rather than left implicit in the writer.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from knot_shore.output import daily_dir_for


def test_daily_dir_is_year_month_day():
    d = daily_dir_for(Path("/out"), date(2024, 7, 1))
    assert d == Path("/out/daily/2024/07/01")


def test_month_and_day_are_zero_padded():
    d = daily_dir_for(Path("/out"), date(2025, 3, 9))
    assert d.parts[-3:] == ("2025", "03", "09")


def test_directories_sort_chronologically():
    """Lexical sort of the relative paths must match calendar order."""
    dates = [
        date(2024, 1, 1),
        date(2024, 2, 29),
        date(2024, 10, 5),
        date(2025, 1, 1),
        date(2025, 12, 31),
    ]
    root = Path("/out")
    paths = [daily_dir_for(root, d).as_posix() for d in dates]
    assert paths == sorted(paths)


def test_interrupted_write_leaves_no_date_folder(tmp_path, monkeypatch, dept_df, summary_df):
    """A crash part-way through a date must not leave a folder later runs would skip."""
    import pandas as pd
    import pytest

    import knot_shore.output as output

    d = date(2025, 6, 15)
    real_write = output._write_csv
    calls = {"n": 0}

    def flaky(df, path):
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("disk full")
        real_write(df, path)

    monkeypatch.setattr(output, "_write_csv", flaky)
    with pytest.raises(OSError):
        output.write_daily(d, dept_df, summary_df, pd.DataFrame(), tmp_path)
    assert not output.daily_dir_for(tmp_path, d).exists()

    # The ETL walks daily/????/??/??; leftovers must not match that pattern.
    assert list((tmp_path / "daily").glob("????/??/??")) == []

    monkeypatch.setattr(output, "_write_csv", real_write)
    assert output.write_daily(d, dept_df, summary_df, pd.DataFrame(), tmp_path)
    names = sorted(p.name for p in output.daily_dir_for(tmp_path, d).iterdir())
    assert names == ["anomaly_log.csv", "department_sales.csv", "store_summary.csv"]
