"""The console entry point dispatches each command to the same code paths."""

from __future__ import annotations

import runpy
import sys
from datetime import date

import pytest

from knot_shore.cli import main
from knot_shore.output import daily_dir_for


def test_main_runs_init_backfill_and_reports(tmp_path):
    out = str(tmp_path)
    main(["init", "--output", out])
    main(["backfill", "--output", out, "--start-date", "2025-01-01", "--days", "2",
          "--no-realism"])
    assert daily_dir_for(tmp_path, date(2025, 1, 2)).exists()

    main(["reports", "--date", "2025-01-02", "--output", out])
    reports = sorted((tmp_path / "reports" / "2025-01-02").glob("store_*_report.txt"))
    assert len(reports) == 8
    assert "Store: Kirkwood (#001)" in reports[0].read_text(encoding="utf-8")


def test_reports_without_data_exits_1(tmp_path):
    with pytest.raises(SystemExit) as exc_info:
        main(["reports", "--date", "2025-01-02", "--output", str(tmp_path)])
    assert exc_info.value.code == 1


def test_run_without_init_exits_1(tmp_path):
    with pytest.raises(SystemExit) as exc_info:
        main(["run", "--date", "2025-01-02", "--output", str(tmp_path), "--no-realism"])
    assert exc_info.value.code == 1


def test_python_dash_m_entry_point(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["knot_shore", "--help"])
    with pytest.raises(SystemExit) as exc_info:
        runpy.run_module("knot_shore", run_name="__main__")
    assert exc_info.value.code == 0
    assert "backfill" in capsys.readouterr().out
