"""
test_line_endings.py

Every file the engine writes uses LF line endings, whatever the operating
system. Without this, the same seed produces CRLF files on Windows and LF
files on Linux, and the determinism claim only holds for content, not
bytes.
"""

from __future__ import annotations

from datetime import date

import knot_shore.output as output
from knot_shore.cli import cmd_init, cmd_run


def test_no_carriage_returns_in_any_output_file(tmp_path, monkeypatch):
    # Simulate Windows: pandas and text-mode writes fall back to os.linesep.
    monkeypatch.setattr("os.linesep", "\r\n")
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)

    cmd_init(seed=42, output_dir=tmp_path)
    cmd_run(seed=42, output_dir=tmp_path, anchor=date(2025, 3, 5), no_realism=True)

    written = [p for p in tmp_path.rglob("*") if p.is_file()]
    kinds = {p.suffix for p in written}
    assert {".csv", ".json", ".txt"} <= kinds
    offenders = [p.relative_to(tmp_path) for p in written if b"\r" in p.read_bytes()]
    assert offenders == []


def test_csv_writer_uses_explicit_lf(tmp_path, monkeypatch):
    """The CSV writers pass the terminator explicitly rather than relying on the OS."""
    import pandas as pd

    monkeypatch.setattr("os.linesep", "\r\n")
    df = pd.DataFrame({"a": [1, 2]})
    output._write_csv(df, tmp_path / "x.csv")
    assert (tmp_path / "x.csv").read_bytes() == b"a\n1\n2\n"
