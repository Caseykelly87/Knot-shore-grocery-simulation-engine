"""
test_output_atomic.py - A write that dies half way never leaves a file that
later runs would take for complete.

`init` keeps any dimension or promotion file that already exists, and a run
reads the manifest to decide what a folder holds, so a cut-off file in either
place would be believed forever.
"""

from __future__ import annotations

import json
import logging
from datetime import date

import pandas as pd
import pytest

import knot_shore.output as output
from knot_shore.cli import cmd_backfill, cmd_init


@pytest.fixture(autouse=True)
def _silence_logging():
    logging.disable(logging.CRITICAL)
    yield
    logging.disable(logging.NOTSET)


def _cut_off_csv_writes(monkeypatch):
    """Make every DataFrame.to_csv write a stub of its file, then fail."""
    real = pd.DataFrame.to_csv

    def dying(self, path_or_buf=None, *args, **kwargs):
        real(self.head(3), path_or_buf, *args, **kwargs)
        raise OSError("disk full")

    monkeypatch.setattr(pd.DataFrame, "to_csv", dying)
    return real


def test_a_cut_off_init_file_is_not_left_behind(tmp_path, monkeypatch):
    real = _cut_off_csv_writes(monkeypatch)
    with pytest.raises(OSError):
        cmd_init(seed=42, output_dir=tmp_path)

    assert not (tmp_path / "dimensions" / "dim_stores.csv").exists()
    assert not (tmp_path / "promotions" / "promotions.csv").exists()
    assert not output.dimensions_exist(tmp_path)

    monkeypatch.setattr(pd.DataFrame, "to_csv", real)
    cmd_init(seed=42, output_dir=tmp_path)
    promos = pd.read_csv(tmp_path / "promotions" / "promotions.csv")
    assert len(promos) > 3
    assert output.dimensions_exist(tmp_path)


def test_a_rerun_after_a_cut_off_init_matches_a_clean_init(tmp_path, monkeypatch):
    clean = tmp_path / "clean"
    cmd_init(seed=42, output_dir=clean)

    interrupted = tmp_path / "interrupted"
    real = _cut_off_csv_writes(monkeypatch)
    with pytest.raises(OSError):
        cmd_init(seed=42, output_dir=interrupted)
    monkeypatch.setattr(pd.DataFrame, "to_csv", real)
    cmd_init(seed=42, output_dir=interrupted)

    for rel in (
        "dimensions/dim_stores.csv",
        "dimensions/dim_departments.csv",
        "dimensions/dim_calendar.csv",
        "promotions/promotions.csv",
    ):
        assert (clean / rel).read_bytes() == (interrupted / rel).read_bytes(), rel


def test_a_failed_manifest_write_keeps_the_previous_manifest(tmp_path, monkeypatch):
    cmd_init(seed=42, output_dir=tmp_path)
    cmd_backfill(
        seed=42, output_dir=tmp_path, start_date=date(2024, 3, 1), end_date=None,
        days=2, no_realism=True,
    )
    path = tmp_path / "manifest.json"
    before = path.read_bytes()

    def dying(obj, fh, *args, **kwargs):
        fh.write('{"last_run": "cut')
        raise OSError("disk full")

    monkeypatch.setattr(output.json, "dump", dying)
    with pytest.raises(OSError):
        output.update_manifest(
            tmp_path, [date(2024, 3, 1)], realism_active=False, global_seed=42,
            command="backfill", chain_id="reference-8", chain_definition_sha256="x",
        )

    assert path.read_bytes() == before
    assert json.loads(before)["total_dates_generated"] == 2


def test_a_failed_first_manifest_write_leaves_no_manifest(tmp_path, monkeypatch):
    def dying(obj, fh, *args, **kwargs):
        fh.write("{")
        raise OSError("disk full")

    monkeypatch.setattr(output.json, "dump", dying)
    with pytest.raises(OSError):
        output.write_initial_manifest(tmp_path, 42, "reference-8", "abc")
    assert not (tmp_path / "manifest.json").exists()
