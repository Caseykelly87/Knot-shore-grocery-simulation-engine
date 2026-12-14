"""
test_manifest_provenance.py - One output folder holds one chain, one seed and
one realism source.

manifest.json describes every date in the folder with a single seed, chain
hash and realism source (the last run's). A run that differs from what the
manifest already records would make it describe the earlier dates falsely, so
such a run is refused before it writes anything.
"""

from __future__ import annotations

import json
import logging
from datetime import date
from pathlib import Path

import pytest
import yaml

import knot_shore.realism as realism
from knot_shore.cli import cmd_backfill, cmd_init, cmd_run, main
from knot_shore.output import ProvenanceError, daily_dir_for


@pytest.fixture(autouse=True)
def _quiet_and_offline(monkeypatch):
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism.clear_cache()
    logging.disable(logging.CRITICAL)
    yield
    logging.disable(logging.NOTSET)
    realism.clear_cache()


def _backfill(out: Path, start: date, days: int, seed: int = 42, no_realism: bool = False,
              chain=None):
    cmd_backfill(
        seed=seed, output_dir=out, start_date=start, end_date=None, days=days,
        no_realism=no_realism, chain=chain,
    )


def _date_folders(out: Path) -> list[Path]:
    return sorted((out / "daily").glob("????/??/??"))


def _manifest(out: Path) -> dict:
    return json.loads((out / "manifest.json").read_text(encoding="utf-8"))


def test_mixed_seed_and_realism_folder_is_refused(tmp_path):
    """Three days at seed 42 with realism, then five at seed 43 without it."""
    cmd_init(seed=42, output_dir=tmp_path)
    _backfill(tmp_path, date(2024, 3, 1), 3, seed=42)
    before = _manifest(tmp_path)
    folders = _date_folders(tmp_path)
    assert before["global_seed"] == 42
    assert before["realism_source"] == "bundled_fixture"

    with pytest.raises(ProvenanceError) as err:
        _backfill(tmp_path, date(2024, 3, 4), 5, seed=43, no_realism=True)

    message = str(err.value)
    assert "seed" in message and "42" in message and "43" in message
    assert "realism" in message and "bundled_fixture" in message and "disabled" in message
    assert _date_folders(tmp_path) == folders, "a refused run must write no date"
    assert _manifest(tmp_path) == before, "a refused run must not touch the manifest"


def test_the_cli_reports_the_refusal_as_a_usage_error(tmp_path, capsys):
    main(["init", "--output", str(tmp_path)])
    main(["backfill", "--output", str(tmp_path), "--start-date", "2024-03-01", "--days", "2"])

    with pytest.raises(SystemExit) as exit_info:
        main(["backfill", "--output", str(tmp_path), "--start-date", "2024-03-03",
              "--days", "2", "--seed", "43"])

    assert exit_info.value.code == 2
    assert "seed" in capsys.readouterr().err


def test_a_different_seed_alone_is_refused(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    _backfill(tmp_path, date(2024, 3, 1), 2, seed=42)
    with pytest.raises(ProvenanceError, match="seed"):
        _backfill(tmp_path, date(2024, 3, 3), 2, seed=43)


def test_a_seed_that_differs_from_init_is_refused_before_any_date(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    with pytest.raises(ProvenanceError, match="seed"):
        _backfill(tmp_path, date(2024, 3, 1), 2, seed=43)
    assert _date_folders(tmp_path) == []


def test_switching_realism_off_is_refused(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    _backfill(tmp_path, date(2024, 3, 1), 2)
    with pytest.raises(ProvenanceError, match="realism"):
        _backfill(tmp_path, date(2024, 3, 3), 2, no_realism=True)


def test_switching_realism_on_after_a_disabled_run_is_refused(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    _backfill(tmp_path, date(2024, 3, 1), 2, no_realism=True)
    with pytest.raises(ProvenanceError, match="realism"):
        cmd_run(seed=42, output_dir=tmp_path, anchor=date(2024, 3, 9), no_realism=False)


def test_a_changed_fixture_is_refused(tmp_path, monkeypatch):
    cmd_init(seed=42, output_dir=tmp_path)
    _backfill(tmp_path, date(2024, 3, 1), 2)
    monkeypatch.setattr(
        realism, "provenance",
        lambda no_realism: {
            "realism_source": "bundled_fixture",
            "realism_fixture_sha256": "0" * 64,
        },
    )
    with pytest.raises(ProvenanceError, match="fixture"):
        _backfill(tmp_path, date(2024, 3, 3), 2)


def test_a_chain_with_the_same_store_ids_but_another_definition_is_refused(tmp_path):
    def chain_file(name: str, revenue: float) -> Path:
        folder = tmp_path / name
        folder.mkdir()
        (folder / "chain.yaml").write_text(
            yaml.safe_dump({
                "chain_id": "tiny", "seed": 7,
                "stores": [
                    {"store_id": 1, "profile": "value-market", "sqft": 33_000,
                     "base_daily_revenue": revenue, "open_date": "2019-05-01"},
                ],
            }),
            encoding="utf-8",
        )
        return folder

    out = tmp_path / "out"
    first, second = chain_file("a", 50_000.0), chain_file("b", 80_000.0)
    main(["init", "--chain", str(first), "--output", str(out)])
    main(["backfill", "--chain", str(first), "--output", str(out),
          "--start-date", "2025-01-02", "--days", "1"])
    with pytest.raises(SystemExit) as exit_info:
        main(["backfill", "--chain", str(second), "--output", str(out),
              "--start-date", "2025-01-03", "--days", "1"])
    assert exit_info.value.code == 2
    assert len(_date_folders(out)) == 1


def test_the_same_settings_keep_extending_the_folder(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    _backfill(tmp_path, date(2024, 3, 1), 2)
    _backfill(tmp_path, date(2024, 3, 3), 2)
    cmd_run(seed=42, output_dir=tmp_path, anchor=date(2024, 3, 10), no_realism=False)
    manifest = _manifest(tmp_path)
    assert manifest["global_seed"] == 42
    assert manifest["realism_source"] == "bundled_fixture"
    assert manifest["total_dates_generated"] == len(_date_folders(tmp_path))


def test_an_initialised_folder_with_no_dates_accepts_either_realism_setting(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    for out, off in ((a, True), (b, False)):
        cmd_init(seed=42, output_dir=out)
        _backfill(out, date(2024, 3, 1), 1, no_realism=off)
    assert _manifest(a)["realism_source"] == "disabled"
    assert _manifest(b)["realism_source"] == "bundled_fixture"


def test_a_manifest_that_predates_the_provenance_fields_does_not_block_a_run(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    _backfill(tmp_path, date(2024, 3, 1), 1)
    manifest = _manifest(tmp_path)
    for key in ("chain_id", "chain_definition_sha256", "realism_source", "realism_fixture_sha256"):
        manifest[key] = None
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    _backfill(tmp_path, date(2024, 3, 2), 1)
    assert daily_dir_for(tmp_path, date(2024, 3, 2)).exists()


# A lost or unreadable manifest leaves nothing to compare a run against.


@pytest.mark.parametrize("damage", ["missing", "unreadable"])
def test_a_folder_with_dates_and_no_readable_manifest_refuses_a_different_run(tmp_path, damage):
    """Three days at seed 42 with realism, manifest lost, then five at seed 43 without."""
    cmd_init(seed=42, output_dir=tmp_path)
    _backfill(tmp_path, date(2024, 3, 1), 3, seed=42)
    path = tmp_path / "manifest.json"
    if damage == "missing":
        path.unlink()
        before = None
    else:
        path.write_text('{"last_run": "cut', encoding="utf-8")
        before = path.read_bytes()
    folders = _date_folders(tmp_path)

    with pytest.raises(ProvenanceError, match="manifest"):
        _backfill(tmp_path, date(2024, 3, 4), 5, seed=43, no_realism=True)

    assert _date_folders(tmp_path) == folders
    assert (path.read_bytes() if path.exists() else None) == before


def test_the_cli_exits_2_when_the_manifest_is_lost_and_dates_exist(tmp_path, capsys):
    main(["init", "--output", str(tmp_path)])
    main(["backfill", "--output", str(tmp_path), "--start-date", "2024-03-01", "--days", "2"])
    (tmp_path / "manifest.json").unlink()
    with pytest.raises(SystemExit) as exit_info:
        main(["run", "--output", str(tmp_path), "--date", "2024-03-10", "--no-realism"])
    assert exit_info.value.code == 2
    assert "--rebuild-manifest" in capsys.readouterr().err


def test_rebuild_manifest_lets_a_run_into_a_folder_with_a_lost_manifest(tmp_path):
    cmd_init(seed=42, output_dir=tmp_path)
    _backfill(tmp_path, date(2024, 3, 1), 3)
    (tmp_path / "manifest.json").unlink()
    cmd_backfill(
        seed=42, output_dir=tmp_path, start_date=date(2024, 3, 4), end_date=None, days=2,
        no_realism=False, rebuild_manifest=True,
    )
    assert _manifest(tmp_path)["dates_generated"] == [
        f"2024-03-0{i}" for i in range(1, 6)
    ]


def test_an_empty_or_init_only_folder_needs_no_manifest_flag(tmp_path):
    empty = tmp_path / "empty"
    cmd_init(seed=42, output_dir=empty)
    (empty / "manifest.json").unlink()
    _backfill(empty, date(2024, 3, 1), 1)
    assert len(_date_folders(empty)) == 1


def test_init_does_not_bypass_the_lost_manifest_refusal(tmp_path, capsys):
    """init, then backfill with another seed, on a folder whose manifest was lost."""
    main(["init", "--output", str(tmp_path)])
    main(["backfill", "--output", str(tmp_path), "--start-date", "2024-03-01", "--days", "2"])
    (tmp_path / "manifest.json").unlink()
    folders = _date_folders(tmp_path)

    with pytest.raises(SystemExit) as exit_info:
        main(["init", "--output", str(tmp_path)])
    assert exit_info.value.code == 2
    assert "--rebuild-manifest" in capsys.readouterr().err
    assert not (tmp_path / "manifest.json").exists(), "init must not write a fresh manifest"

    with pytest.raises(SystemExit) as exit_info:
        main(["backfill", "--output", str(tmp_path), "--start-date", "2024-03-03",
              "--days", "2", "--seed", "43"])
    assert exit_info.value.code == 2
    assert _date_folders(tmp_path) == folders


def test_init_with_rebuild_manifest_leaves_the_manifest_for_the_run_that_rebuilds_it(tmp_path):
    main(["init", "--output", str(tmp_path)])
    main(["backfill", "--output", str(tmp_path), "--start-date", "2024-03-01", "--days", "2"])
    (tmp_path / "manifest.json").unlink()

    main(["init", "--output", str(tmp_path), "--rebuild-manifest"])
    assert not (tmp_path / "manifest.json").exists()

    main(["backfill", "--output", str(tmp_path), "--start-date", "2024-03-03",
          "--days", "1", "--rebuild-manifest"])
    assert _manifest(tmp_path)["dates_generated"] == ["2024-03-01", "2024-03-02", "2024-03-03"]


def test_init_on_an_initialised_folder_with_a_manifest_is_unchanged(tmp_path):
    main(["init", "--output", str(tmp_path)])
    main(["backfill", "--output", str(tmp_path), "--start-date", "2024-03-01", "--days", "2"])
    before = (tmp_path / "manifest.json").read_bytes()
    main(["init", "--output", str(tmp_path)])
    assert (tmp_path / "manifest.json").read_bytes() == before


# A first run that stopped after writing dates but before recording them.


def _first_backfill_stopped_before_the_manifest(out: Path) -> None:
    """init, then one day with realism whose manifest update never happened."""
    cmd_init(seed=42, output_dir=out)
    init_manifest = (out / "manifest.json").read_bytes()
    _backfill(out, date(2024, 3, 1), 1)
    (out / "manifest.json").write_bytes(init_manifest)
    assert _manifest(out)["dates_generated"] == []
    assert len(_date_folders(out)) == 1


def test_dates_the_manifest_does_not_list_refuse_a_run_with_another_realism_source(tmp_path):
    _first_backfill_stopped_before_the_manifest(tmp_path)
    folders = _date_folders(tmp_path)
    before = (tmp_path / "manifest.json").read_bytes()

    with pytest.raises(ProvenanceError, match="--rebuild-manifest"):
        _backfill(tmp_path, date(2024, 3, 2), 2, no_realism=True)

    assert _date_folders(tmp_path) == folders, "a refused run must write no date"
    assert (tmp_path / "manifest.json").read_bytes() == before


def test_rebuild_manifest_accepts_dates_the_manifest_does_not_list(tmp_path):
    _first_backfill_stopped_before_the_manifest(tmp_path)
    cmd_backfill(
        seed=42, output_dir=tmp_path, start_date=date(2024, 3, 2), end_date=None, days=2,
        no_realism=False, rebuild_manifest=True,
    )
    manifest = _manifest(tmp_path)
    assert manifest["dates_generated"] == ["2024-03-01", "2024-03-02", "2024-03-03"]
    assert manifest["realism_source"] == "bundled_fixture"
