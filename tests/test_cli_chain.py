"""
test_cli_chain.py - Choosing a chain on the command line.

Every generating command takes --chain (a built-in name or a path) and
defaults to reference-8. The seed defaults to the chain's seed. A folder
keeps the chain it was initialised with: generating another chain into
it is refused, because dim_stores would no longer describe the files.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest
import yaml

from knot_shore.cli import main
from knot_shore.output import daily_dir_for

D = "2025-01-02"


def _tiny_chain(folder: Path, seed: int = 7, **calendar: str) -> Path:
    folder.mkdir()
    data: dict[str, object] = {
        "chain_id": "tiny",
        "seed": seed,
        "stores": [
            {"store_id": 1, "profile": "value-market", "sqft": 33_000,
             "base_daily_revenue": 50_000.0, "open_date": "2019-05-01", "region": "North"},
            {"store_id": 2, "profile": "urban-dense", "sqft": 26_000,
             "base_daily_revenue": 61_000.0, "open_date": "2020-05-01"},
        ],
    }
    if calendar:
        data["calendar"] = calendar
    (folder / "chain.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
    return folder


def test_init_writes_the_chosen_chain_to_dim_stores(tmp_path):
    chain = _tiny_chain(tmp_path / "tiny")
    out = tmp_path / "out"
    main(["init", "--chain", str(chain), "--output", str(out)])
    dim = pd.read_csv(out / "dimensions" / "dim_stores.csv", dtype=str, keep_default_na=False)
    assert dim["store_id"].tolist() == ["1", "2"]
    assert dim["store_name"].tolist() == ["Store 1", "Store 2"]
    assert dim["region"].tolist() == ["North", ""]
    assert dim["street"].tolist() == ["", ""]


def test_seed_defaults_to_the_chain_seed(tmp_path):
    chain = _tiny_chain(tmp_path / "tiny", seed=7)
    a, b = tmp_path / "a", tmp_path / "b"
    for out, extra in ((a, []), (b, ["--seed", "7"])):
        main(["init", "--chain", str(chain), "--output", str(out), *extra])
        main(["backfill", "--chain", str(chain), "--output", str(out), "--start-date", D,
              "--days", "1", "--no-realism", *extra])
    rel = daily_dir_for(Path(), date(2025, 1, 2)) / "store_summary.csv"
    assert (a / rel).read_bytes() == (b / rel).read_bytes()
    assert json.loads((a / "manifest.json").read_text())["global_seed"] == 7


def test_manifest_records_the_chain(tmp_path):
    out = str(tmp_path)
    main(["init", "--chain", "knot-shore", "--output", out])
    main(["backfill", "--chain", "knot-shore", "--output", out, "--start-date", D,
          "--days", "1", "--no-realism"])
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest["chain_id"] == "knot-shore"
    assert len(manifest["chain_definition_sha256"]) == 64


def test_a_folder_refuses_a_different_chain(tmp_path, capsys):
    out = str(tmp_path)
    main(["init", "--output", out])  # reference-8
    with pytest.raises(SystemExit) as exc_info:
        main(["backfill", "--chain", "knot-shore", "--output", out, "--start-date", D,
              "--days", "1", "--no-realism"])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "initialised for a different chain" in err
    assert "dim_stores has 8 stores, chain 'knot-shore' has 34" in err


def test_an_unknown_chain_is_a_usage_error(tmp_path, capsys):
    with pytest.raises(SystemExit) as exc_info:
        main(["init", "--chain", "nowhere", "--output", str(tmp_path)])
    assert exc_info.value.code == 2
    assert "no chain 'nowhere'" in capsys.readouterr().err


def test_dates_outside_the_chains_calendar_are_refused(tmp_path, capsys):
    chain = _tiny_chain(tmp_path / "tiny", start="2024-01-01", end="2024-12-31")
    out = str(tmp_path / "out")
    main(["init", "--chain", str(chain), "--output", out])
    with pytest.raises(SystemExit) as exc_info:
        main(["backfill", "--chain", str(chain), "--output", out, "--start-date", "2024-12-31",
              "--days", "2", "--no-realism"])
    assert exc_info.value.code == 2
    assert "outside chain 'tiny''s calendar 2024-01-01 to 2024-12-31: 2025-01-01" in (
        capsys.readouterr().err
    )


def test_a_shorter_calendar_keeps_the_promotions_of_the_full_one(tmp_path):
    chain = _tiny_chain(tmp_path / "tiny", start="2024-01-01", end="2024-12-31")
    short = tmp_path / "short"
    main(["init", "--chain", str(chain), "--output", str(short)])  # chain seed 7
    cal = pd.read_csv(short / "dimensions" / "dim_calendar.csv")
    assert (cal["date_key"].min(), cal["date_key"].max(), len(cal)) == (
        "2024-01-01", "2024-12-31", 366,
    )
    from knot_shore.promotions import generate_promotions

    expected = generate_promotions(seed=7)
    expected = expected[
        (expected["end_date"] >= date(2024, 1, 1)) & (expected["start_date"] <= date(2024, 12, 31))
    ]
    written = pd.read_csv(short / "promotions" / "promotions.csv")
    assert written["promo_id"].tolist() == expected["promo_id"].tolist()


def test_reports_name_stores_from_places_or_by_id(tmp_path):
    chain = _tiny_chain(tmp_path / "tiny")
    out = str(tmp_path / "out")
    main(["init", "--chain", str(chain), "--output", out])
    main(["run", "--chain", str(chain), "--output", out, "--date", D, "--no-realism"])
    text = (tmp_path / "out" / "reports" / D / "store_002_report.txt").read_text()
    assert text.startswith("TINY - DAILY STORE REPORT")
    assert "Store: Store 2 (#002)" in text


def test_init_alone_records_the_chain_in_the_manifest(tmp_path):
    main(["init", "--chain", "knot-shore", "--seed", "7", "--output", str(tmp_path)])
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest["chain_id"] == "knot-shore"
    assert len(manifest["chain_definition_sha256"]) == 64
    assert manifest["global_seed"] == 7
    assert manifest["dates_generated"] == []
    assert manifest["last_invocation_dates"] == []
    assert manifest["total_dates_generated"] == 0
    assert manifest["last_command"] == "init"


def test_a_later_backfill_writes_the_same_manifest_with_or_without_init_first(tmp_path):
    def backfill_manifest(out: Path, init_first: bool) -> dict:
        if init_first:
            main(["init", "--output", str(out)])
        else:
            # init writes dimensions and promotions; a manifest-free tree is the old behaviour
            main(["init", "--output", str(out)])
            (out / "manifest.json").unlink(missing_ok=True)
        main(["backfill", "--output", str(out), "--start-date", D, "--days", "2", "--no-realism"])
        manifest = json.loads((out / "manifest.json").read_text())
        manifest.pop("last_run")
        return manifest

    assert backfill_manifest(tmp_path / "a", True) == backfill_manifest(tmp_path / "b", False)


def test_init_does_not_disturb_an_existing_manifest(tmp_path):
    out = str(tmp_path)
    main(["init", "--output", out])
    main(["backfill", "--output", out, "--start-date", D, "--days", "1", "--no-realism"])
    before = (tmp_path / "manifest.json").read_bytes()
    main(["init", "--output", out])
    assert (tmp_path / "manifest.json").read_bytes() == before
