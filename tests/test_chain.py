"""
test_chain.py - Chain and places files: loading and validation.

A chain file says which stores exist, their profiles and when they open;
a places file only says what they are called and where they are. Every
rule below is one a person editing the files can break, and each must
fail with a message that names the store and the problem.
"""

from __future__ import annotations

import hashlib
from datetime import date
from pathlib import Path
from typing import Any

import pytest
import yaml

from knot_shore.chain import ChainError, load_chain
from knot_shore.profiles import BUILTIN_PROFILES


def _store(store_id: int, **overrides: Any) -> dict[str, Any]:
    return {
        "store_id": store_id,
        "profile": "urban-dense",
        "sqft": 26_000,
        "base_daily_revenue": 60_000.0,
        "open_date": "2020-01-01",
        **overrides,
    }


def _write_chain(
    folder: Path, stores: list[dict[str, Any]], places: dict[str, Any] | None = None,
    **chain_fields: Any,
) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    data = {"chain_id": "tiny", "stores": stores, **chain_fields}
    (folder / "chain.yaml").write_text(yaml.safe_dump(data), encoding="utf-8")
    if places is not None:
        (folder / "places.yaml").write_text(yaml.safe_dump(places), encoding="utf-8")
    return folder


def test_a_chain_loads_from_a_folder_or_its_chain_file(tmp_path):
    folder = _write_chain(tmp_path / "tiny", [_store(1), _store(2)])
    assert load_chain(folder).store_ids() == [1, 2]
    assert load_chain(folder / "chain.yaml").store_ids() == [1, 2]


def test_defaults_are_seed_42_and_the_full_supported_calendar(tmp_path):
    chain = load_chain(_write_chain(tmp_path / "tiny", [_store(1)]))
    assert chain.seed == 42
    assert (chain.calendar.start, chain.calendar.end) == (date(2023, 1, 1), date(2030, 12, 31))


def test_stores_come_back_in_store_id_order(tmp_path):
    chain = load_chain(_write_chain(tmp_path / "tiny", [_store(3), _store(1), _store(2)]))
    assert chain.store_ids() == [1, 2, 3]


def test_unknown_profile_is_rejected_with_the_store_and_known_profiles(tmp_path):
    folder = _write_chain(tmp_path / "tiny", [_store(1), _store(2, profile="rural-town")])
    with pytest.raises(ChainError, match="unknown profile 'rural-town' \\(store 2\\); known"):
        load_chain(folder)


def test_chain_id_may_be_64_characters_but_not_65(tmp_path):
    longest = "a" * 64
    ok = load_chain(_write_chain(tmp_path / "ok", [_store(1)], chain_id=longest))
    assert ok.chain_id == longest
    with pytest.raises(ChainError, match="chain_id"):
        load_chain(_write_chain(tmp_path / "long", [_store(1)], chain_id="a" * 65))


def test_duplicate_store_ids_are_rejected(tmp_path):
    folder = _write_chain(tmp_path / "tiny", [_store(1), _store(2), _store(2)])
    with pytest.raises(ChainError, match="duplicate store ids: 2"):
        load_chain(folder)


@pytest.mark.parametrize("close", ["2019-06-01", "2020-01-01"])
def test_a_store_must_close_after_it_opens(tmp_path, close):
    folder = _write_chain(tmp_path / "tiny", [_store(1, close_date=close)])
    with pytest.raises(ChainError, match="store 1 opens 2020-01-01 but closes"):
        load_chain(folder)


def test_calendar_must_sit_inside_the_supported_range(tmp_path):
    folder = _write_chain(
        tmp_path / "tiny", [_store(1)], calendar={"start": "2022-01-01", "end": "2024-12-31"}
    )
    with pytest.raises(ChainError, match="outside the engine's supported range"):
        load_chain(folder)


def test_unknown_keys_are_rejected(tmp_path):
    folder = _write_chain(tmp_path / "tiny", [_store(1, store_name="Corner Shop")])
    with pytest.raises(ChainError, match="stores.0.store_name"):
        load_chain(folder)


def test_broken_yaml_is_reported_with_the_file(tmp_path):
    folder = tmp_path / "tiny"
    folder.mkdir()
    (folder / "chain.yaml").write_text("stores: [\n", encoding="utf-8")
    with pytest.raises(ChainError, match="chain.yaml: not valid YAML"):
        load_chain(folder)


def test_the_chain_is_parsed_from_the_bytes_that_were_hashed(tmp_path, monkeypatch):
    """chain.yaml is read once: a second read could see another version of
    the file, and the hash would then name a definition that was not used."""
    folder = _write_chain(tmp_path / "tiny", [_store(1), _store(2)])
    chain_file = folder / "chain.yaml"
    raw = chain_file.read_bytes()
    later = yaml.safe_dump({"chain_id": "tiny", "stores": [_store(7)]})
    real_read_text = Path.read_text

    def read_text(self: Path, *args: Any, **kwargs: Any) -> str:
        if self == chain_file:
            return later
        return real_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_text)
    chain = load_chain(folder)
    assert chain.definition_sha256 == hashlib.sha256(raw).hexdigest()
    assert chain.store_ids() == [1, 2]


def test_a_chain_can_define_its_own_profile(tmp_path):
    rural = {**BUILTIN_PROFILES.get("value-market").model_dump(mode="json"), "name": "rural-town"}
    folder = _write_chain(
        tmp_path / "tiny", [_store(1, profile="rural-town")], profiles=[rural]
    )
    chain = load_chain(folder)
    assert chain.profiles.get("rural-town").labor_pct == 0.120
    assert "rural-town" not in BUILTIN_PROFILES


def test_open_date_is_inclusive_and_close_date_exclusive(tmp_path):
    folder = _write_chain(
        tmp_path / "tiny",
        [_store(1), _store(2, open_date="2024-03-01", close_date="2024-03-03")],
    )
    chain = load_chain(folder)
    open_on = {d: [s.store_id for s in chain.stores_open_on(date(2024, 3, d))] for d in (1, 2, 3)}
    assert open_on == {1: [1, 2], 2: [1, 2], 3: [1]}
    assert [s["store_id"] for s in chain.engine_stores(on=date(2024, 2, 29))] == [1]


# ---------------------------------------------------------------------------
# Places
# ---------------------------------------------------------------------------

PLACE = {
    "store_id": 1, "display_name": "Tiny - Corner", "street": "Main St",
    "subdivision": "Old Town", "city": "Smallville", "zip": "63000", "county_fips": "29189",
}


def test_without_places_stores_display_by_id(tmp_path):
    chain = load_chain(_write_chain(tmp_path / "tiny", [_store(1), _store(17)]))
    rows = chain.dim_store_records()
    assert [r["store_name"] for r in rows] == ["Store 1", "Store 17"]
    assert all(r["street"] is None and r["city"] is None for r in rows)
    assert chain.display_name == "tiny"


def test_places_supply_names_and_addresses_for_dimension_rows(tmp_path):
    folder = _write_chain(
        tmp_path / "tiny", [_store(1, region="Downtown"), _store(2)],
        places={"chain_display_name": "Tiny Mart", "stores": [PLACE]},
    )
    chain = load_chain(folder)
    first, second = chain.dim_store_records()
    assert first["store_name"] == "Tiny - Corner"
    assert (first["street"], first["subdivision"], first["city"], first["zip"]) == (
        "Main St", "Old Town", "Smallville", "63000",
    )
    assert first["region"] == "Downtown"
    assert second["store_name"] == "Store 2"
    assert chain.display_name == "Tiny Mart"


def test_a_place_for_a_store_not_in_the_chain_is_rejected(tmp_path):
    folder = _write_chain(
        tmp_path / "tiny", [_store(1)],
        places={"chain_display_name": "Tiny", "stores": [PLACE, {**PLACE, "store_id": 9}]},
    )
    with pytest.raises(ChainError, match="names stores that are not in chain 'tiny': 9"):
        load_chain(folder)


def test_two_places_for_one_store_are_rejected(tmp_path):
    folder = _write_chain(
        tmp_path / "tiny", [_store(1)],
        places={"chain_display_name": "Tiny", "stores": [PLACE, PLACE]},
    )
    with pytest.raises(ChainError, match="more than one place for store ids: 1"):
        load_chain(folder)


def test_zip_must_be_five_digits(tmp_path):
    folder = _write_chain(
        tmp_path / "tiny", [_store(1)],
        places={"chain_display_name": "Tiny", "stores": [{**PLACE, "zip": "6300"}]},
    )
    with pytest.raises(ChainError, match="stores.0.zip"):
        load_chain(folder)


def test_places_never_change_what_generation_sees(tmp_path):
    bare = load_chain(_write_chain(tmp_path / "bare", [_store(1)]))
    placed = load_chain(
        _write_chain(
            tmp_path / "placed", [_store(1)],
            places={"chain_display_name": "Tiny", "stores": [PLACE]},
        )
    )
    assert bare.engine_stores() == placed.engine_stores()


def test_unknown_chain_name_lists_the_builtin_chains():
    with pytest.raises(ChainError, match="built-in chain \\(knot-shore, reference-8\\)"):
        load_chain("no-such-chain")
