"""
test_shipped_chains.py - The two chains that ship with the engine.

reference-8 is the original eight stores; knot-shore is the live chain
as the owner approved it: twenty stores trading on 2024-01-01, then two
openings a year through 2030, on the Missouri side of the St. Louis area.
"""

from __future__ import annotations

from collections import Counter
from datetime import date

import pytest

from knot_shore.chain import builtin_chain_names, load_chain

DATA_START = date(2024, 1, 1)
# St. Louis City, St. Louis County, St. Charles County, Jefferson County.
MISSOURI_SIDE_FIPS = {"29510", "29189", "29183", "29099"}


@pytest.fixture(scope="module")
def reference():
    return load_chain("reference-8")


@pytest.fixture(scope="module")
def live():
    return load_chain("knot-shore")


def test_both_chains_ship():
    assert builtin_chain_names() == ["knot-shore", "reference-8"]


def test_reference_chain_is_eight_stores_open_before_the_data_starts(reference):
    assert reference.store_ids() == list(range(1, 9))
    assert all(s.open_date < DATA_START for s in reference.stores)


def test_live_chain_opens_twenty_stores_then_two_a_year(live):
    assert live.store_ids() == list(range(1, 35))
    assert len(live.stores_open_on(DATA_START)) == 20
    openings = Counter(s.open_date.year for s in live.stores if s.open_date > DATA_START)
    assert openings == {year: 2 for year in range(2024, 2031)}


def test_live_chain_opens_new_stores_in_id_order(live):
    new = [s for s in live.stores if s.open_date > DATA_START]
    assert [s.store_id for s in new] == list(range(21, 35))
    assert [s.open_date for s in new] == sorted(s.open_date for s in new)


def test_live_chain_stores_1_to_8_are_the_reference_stores(reference, live):
    live_by_id = {s.store_id: s for s in live.stores}
    for store in reference.stores:
        assert live_by_id[store.store_id] == store


@pytest.mark.parametrize("name", ["reference-8", "knot-shore"])
def test_every_store_has_a_place_on_the_missouri_side_without_a_house_number(name):
    chain = load_chain(name)
    for row in chain.dim_store_records():
        assert row["store_name"].startswith("Knot Shore - "), row
        assert row["street"] and not row["street"][0].isdigit(), row
        assert row["county_fips"] in MISSOURI_SIDE_FIPS, row
        assert row["region"], row


@pytest.mark.parametrize("name", ["reference-8", "knot-shore"])
def test_chain_files_are_plain_ascii(name):
    chain = load_chain(name)
    assert chain.source is not None
    for path in chain.source.parent.glob("*.yaml"):
        path.read_bytes().decode("ascii")
