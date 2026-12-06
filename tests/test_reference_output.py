"""
test_reference_output.py - The reference chain's output stays the same.

A full two-year backfill (2024-01-01 to 2025-12-31) for seed 42 and the
holdout seed 43 must reproduce the committed values in
tests/expected/reference-8.json: every store-day, department-day and
anomaly-log value, the department and calendar dimensions, and the
promotion schedule. dim_stores must match on every field except the
address fields.

The live chain, knot-shore, must give its stores 1-8 exactly the same
values for the same seed and window: they are the reference stores, and
each store draws only from its own random streams.

Each backfill takes about half a minute, so these tests are marked slow:
run them with `pytest -m slow`.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from knot_shore.chain import load_chain
from knot_shore.cli import cmd_backfill, cmd_init
from tests.reference_output import DAILY_TABLES, file_sha256, table_digest

pytestmark = pytest.mark.slow

EXPECTED: dict[str, Any] = json.loads(
    (Path(__file__).parent / "expected" / "reference-8.json").read_text(encoding="utf-8")
)
SEEDS = sorted(EXPECTED["seeds"])

# The street address is presentation, not generated data.
ADDRESS_FIELDS = {"address", "street", "subdivision"}


@pytest.fixture(scope="module", params=SEEDS)
def reference_tree(request, tmp_path_factory) -> tuple[str, Path]:
    seed = request.param
    out = tmp_path_factory.mktemp(f"reference-{seed}")
    cmd_init(seed=int(seed), output_dir=out)
    cmd_backfill(
        seed=int(seed), output_dir=out, start_date=None, end_date=None,
        days=731, no_realism=False,
    )
    return seed, out


def test_daily_values_match_reference(reference_tree):
    seed, out = reference_tree
    for table in DAILY_TABLES:
        assert table_digest(out, table) == EXPECTED["seeds"][seed]["tables"][table], table


def test_other_files_are_byte_identical(reference_tree):
    seed, out = reference_tree
    for rel, digest in EXPECTED["seeds"][seed]["files"].items():
        assert file_sha256(out / rel) == digest, rel


def test_dim_stores_differs_only_in_address_fields(reference_tree):
    _, out = reference_tree
    actual = pd.read_csv(out / "dimensions" / "dim_stores.csv", dtype=str, keep_default_na=False)
    expected = pd.DataFrame(EXPECTED["dim_stores"])
    compared = [c for c in expected.columns if c not in ADDRESS_FIELDS]
    pd.testing.assert_frame_equal(
        actual[compared].reset_index(drop=True), expected[compared].reset_index(drop=True)
    )


@pytest.fixture(scope="module")
def live_tree(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("knot-shore-42")
    chain = load_chain("knot-shore")
    cmd_init(seed=42, output_dir=out, chain=chain)
    cmd_backfill(
        seed=42, output_dir=out, start_date=None, end_date=None,
        days=731, no_realism=False, chain=chain,
    )
    return out


def test_live_chain_stores_1_to_8_match_the_reference_values(live_tree):
    for table in DAILY_TABLES:
        digest = table_digest(live_tree, table, store_ids=range(1, 9))
        assert digest == EXPECTED["seeds"]["42"]["tables"][table], table
