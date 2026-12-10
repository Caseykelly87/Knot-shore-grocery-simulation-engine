"""
test_seeding.py

Business rules for the random streams behind every generated number:

  - Reproducible: the same (seed, date) gives the same data every time.
  - Seed independent: seed N on day d shares no draws with seed N+1 on
    day d-1 (adjacent seeds are different datasets, not shifted copies).
  - Store independent: adding or removing a store leaves every other
    store's rows unchanged, in Stage 1 and in anomaly injection.
  - run/backfill identical: a date written by `run` (including its
    year-ago date) is byte-identical to the same date written by
    `backfill`.
"""

from __future__ import annotations

import hashlib
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

import knot_shore.realism as realism
from knot_shore import anomalies, seeding
from knot_shore.config import DEPARTMENTS, GLOBAL_SEED
from knot_shore.output import daily_dir_for
from knot_shore.sales_generator import generate_day
from tests.reference_chain import STORES

D = date(2024, 8, 14)

_EXTRA_STORE = {
    **STORES[0],
    "store_id": 9,
    "store_name": "Knot Shore - Test Store",
    "base_daily_revenue": 70_000.00,
}


def _gen(seed: int, d: date, stores: list[dict], promos_df: pd.DataFrame):
    return generate_day(
        target_date=d,
        stores=stores,
        departments=DEPARTMENTS,
        promos_df=promos_df,
        global_seed=seed,
    )


def test_same_key_gives_same_stream():
    a = seeding.stream(GLOBAL_SEED, D, seeding.STAGE_SALES, 1).random(20)
    b = seeding.stream(GLOBAL_SEED, D, seeding.STAGE_SALES, 1).random(20)
    np.testing.assert_array_equal(a, b)


def test_adjacent_seed_and_date_do_not_share_draws():
    """Seed 43 on day d must not replay seed 42 on day d+1 (or any other key)."""
    a = seeding.stream(43, D, seeding.STAGE_SALES, 1).random(50)
    b = seeding.stream(42, D + timedelta(days=1), seeding.STAGE_SALES, 1).random(50)
    assert not np.isin(a, b).any()


def test_stages_and_stores_get_different_streams():
    keys = [
        (seeding.STAGE_SALES, 1),
        (seeding.STAGE_SALES, 2),
        (seeding.STAGE_ANOMALIES, 1),
        (seeding.STAGE_ANOMALIES, 2),
    ]
    draws = [tuple(seeding.stream(GLOBAL_SEED, D, s, k).random(5)) for s, k in keys]
    assert len(set(draws)) == len(draws)


def test_negative_seed_rejected():
    with pytest.raises(ValueError, match="non-negative"):
        seeding.stream(-1, D, seeding.STAGE_SALES, 1)


def test_adjacent_seeds_produce_unrelated_data(promos_df):
    """The noise behind seed 43 / day d shares no value with seed 42 / day d+1.

    Values at the clip bounds are excluded: clipping makes those exact
    values common to any two streams.
    """
    from knot_shore.config import NOISE_CLIP_LOWER, NOISE_CLIP_UPPER

    dept_43, _ = _gen(43, D, STORES, promos_df)
    dept_42_next, _ = _gen(42, D + timedelta(days=1), STORES, promos_df)
    for col in ("sales_noise", "ticket_noise", "units_noise"):
        a = dept_43[col].values
        a = a[(a > NOISE_CLIP_LOWER) & (a < NOISE_CLIP_UPPER)]
        assert len(a) > 40, col
        assert not np.isin(a, dept_42_next[col].values).any(), col


def test_adding_a_store_leaves_other_stores_unchanged(promos_df):
    base_dept, base_sum = _gen(GLOBAL_SEED, D, STORES, promos_df)
    more_dept, more_sum = _gen(GLOBAL_SEED, D, STORES + [_EXTRA_STORE], promos_df)

    kept = more_dept[more_dept["store_id"] != 9].reset_index(drop=True)
    pd.testing.assert_frame_equal(base_dept.reset_index(drop=True), kept)
    kept_sum = more_sum[more_sum["store_id"] != 9].reset_index(drop=True)
    pd.testing.assert_frame_equal(base_sum.reset_index(drop=True), kept_sum)


def test_removing_a_store_leaves_other_stores_unchanged(promos_df):
    base_dept, _ = _gen(GLOBAL_SEED, D, STORES, promos_df)
    fewer = [s for s in STORES if s["store_id"] != 3]
    fewer_dept, _ = _gen(GLOBAL_SEED, D, fewer, promos_df)

    expected = base_dept[base_dept["store_id"] != 3].reset_index(drop=True)
    pd.testing.assert_frame_equal(expected, fewer_dept.reset_index(drop=True))


def test_anomaly_draws_are_per_store(promos_df):
    """A store's anomaly decision does not depend on which other stores exist."""
    stores = STORES + [_EXTRA_STORE]
    hits_full: dict[int, list] = {}
    hits_base: dict[int, list] = {}
    # Sweep dates until at least a few anomalies have fired.
    for offset in range(60):
        d = D + timedelta(days=offset)
        dept, summ = _gen(GLOBAL_SEED, d, stores, promos_df)
        _, _, log_full = anomalies.inject(dept, summ, d, global_seed=GLOBAL_SEED)
        dept_b, summ_b = _gen(GLOBAL_SEED, d, STORES, promos_df)
        _, _, log_base = anomalies.inject(dept_b, summ_b, d, global_seed=GLOBAL_SEED)
        hits_full[offset] = log_full[log_full["store_id"] != 9].values.tolist()
        hits_base[offset] = log_base.values.tolist()
    assert sum(len(v) for v in hits_base.values()) > 0
    assert hits_full == hits_base


def _hash_tree(folder):
    return {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(folder.glob("*.csv"))
    }


def test_run_and_backfill_write_identical_files(tmp_path, monkeypatch):
    """`run --date 2025-07-01` and `backfill` agree byte-for-byte on shared dates."""
    from knot_shore.cli import cmd_backfill, cmd_init, cmd_run

    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    run_dir = tmp_path / "run"
    bf_dir = tmp_path / "backfill"

    realism.clear_cache()
    cmd_init(seed=GLOBAL_SEED, output_dir=run_dir)
    cmd_run(seed=GLOBAL_SEED, output_dir=run_dir, anchor=date(2025, 7, 1), no_realism=False)

    realism.clear_cache()
    cmd_init(seed=GLOBAL_SEED, output_dir=bf_dir)
    cmd_backfill(
        seed=GLOBAL_SEED, output_dir=bf_dir,
        start_date=date(2024, 7, 1), end_date=None, days=1, no_realism=False,
    )
    cmd_backfill(
        seed=GLOBAL_SEED, output_dir=bf_dir,
        start_date=None, end_date=date(2025, 7, 1), days=7, no_realism=False,
    )

    shared = [date(2024, 7, 1)] + [date(2025, 7, 1) - timedelta(days=i) for i in range(7)]
    for d in shared:
        a = _hash_tree(daily_dir_for(run_dir, d))
        b = _hash_tree(daily_dir_for(bf_dir, d))
        assert len(a) == 3
        assert a == b, d
