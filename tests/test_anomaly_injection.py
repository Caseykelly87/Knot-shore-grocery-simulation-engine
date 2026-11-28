"""
test_anomaly_injection.py

Verify that anomaly injection:
  - Produces an anomaly_log with correct schema (even when empty)
  - Creates the correct data effect for each anomaly type
  - Does not inject more than one anomaly per store per date
  - anomaly_summary() returns correct counts
"""

from __future__ import annotations

import math
from datetime import date

import numpy as np
import pandas as pd
import pytest

from knot_shore.anomalies import (
    TYPE_DUPLICATE,
    TYPE_INTEGRITY,
    TYPE_MARGIN,
    TYPE_MISSING,
    _inject_duplicate_row,
    _inject_integrity_breach,
    _inject_margin_outlier,
    _inject_missing_department,
    anomaly_summary,
    inject,
)
from knot_shore.config import DEPARTMENTS, GLOBAL_SEED, STORES
from knot_shore.promotions import generate_promotions
from knot_shore.sales_generator import generate_day

TEST_DATE = date(2025, 4, 10)
STORE_ID = 1
DEPT_ID = 1  # Produce


@pytest.fixture(scope="module")
def base_dept_df():
    promos = generate_promotions(seed=GLOBAL_SEED)
    dept_df, _ = generate_day(
        target_date=TEST_DATE,
        stores=STORES,
        departments=DEPARTMENTS,
        promos_df=promos,
        global_seed=GLOBAL_SEED,
    )
    return dept_df


@pytest.fixture(scope="module")
def base_summary_df():
    promos = generate_promotions(seed=GLOBAL_SEED)
    _, summary_df = generate_day(
        target_date=TEST_DATE,
        stores=STORES,
        departments=DEPARTMENTS,
        promos_df=promos,
        global_seed=GLOBAL_SEED,
    )
    return summary_df


# ---------------------------------------------------------------------------
# Schema test
# ---------------------------------------------------------------------------

def test_anomaly_log_columns(base_dept_df, base_summary_df):
    """anomaly_log always has the required columns, even with 0 data rows."""
    _, _, log = inject(
        base_dept_df.copy(), base_summary_df.copy(), TEST_DATE, global_seed=99999
    )
    expected_cols = {"date_key", "store_id", "department_id", "anomaly_type", "description"}
    assert expected_cols <= set(log.columns), \
        f"Missing columns: {expected_cols - set(log.columns)}"


# ---------------------------------------------------------------------------
# Individual injector behaviour
# ---------------------------------------------------------------------------

def test_integrity_breach_breaks_net_sales(base_dept_df, base_summary_df):
    """_inject_integrity_breach adds an offset to net_sales, breaking the invariant."""
    rng = np.random.default_rng(0)
    mod_dept, description = _inject_integrity_breach(
        base_dept_df.copy(), STORE_ID, DEPT_ID, rng
    )

    mask = (mod_dept["store_id"] == STORE_ID) & (mod_dept["department_id"] == DEPT_ID)
    row = mod_dept[mask].iloc[0]
    # net_sales should now differ from gross_sales − discount_amount
    expected_net = round(row["gross_sales"] - row["discount_amount"], 2)
    assert abs(row["net_sales"] - expected_net) > 0.01, \
        "Integrity breach did not change net_sales"
    assert TYPE_INTEGRITY in description or "net_sales" in description


def test_missing_department_removes_row(base_dept_df, base_summary_df):
    """_inject_missing_department removes the target dept row."""
    original_count = len(base_dept_df)
    mod_dept, mod_summary, description = _inject_missing_department(
        base_dept_df.copy(), base_summary_df.copy(), STORE_ID, DEPT_ID
    )
    assert len(mod_dept) == original_count - 1, \
        "Expected one fewer row after missing-department injection"

    # The missing dept should not appear
    mask = (mod_dept["store_id"] == STORE_ID) & (mod_dept["department_id"] == DEPT_ID)
    assert not mask.any(), "Removed department still present in dept_df"

    # Summary totals should reflect only remaining depts
    remaining = mod_dept[mod_dept["store_id"] == STORE_ID]
    summary_row = mod_summary[mod_summary["store_id"] == STORE_ID].iloc[0]
    assert abs(summary_row["net_sales_total"] - remaining["net_sales"].sum()) <= 0.05


def test_missing_department_keeps_labor_pct_consistent(base_dept_df, base_summary_df):
    """The only tell of a missing department is the missing row.

    labor_cost is a store-level figure and stays as recorded, but
    labor_cost_pct must still equal labor_cost / net_sales_total after the
    totals are recomputed, or the summary carries a second, unlogged error.
    """
    _, mod_summary, _ = _inject_missing_department(
        base_dept_df.copy(), base_summary_df.copy(), STORE_ID, DEPT_ID
    )
    row = mod_summary[mod_summary["store_id"] == STORE_ID].iloc[0]
    assert row["labor_cost_pct"] == round(row["labor_cost"] / row["net_sales_total"], 4)


def test_margin_outlier_produces_unusual_margin(base_dept_df, base_summary_df):
    """_inject_margin_outlier produces gross_margin_pct outside normal range."""
    rng_fixed = np.random.default_rng(0)

    mod_dept, description = _inject_margin_outlier(
        base_dept_df.copy(), STORE_ID, DEPT_ID, rng_fixed
    )

    mask = (mod_dept["store_id"] == STORE_ID) & (mod_dept["department_id"] == DEPT_ID)
    margin = float(mod_dept[mask]["gross_margin_pct"].iloc[0])

    # Should be outside the normal [0.05, 0.85] range
    assert margin < 0 or margin > 0.85, \
        f"Margin outlier produced margin={margin:.4f}, expected outside [0, 0.85]"


def test_duplicate_row_adds_row(base_dept_df, base_summary_df):
    """_inject_duplicate_row adds one extra row."""
    original_count = len(base_dept_df)
    mod_dept, description = _inject_duplicate_row(
        base_dept_df.copy(), STORE_ID, DEPT_ID
    )
    assert len(mod_dept) == original_count + 1, \
        "Duplicate row injection did not add a row"

    # The target dept should appear twice for that store
    mask = (mod_dept["store_id"] == STORE_ID) & (mod_dept["department_id"] == DEPT_ID)
    assert mask.sum() == 2, f"Expected 2 rows for store={STORE_ID} dept={DEPT_ID}, got {mask.sum()}"


# ---------------------------------------------------------------------------
# inject() function integration
# ---------------------------------------------------------------------------

def test_inject_output_schema_and_anomaly_validity(base_dept_df, base_summary_df):
    """inject() returns the documented triple with a well-formed anomaly log.

    For every seed the anomaly_log must carry the five-column schema, every
    logged anomaly_type must be one of the four known types, and every log
    row must reference a store and department present in the input frame
    with a non-empty description.
    """
    valid_types = {TYPE_INTEGRITY, TYPE_MISSING, TYPE_MARGIN, TYPE_DUPLICATE}
    log_cols = {"date_key", "store_id", "department_id", "anomaly_type", "description"}
    input_stores = set(base_dept_df["store_id"])
    input_depts = set(base_dept_df["department_id"])

    for seed in [0, 1, 42, 12345]:
        dept_out, summary_out, log = inject(
            base_dept_df.copy(), base_summary_df.copy(), TEST_DATE, global_seed=seed
        )
        assert isinstance(dept_out, pd.DataFrame)
        assert isinstance(summary_out, pd.DataFrame)
        assert log_cols <= set(log.columns), (
            f"seed {seed}: anomaly_log missing columns {log_cols - set(log.columns)}"
        )

        for _, row in log.iterrows():
            assert row["anomaly_type"] in valid_types, (
                f"seed {seed}: unknown anomaly_type {row['anomaly_type']!r}"
            )
            assert row["store_id"] in input_stores, (
                f"seed {seed}: anomaly references unknown store {row['store_id']}"
            )
            assert row["department_id"] in input_depts, (
                f"seed {seed}: anomaly references unknown department {row['department_id']}"
            )
            assert isinstance(row["description"], str) and row["description"], (
                f"seed {seed}: anomaly row has an empty description"
            )


def test_inject_at_most_one_anomaly_per_store(base_dept_df, base_summary_df):
    """Each store should have at most 1 anomaly entry in the log."""
    # Run across many seeds to get varied anomaly patterns
    for seed in range(50):
        _, _, log = inject(
            base_dept_df.copy(), base_summary_df.copy(), TEST_DATE, global_seed=seed
        )
        if not log.empty:
            counts = log.groupby("store_id").size()
            assert (counts <= 1).all(), \
                f"Seed {seed}: multiple anomalies for one store: {counts[counts > 1]}"


# ---------------------------------------------------------------------------
# Injection-rate statistical validation
# ---------------------------------------------------------------------------

def test_injection_rate_within_binomial_confidence_interval(base_dept_df, base_summary_df):
    """Empirical injection rate is statistically consistent with the 5% contract.

    Business-correctness. inject() fires one independent Bernoulli(p) trial per
    store-day (config.ANOMALY_PROBABILITY = 0.05), so the number of anomalies
    injected over N store-day trials is Binomial(N, p). A single fixed-seed run
    produces exactly one count and so validates only the RNG wiring, not the
    rate. To exercise the *rate mechanism* this accumulates a large sample of
    independent trials by sweeping a fixed sequence of integer seeds: each call
    draws one Bernoulli per store, and consecutive seeds feed numpy's
    SeedSequence to give independent PCG64 streams. All eight stores are
    populated, so every fire appends exactly one log row and len(log) is the
    success count per call.

    The center is the documented 5% contract hardcoded as DOCUMENTED_RATE, not
    read back from config.ANOMALY_PROBABILITY: validating against the
    externally-known value (rather than the constant the mechanism itself reads)
    is what gives the test teeth — a config change to a wrong rate makes the
    empirical rate drift away from 0.05 and fails this assertion instead of
    moving the target in lockstep with it.

    The seed sweep is fixed, so p̂ is deterministic and the test is reproducible.
    It asserts |p̂ - p| <= z * sqrt(p*(1-p)/N) with z = 3.9 (~99.99% two-sided).
    The normal approximation holds because N*p and N*(1-p) are both far above 10
    at this N. The bound is wide enough that a correct engine essentially never
    fails by chance, yet tight enough to reject a clearly-wrong rate: doubling to
    0.10 or halving to 0.02 lands tens of standard errors outside it.
    """
    DOCUMENTED_RATE = 0.05  # contract: 5% per store-day (README, config.ANOMALY_PROBABILITY)
    p = DOCUMENTED_RATE
    n_calls = 1500
    trials_per_call = len(STORES)  # one Bernoulli draw per store-day

    fires = 0
    for seed in range(n_calls):
        # inject() copies its inputs internally, so base_dept_df / base_summary_df
        # are never mutated and can be reused across the sweep.
        _, _, log = inject(base_dept_df, base_summary_df, TEST_DATE, global_seed=seed)
        fires += len(log)

    n_trials = n_calls * trials_per_call
    p_hat = fires / n_trials

    z = 3.9  # ~99.99% two-sided normal bound on a Binomial(N, p) proportion
    tolerance = z * math.sqrt(p * (1.0 - p) / n_trials)

    assert abs(p_hat - p) <= tolerance, (
        f"Empirical injection rate {p_hat:.5f} over N={n_trials} trials is outside "
        f"the {z}σ binomial interval around {p} "
        f"(|Δ|={abs(p_hat - p):.5f} > {tolerance:.5f})"
    )


# ---------------------------------------------------------------------------
# anomaly_summary()
# ---------------------------------------------------------------------------

def test_anomaly_summary_counts():
    log = pd.DataFrame([
        {"date_key": TEST_DATE, "store_id": 1, "department_id": 1,
         "anomaly_type": TYPE_INTEGRITY, "description": "x"},
        {"date_key": TEST_DATE, "store_id": 2, "department_id": 2,
         "anomaly_type": TYPE_MISSING, "description": "y"},
    ])
    s = anomaly_summary(log)
    assert s["total_injected"] == 2
    assert s["by_type"]["integrity_breach"] == 1
    assert s["by_type"]["missing_department"] == 1
    assert s["by_type"]["margin_outlier"] == 0
    assert s["by_type"]["duplicate_row"] == 0


def test_inject_reproducible_regardless_of_row_order():
    """inject() must produce the same anomaly log regardless of input row order.

    Uses date(2024, 8, 1) / seed=42 — confirmed to produce anomalies that
    select a department from the store's dept_id list, exposing the ordering
    sensitivity of pd.Series.unique() on the unpatched code.
    """
    from knot_shore.promotions import generate_promotions  # noqa: PLC0415

    _date = date(2024, 8, 1)
    promos = generate_promotions(seed=42)
    dept_df, sum_df = generate_day(
        target_date=_date,
        stores=STORES,
        departments=DEPARTMENTS,
        promos_df=promos,
        global_seed=42,
    )

    cols = ["store_id", "department_id", "anomaly_type", "description"]

    _, _, a = inject(dept_df.copy(), sum_df.copy(), _date, global_seed=42)
    shuffled = dept_df.iloc[::-1].reset_index(drop=True)
    _, _, b = inject(shuffled, sum_df.copy(), _date, global_seed=42)

    pd.testing.assert_frame_equal(
        a.sort_values(cols).reset_index(drop=True)[cols],
        b.sort_values(cols).reset_index(drop=True)[cols],
        check_like=False,
    )


def test_anomaly_summary_empty():
    log = pd.DataFrame(
        columns=["date_key", "store_id", "department_id", "anomaly_type", "description"]
    )
    s = anomaly_summary(log)
    assert s["total_injected"] == 0
    assert all(v == 0 for v in s["by_type"].values())
