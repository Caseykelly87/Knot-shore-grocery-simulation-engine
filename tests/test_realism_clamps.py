"""
test_realism_clamps.py

Verify that realism engine guard-rail clamps hold:
  - Combined sales_volume_multiplier stays within [0.90, 1.10]
  - Adjusted margin stays within [0.05, 0.70]
  - Labor cost multiplier stays within [0.90, 1.15]

Tests use patched series lookups to feed extreme values and confirm clamping.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock, patch

import pytest

from knot_shore.config import (
    REALISM_LABOR_CLAMP,
    REALISM_MARGIN_MAX,
    REALISM_MARGIN_MIN,
    REALISM_SALES_CLAMP,
)

TEST_DATE = date(2024, 6, 1)


def _make_lookup(value: float, baseline: float):
    """Return mock _lookup and _get_baseline functions returning given values."""
    def fake_lookup(engine, key, dt):
        return value

    def fake_baseline(engine, key):
        return baseline

    return fake_lookup, fake_baseline


def test_sales_multiplier_upper_clamp():
    """Extreme positive sentiment + zero unemployment should be clamped to 1.10."""
    from knot_shore.realism import _nominal_sales_multiplier

    engine = MagicMock()
    # Supply very positive values: sentiment 3× baseline, zero unemployment
    with patch("knot_shore.realism._lookup", side_effect=lambda e, k, d: 300.0), \
         patch("knot_shore.realism._get_baseline", side_effect=lambda e, k: 100.0):
        result = _nominal_sales_multiplier(engine, TEST_DATE)

    assert result == REALISM_SALES_CLAMP[1], \
        f"Sales multiplier {result} not clamped to {REALISM_SALES_CLAMP[1]}"


def test_sales_multiplier_lower_clamp():
    """Food deflation, collapsing sentiment and high unemployment clamp to 0.90."""
    from knot_shore.realism import _nominal_sales_multiplier

    engine = MagicMock()
    # Food prices halved, very low sentiment, very high unemployment
    values = {"ERS_FOOD_HOME": 50.0, "SENTIMENT": 20.0, "UNRATE": 200.0}
    baselines = {"ERS_FOOD_HOME": 100.0, "SENTIMENT": 100.0, "UNRATE": 100.0}

    with patch(
        "knot_shore.realism._lookup",
        side_effect=lambda e, k, d: values.get(k, 100.0),
    ), patch(
        "knot_shore.realism._get_baseline",
        side_effect=lambda e, k: baselines.get(k, 100.0),
    ):
        result = _nominal_sales_multiplier(engine, TEST_DATE)

    assert result == REALISM_SALES_CLAMP[0], \
        f"Sales multiplier {result} not clamped to {REALISM_SALES_CLAMP[0]}"


def _pinned_lookup(ers_value: float):
    """Lookup that moves only the department margin series; all others stay at baseline."""
    from knot_shore.config import ERS_DEPT_MAP, SERIES_ERS_ALL_FOOD

    margin_series = set(ERS_DEPT_MAP.values()) | {SERIES_ERS_ALL_FOOD}

    def lookup(engine, key, dt):
        return ers_value if key in margin_series else 100.0

    return lookup


def _margin_rates_after_adjust(dept_df, summary_df, monkeypatch, ers_value: float):
    """Run realism.adjust with margin series pinned and return margin_rate by department."""
    import knot_shore.realism as realism
    from knot_shore.config import DEPARTMENTS

    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism.clear_cache()
    try:
        with patch("knot_shore.realism._lookup", side_effect=_pinned_lookup(ers_value)), \
             patch("knot_shore.realism._get_baseline", return_value=100.0):
            adjusted, _ = realism.adjust(dept_df.copy(), summary_df.copy(), TEST_DATE)
    finally:
        realism.clear_cache()
    names = {d["department_id"]: d["department_name"] for d in DEPARTMENTS}
    by_id = adjusted.groupby("department_id")["margin_rate"].first()
    return by_id.rename(index=names)


def test_margin_adjustment_clamped_to_min(dept_df, summary_df, monkeypatch):
    """A tenfold cost index must not push any department below REALISM_MARGIN_MIN."""
    from knot_shore.config import DEPARTMENTS
    from knot_shore.realism import _margin_adjustment

    with patch("knot_shore.realism._lookup", side_effect=_pinned_lookup(1000.0)), \
         patch("knot_shore.realism._get_baseline", return_value=100.0):
        unclamped = {
            d["department_name"]: d["base_margin_pct"]
            + _margin_adjustment(None, TEST_DATE, d["department_name"])
            for d in DEPARTMENTS
        }
    # The scenario only means something if the raw adjustment is out of range.
    assert all(v < REALISM_MARGIN_MIN for v in unclamped.values())

    rates = _margin_rates_after_adjust(dept_df, summary_df, monkeypatch, 1000.0)

    assert (rates == REALISM_MARGIN_MIN).all(), rates.to_dict()


def test_margin_adjustment_clamped_to_max(dept_df, summary_df, monkeypatch):
    """A zero cost index lifts margins; the result must not exceed REALISM_MARGIN_MAX."""
    from knot_shore.config import DEPARTMENTS
    from knot_shore.realism import _margin_adjustment

    with patch("knot_shore.realism._lookup", side_effect=_pinned_lookup(0.0)), \
         patch("knot_shore.realism._get_baseline", return_value=100.0):
        unclamped = {
            d["department_name"]: d["base_margin_pct"]
            + _margin_adjustment(None, TEST_DATE, d["department_name"])
            for d in DEPARTMENTS
        }
    over = {name for name, v in unclamped.items() if v > REALISM_MARGIN_MAX}
    # Bakery (0.55 base) is the department the scenario pushes over the cap.
    assert "Bakery" in over

    rates = _margin_rates_after_adjust(dept_df, summary_df, monkeypatch, 0.0)

    assert rates.max() <= REALISM_MARGIN_MAX
    for name in over:
        assert rates[name] == REALISM_MARGIN_MAX
    # Departments that stay in range pass through unclamped.
    for name, value in unclamped.items():
        if name not in over:
            assert rates[name] == pytest.approx(value)


def test_labor_multiplier_upper_clamp():
    """Wages 3× baseline should be clamped to 1.15."""
    from knot_shore.realism import _labor_cost_multiplier

    engine = MagicMock()
    with patch("knot_shore.realism._lookup", return_value=300.0), \
         patch("knot_shore.realism._get_baseline", return_value=100.0):
        result = _labor_cost_multiplier(engine, TEST_DATE)

    assert result <= REALISM_LABOR_CLAMP[1] + 1e-9, \
        f"Labor multiplier {result} exceeds upper clamp {REALISM_LABOR_CLAMP[1]}"


def test_labor_multiplier_lower_clamp():
    """Wages near zero should be clamped to 0.90."""
    from knot_shore.realism import _labor_cost_multiplier

    engine = MagicMock()
    with patch("knot_shore.realism._lookup", return_value=1.0), \
         patch("knot_shore.realism._get_baseline", return_value=100.0):
        result = _labor_cost_multiplier(engine, TEST_DATE)

    assert result >= REALISM_LABOR_CLAMP[0] - 1e-9, \
        f"Labor multiplier {result} below lower clamp {REALISM_LABOR_CLAMP[0]}"


def test_missing_series_returns_neutral():
    """When a series has no data, multiplier defaults to neutral (1.0 / 0.0)."""
    from knot_shore.realism import (
        _labor_cost_multiplier,
        _margin_adjustment,
        _nominal_sales_multiplier,
    )

    engine = MagicMock()
    with patch("knot_shore.realism._lookup", return_value=None), \
         patch("knot_shore.realism._get_baseline", return_value=None):
        sales_mult = _nominal_sales_multiplier(engine, TEST_DATE)
        margin_adj = _margin_adjustment(engine, TEST_DATE, "Produce")
        labor_mult = _labor_cost_multiplier(engine, TEST_DATE)

    assert sales_mult == 1.0, f"Expected 1.0, got {sales_mult}"
    assert margin_adj == 0.0, f"Expected 0.0, got {margin_adj}"
    assert labor_mult == 1.0, f"Expected 1.0, got {labor_mult}"
