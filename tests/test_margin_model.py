"""
test_margin_model.py

Cost of goods is what the store paid for the product, so it does not
shrink when the shelf price is discounted. A promotion therefore lowers
gross margin percent: a department with margin m sold at discount d
earns (m - d) / (1 - d) on net sales.
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from knot_shore.config import DEPARTMENTS, STORES
from knot_shore.sales_generator import generate_day

_PRODUCE = next(d for d in DEPARTMENTS if d["department_name"] == "Produce")
_D = date(2025, 7, 1)


def _promo(discount_pct: float) -> pd.DataFrame:
    return pd.DataFrame(
        [{
            "promo_id": 1,
            "department_id": _PRODUCE["department_id"],
            "promo_name": "Test Sale",
            "promo_type": "loss_leader",
            "discount_pct": discount_pct,
            "start_date": _D,
            "end_date": _D,
            "lift_factor": 1.0,
        }]
    )


def _produce_row(promos_df: pd.DataFrame) -> pd.Series:
    dept, _ = generate_day(_D, stores=STORES[:1], promos_df=promos_df, global_seed=42)
    return dept[dept["department_id"] == _PRODUCE["department_id"]].iloc[0]


def test_loss_leader_lowers_margin_percent():
    """A 30% loss leader on Produce (48% margin) earns about 25.7%, not 48%."""
    row = _produce_row(_promo(0.30))
    assert row["gross_margin_pct"] == pytest.approx((0.48 - 0.30) / (1 - 0.30), abs=1e-3)


def test_discount_does_not_change_cogs():
    """Lift is 1.0 in the fixture, so the same units cost the same with or without a promo."""
    full_price = _produce_row(pd.DataFrame())
    discounted = _produce_row(_promo(0.30))
    assert discounted["gross_sales"] == full_price["gross_sales"]
    assert discounted["cogs"] == full_price["cogs"]
    assert discounted["net_sales"] < full_price["net_sales"]


def test_unpromoted_rows_earn_base_margin(dept_df):
    base = {d["department_id"]: d["base_margin_pct"] for d in DEPARTMENTS}
    plain = dept_df[~dept_df["promo_flag"]]
    expected = plain["department_id"].map(base)
    assert (plain["gross_margin_pct"] - expected).abs().max() <= 1e-3


def test_promoted_rows_earn_less_than_base_margin(dept_df):
    base = {d["department_id"]: d["base_margin_pct"] for d in DEPARTMENTS}
    promoted = dept_df[dept_df["promo_flag"]]
    assert not promoted.empty, "fixture date has no promotions"
    assert (promoted["gross_margin_pct"] < promoted["department_id"].map(base)).all()
