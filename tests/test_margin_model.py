"""
test_margin_model.py

Cost of goods is what the store paid for the product, so it does not
shrink when the shelf price is discounted. A promotion therefore lowers
gross margin percent: a department with margin m sold at discount d
earns (m - d) / (1 - d) on net sales. When the supplier funds a share f
of the discount (PROMO_VENDOR_FUNDING), cost falls by f x discount and
the margin is (m - d + f x d) / (1 - d).
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from knot_shore.config import DEPARTMENTS
from knot_shore.sales_generator import generate_day
from tests.reference_chain import STORES

_PRODUCE = next(d for d in DEPARTMENTS if d["department_name"] == "Produce")
_D = date(2025, 7, 1)


def _promo(discount_pct: float, promo_type: str = "loss_leader", dept: dict = _PRODUCE):
    return pd.DataFrame(
        [{
            "promo_id": 1,
            "department_id": dept["department_id"],
            "promo_name": "Test Sale",
            "promo_type": promo_type,
            "discount_pct": discount_pct,
            "start_date": _D,
            "end_date": _D,
            "lift_factor": 1.0,
        }]
    )


def _produce_row(promos_df: pd.DataFrame, dept_meta: dict = _PRODUCE) -> pd.Series:
    dept, _ = generate_day(_D, stores=STORES[:1], promos_df=promos_df, global_seed=42)
    return dept[dept["department_id"] == dept_meta["department_id"]].iloc[0]


_GROCERY = next(d for d in DEPARTMENTS if d["department_name"] == "Grocery (Center Store)")


def test_vendor_funded_bogo_keeps_a_thin_positive_margin():
    """BOGO is vendor-funded: the supplier covers half the discount.

    Grocery (27% margin) at 50% off earns (0.27 - 0.50 + 0.5 x 0.50) / 0.50 = 4%,
    instead of the -46% an unfunded BOGO would show.
    """
    row = _produce_row(_promo(0.50, "bogo", _GROCERY), _GROCERY)
    assert row["gross_margin_pct"] == pytest.approx(0.04, abs=1e-3)


def test_unfunded_loss_leader_can_sell_below_cost():
    """A 35% loss leader on Grocery (27% margin) is below cost: (0.27 - 0.35) / 0.65."""
    row = _produce_row(_promo(0.35, "loss_leader", _GROCERY), _GROCERY)
    assert row["gross_margin_pct"] == pytest.approx((0.27 - 0.35) / 0.65, abs=1e-3)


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
