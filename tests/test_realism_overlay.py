"""
test_realism_overlay.py

Stage 2 is an overlay on Stage 1: it scales and re-derives, it does not
draw new random numbers. With every multiplier neutral it must return
Stage 1's numbers exactly, and with a sales multiplier it must move
transactions in proportion to net sales rather than reshuffling them.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import patch

import pandas as pd
import pytest

import knot_shore.realism as realism
from knot_shore.config import DEPARTMENTS
from knot_shore.promotions import generate_promotions
from knot_shore.sales_generator import generate_day
from tests.reference_chain import STORES

_DATE = date(2024, 8, 1)


@pytest.fixture(autouse=True)
def _reset_realism_cache():
    # The realism layer caches its resolved source in module globals; other
    # test files can leave it set to "none", which would make adjust()
    # return early.
    realism.clear_cache()
    yield
    realism.clear_cache()


@pytest.fixture(scope="module")
def _base_frames():
    promos = generate_promotions(seed=42)
    return generate_day(
        target_date=_DATE,
        stores=STORES,
        departments=DEPARTMENTS,
        promos_df=promos,
        global_seed=42,
    )


def _adjust_with(dept_df, sum_df, sales_mult, price_factor=1.0, margin_adj=0.0, labor_mult=1.0):
    with patch("knot_shore.realism._nominal_sales_multiplier", return_value=sales_mult), \
         patch("knot_shore.realism._cpi_price_factor", return_value=price_factor), \
         patch("knot_shore.realism._margin_adjustment", return_value=margin_adj), \
         patch("knot_shore.realism._labor_cost_multiplier", return_value=labor_mult):
        return realism.adjust(dept_df.copy(), sum_df.copy(), _DATE)


def test_neutral_multipliers_reproduce_stage1(_base_frames):
    dept_df, sum_df = _base_frames
    out_dept, out_sum = _adjust_with(dept_df, sum_df, sales_mult=1.0)
    pd.testing.assert_frame_equal(dept_df, out_dept)
    pd.testing.assert_frame_equal(sum_df, out_sum)


def test_volume_lift_adds_shoppers_at_the_same_ticket(_base_frames):
    """A 5% lift with no price change raises transactions by about 5%, row by row."""
    dept_df, sum_df = _base_frames
    out_dept, _ = _adjust_with(dept_df, sum_df, sales_mult=1.05, price_factor=1.0)
    ratio = out_dept["transactions"] / dept_df["transactions"]
    # Integer rounding of small departments allows some slack.
    assert ratio.between(1.03, 1.07).all()
    assert (out_dept["avg_ticket"] - dept_df["avg_ticket"]).abs().max() < 1.0


def test_inflation_raises_prices_not_shopper_counts(_base_frames):
    """5% food inflation with no volume change: the same baskets cost 5% more.

    Net sales rise 5%, transactions and units stay put (to within one,
    from integer rounding), and the average ticket rises 5%.
    """
    dept_df, sum_df = _base_frames
    out_dept, _ = _adjust_with(dept_df, sum_df, sales_mult=1.05, price_factor=1.05)
    assert (out_dept["net_sales"] / dept_df["net_sales"]).between(1.049, 1.051).all()
    assert (out_dept["transactions"] - dept_df["transactions"]).abs().max() <= 1
    assert (out_dept["units_sold"] - dept_df["units_sold"]).abs().max() <= 1
    big = dept_df["transactions"] >= 100
    ticket_ratio = out_dept.loc[big, "avg_ticket"] / dept_df.loc[big, "avg_ticket"]
    assert ticket_ratio.between(1.04, 1.06).all()
