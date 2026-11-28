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
from knot_shore.config import DEPARTMENTS, STORES
from knot_shore.promotions import generate_promotions
from knot_shore.sales_generator import generate_day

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


def _adjust_with(dept_df, sum_df, sales_mult, margin_adj=0.0, labor_mult=1.0):
    with patch("knot_shore.realism._nominal_sales_multiplier", return_value=sales_mult), \
         patch("knot_shore.realism._margin_adjustment", return_value=margin_adj), \
         patch("knot_shore.realism._labor_cost_multiplier", return_value=labor_mult):
        return realism.adjust(dept_df.copy(), sum_df.copy(), _DATE)


def test_neutral_multipliers_reproduce_stage1(_base_frames):
    dept_df, sum_df = _base_frames
    out_dept, out_sum = _adjust_with(dept_df, sum_df, sales_mult=1.0)
    pd.testing.assert_frame_equal(dept_df, out_dept)
    pd.testing.assert_frame_equal(sum_df, out_sum)


def test_sales_multiplier_scales_transactions_with_sales(_base_frames):
    """A 5% sales lift raises transactions by about 5%, row by row."""
    dept_df, sum_df = _base_frames
    out_dept, _ = _adjust_with(dept_df, sum_df, sales_mult=1.05)
    ratio = out_dept["transactions"] / dept_df["transactions"]
    # Integer rounding of small departments allows some slack.
    assert ratio.between(1.03, 1.07).all()
    # Same ticket noise, so the average ticket barely moves.
    assert (out_dept["avg_ticket"] - dept_df["avg_ticket"]).abs().max() < 1.0


def test_adjust_is_deterministic(_base_frames):
    dept_df, sum_df = _base_frames
    a, _ = _adjust_with(dept_df, sum_df, sales_mult=1.05)
    b, _ = _adjust_with(dept_df, sum_df, sales_mult=1.05)
    pd.testing.assert_frame_equal(a, b)
