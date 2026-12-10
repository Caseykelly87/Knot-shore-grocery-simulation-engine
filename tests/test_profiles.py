"""
test_profiles.py - The profile registry.

Generation resolves a store's profile by name through a registry. The
three built-in profiles carry the config tables; a chain may add more,
and a profile defined outside config generates exactly as a built-in one
with the same parameters.
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest
from pydantic import ValidationError

from knot_shore.config import DEPT_SHARE, DOW_FACTORS, LABOR_PCT
from knot_shore.profiles import BUILTIN_PROFILES, Profile, UnknownProfileError
from knot_shore.sales_generator import generate_day

D = date(2025, 3, 3)  # a Monday inside the SNAP window


def test_builtin_profiles_are_the_three_trade_areas():
    assert BUILTIN_PROFILES.names() == ["suburban-family", "urban-dense", "value-market"]


def test_builtin_profiles_carry_the_config_tables():
    urban = BUILTIN_PROFILES.get("urban-dense")
    assert urban.dept_share == DEPT_SHARE["urban-dense"]
    assert list(urban.dow_factors) == DOW_FACTORS["urban-dense"]
    assert urban.labor_pct == LABOR_PCT["urban-dense"]


def test_unknown_profile_names_the_known_ones():
    with pytest.raises(UnknownProfileError, match="known profiles: suburban-family, urban-dense"):
        BUILTIN_PROFILES.get("rural-town")


def _copy_of(name: str, new_name: str, **changes: object) -> Profile:
    data = BUILTIN_PROFILES.get(name).model_dump()
    data.update(name=new_name, **changes)
    return Profile(**data)


def test_department_shares_must_cover_every_department_and_sum_to_one():
    shares = dict(DEPT_SHARE["suburban-family"])
    shares.pop("Bakery")
    with pytest.raises(ValidationError, match="missing: \\['Bakery'\\]"):
        _copy_of("suburban-family", "short-mix", dept_share=shares)
    shares = {k: v * 1.1 for k, v in DEPT_SHARE["suburban-family"].items()}
    with pytest.raises(ValidationError, match="must sum to 1.0"):
        _copy_of("suburban-family", "too-much", dept_share=shares)


def test_size_range_must_be_ordered():
    with pytest.raises(ValidationError, match="sqft_range"):
        _copy_of("value-market", "odd-size", sqft_range=(40_000, 30_000))


def test_extended_registry_adds_profiles_without_changing_the_builtins():
    rural = _copy_of("value-market", "rural-town")
    extended = BUILTIN_PROFILES.extended([rural])
    assert "rural-town" in extended
    assert "rural-town" not in BUILTIN_PROFILES


def test_extended_registry_refuses_to_redefine_a_name():
    with pytest.raises(ValueError, match="already defined: urban-dense"):
        BUILTIN_PROFILES.extended([_copy_of("suburban-family", "urban-dense")])


def test_a_chain_defined_profile_generates_like_the_builtin_it_copies(promos_df):
    registry = BUILTIN_PROFILES.extended([_copy_of("urban-dense", "city-copy")])
    store = {"store_id": 4, "base_daily_revenue": 68_000.0}
    a_dept, a_sum = generate_day(
        D, [{**store, "trade_area_profile": "urban-dense"}], promos_df=promos_df, profiles=registry
    )
    b_dept, b_sum = generate_day(
        D, [{**store, "trade_area_profile": "city-copy"}], promos_df=promos_df, profiles=registry
    )
    pd.testing.assert_frame_equal(a_dept, b_dept)
    pd.testing.assert_frame_equal(a_sum, b_sum)


def test_a_changed_profile_parameter_changes_sales(promos_df):
    # Monday factor 0.92 -> 1.84 doubles every department's gross sales.
    dow = list(BUILTIN_PROFILES.get("urban-dense").dow_factors)
    dow[0] *= 2
    registry = BUILTIN_PROFILES.extended([_copy_of("urban-dense", "busy-monday", dow_factors=dow)])
    store = {"store_id": 4, "base_daily_revenue": 68_000.0}
    base, _ = generate_day(
        D, [{**store, "trade_area_profile": "urban-dense"}], promos_df=promos_df, profiles=registry
    )
    busy, _ = generate_day(
        D, [{**store, "trade_area_profile": "busy-monday"}], promos_df=promos_df, profiles=registry
    )
    ratio = busy["gross_sales"] / base["gross_sales"]
    assert ratio.between(1.999, 2.001).all()
