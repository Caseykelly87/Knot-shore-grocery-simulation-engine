"""
factors.py - Factor lookup functions for the sales waterfall.

Functions:
  seasonal_factor(seasonal_profile, month) -> float
  dow_factor(profile, day_of_week_num) -> float
  snap_factor(profile, is_snap_window) -> float
  promo_volume_factor(department_name, date, promos_df) -> tuple[float, float, bool, float]
    Returns (lift_factor, discount_pct, promo_active, vendor_funding)
  yoy_growth_factor(date) -> float
  labor_pct_adjusted(profile, year) -> float

Store-profile factors take a profiles.Profile, so a profile defined in a
chain file works the same way as a built-in one.
"""

from __future__ import annotations

from datetime import date

import pandas as pd

from knot_shore.config import (
    DEPARTMENTS,
    LABOR_WAGE_DRIFT,
    PROMO_VENDOR_FUNDING,
    SEASONAL_FACTORS,
    SNAP_FACTOR_OFF,
    YOY_BASE_DATE,
    YOY_GROWTH_RATE,
)
from knot_shore.profiles import Profile

# Department-name -> department-id map, built once from config.DEPARTMENTS.
# promos_df carries department_id (never department_name); the lookup
# bridges the caller's by-name argument to the by-id column on the frame.
_DEPT_ID_BY_NAME: dict[str, int] = {
    d["department_name"]: d["department_id"] for d in DEPARTMENTS
}


def seasonal_factor(seasonal_profile: str, month: int) -> float:
    """Return the seasonal multiplier for the given profile and month (1-12)."""
    return SEASONAL_FACTORS[seasonal_profile][month - 1]


def dow_factor(profile: Profile, day_of_week_num: int) -> float:
    """Return the day-of-week multiplier for the given store profile.

    day_of_week_num: 1=Monday ... 7=Sunday (isoweekday convention).
    """
    return profile.dow_factors[day_of_week_num - 1]


def snap_factor(profile: Profile, is_snap_window: bool) -> float:
    """Return the SNAP uplift factor for the given store profile."""
    if is_snap_window:
        return profile.snap_factor
    return SNAP_FACTOR_OFF


def promo_volume_factor(
    department_name: str,
    target_date: date,
    promos_df: pd.DataFrame,
) -> tuple[float, float, bool, float]:
    """Return (lift_factor, discount_pct, promo_active, vendor_funding) for a department and date.

    Searches promos_df for an active promotion matching the department and date range.
    vendor_funding is the share of the discount the supplier pays
    (config.PROMO_VENDOR_FUNDING by promo_type). Returns (1.0, 0.0, False, 0.0)
    when no promotion is active.
    """
    if promos_df.empty:
        return (1.0, 0.0, False, 0.0)

    dept_id = _DEPT_ID_BY_NAME.get(department_name)
    if dept_id is None:
        return (1.0, 0.0, False, 0.0)

    dept_mask = promos_df["department_id"] == dept_id
    date_mask = (promos_df["start_date"] <= target_date) & (promos_df["end_date"] >= target_date)
    active = promos_df[dept_mask & date_mask]

    if active.empty:
        return (1.0, 0.0, False, 0.0)

    # Use the first matching active promotion
    row = active.iloc[0]
    funding = PROMO_VENDOR_FUNDING.get(str(row.get("promo_type", "")), 0.0)
    return (float(row["lift_factor"]), float(row["discount_pct"]), True, funding)


def yoy_growth_factor(target_date: date) -> float:
    """Return the year-over-year growth multiplier anchored to YOY_BASE_DATE."""
    days = (target_date - YOY_BASE_DATE).days
    return float((1 + YOY_GROWTH_RATE) ** (days / 365.25))


def labor_pct_adjusted(profile: Profile, year: int) -> float:
    """Return the labor cost percentage for the store profile, adjusted for wage drift.

    Compounds LABOR_WAGE_DRIFT annually from 2023 (base year).
    """
    base = profile.labor_pct
    years_elapsed = year - 2023
    return base * (1 + LABOR_WAGE_DRIFT) ** years_elapsed
