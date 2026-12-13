"""
test_calendar.py

Verify dim_calendar correctness:
  - Row count: 2,922 rows (2023-01-01 through 2030-12-31)
  - SNAP windows: day-of-month 1-10 only
  - Holidays: known dates flagged correctly
  - Fiscal periods: 1-12, covering 4-4-5 pattern
  - Weekend flags: Saturday (6) and Sunday (7) only
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from knot_shore.dimensions import generate_dim_calendar


@pytest.fixture(scope="module")
def calendar_df():
    return generate_dim_calendar()


def test_row_count(calendar_df):
    # 2023-01-01 to 2030-12-31 inclusive = 2922 days
    assert len(calendar_df) == 2922, f"Expected 2922 rows, got {len(calendar_df)}"


def test_date_range(calendar_df):
    assert calendar_df["date_key"].min() == date(2023, 1, 1)
    assert calendar_df["date_key"].max() == date(2030, 12, 31)


def test_snap_window_definition(calendar_df):
    """is_snap_window must be True for days 1-10, False otherwise."""
    snap_true = calendar_df[calendar_df["is_snap_window"]]
    snap_false = calendar_df[~calendar_df["is_snap_window"]]

    assert (snap_true["date_key"].apply(lambda d: d.day) <= 10).all(), \
        "SNAP window True for day > 10"
    assert (snap_false["date_key"].apply(lambda d: d.day) > 10).all(), \
        "SNAP window False for day <= 10"


def test_weekend_flag(calendar_df):
    """is_weekend must be True for Saturday/Sunday (dow_num 6/7), False otherwise."""
    weekend_true = calendar_df[calendar_df["is_weekend"]]
    weekend_false = calendar_df[~calendar_df["is_weekend"]]

    assert weekend_true["day_of_week_num"].isin([6, 7]).all(), \
        "is_weekend=True for non-weekend day"
    assert (~weekend_false["day_of_week_num"].isin([6, 7])).all(), \
        "is_weekend=False for weekend day"


def test_day_of_week_num_is_the_iso_weekday_of_the_date(calendar_df):
    """Monday is 1 and Sunday is 7, whatever the row order or year."""
    expected = calendar_df["date_key"].map(lambda d: d.isoweekday())
    assert (calendar_df["day_of_week_num"] == expected).all()


def test_known_holidays(calendar_df):
    """Check a sample of known holiday dates."""
    cal = calendar_df.set_index("date_key")

    # New Year's Day 2024
    row = cal.loc[date(2024, 1, 1)]
    assert row["is_holiday"], "2024-01-01 should be a holiday"
    assert row["holiday_name"] == "New Year's Day"

    # Thanksgiving 2024 = 4th Thursday of November = Nov 28
    row = cal.loc[date(2024, 11, 28)]
    assert row["is_holiday"], "2024-11-28 should be Thanksgiving"
    assert "Thanksgiving" in row["holiday_name"]

    # Christmas Day 2025
    row = cal.loc[date(2025, 12, 25)]
    assert row["is_holiday"]
    assert row["holiday_name"] == "Christmas Day"

    # Independence Day 2023
    row = cal.loc[date(2023, 7, 4)]
    assert row["is_holiday"]
    assert row["holiday_name"] == "Independence Day"


def test_non_holidays_not_flagged(calendar_df):
    cal = calendar_df.set_index("date_key")
    # A random mid-week date that is definitely not a holiday
    row = cal.loc[date(2024, 3, 20)]
    assert not row["is_holiday"]
    assert row["holiday_name"] is None or pd.isna(row["holiday_name"])


def test_fiscal_week_and_year_follow_iso_8601(calendar_df):
    """The fiscal year is the ISO 8601 week-numbering year.

    ISO weeks start on Monday and week 1 contains the year's first
    Thursday, so the fiscal year can start in late December or end in
    early January. These dates are independently checkable against any
    ISO week calendar.
    """
    cal = calendar_df.set_index("date_key")
    expected = {
        date(2023, 1, 1): (2022, 52),    # Sunday, still the last ISO week of 2022
        date(2023, 1, 2): (2023, 1),
        date(2024, 1, 1): (2024, 1),
        date(2024, 7, 1): (2024, 27),
        date(2024, 12, 30): (2025, 1),   # Monday that starts ISO 2025-W01
        date(2024, 12, 31): (2025, 1),
        date(2025, 6, 15): (2025, 24),
        date(2025, 12, 29): (2026, 1),
    }
    for d, (fy, wk) in expected.items():
        assert (cal.loc[d, "fiscal_year"], cal.loc[d, "fiscal_week"]) == (fy, wk), d


def test_week_53_belongs_to_period_12(calendar_df):
    """2026 has 53 ISO weeks; week 53 (Dec 28 2026 to Jan 3 2027) closes period 12."""
    cal = calendar_df.set_index("date_key")
    for d in (date(2026, 12, 28), date(2026, 12, 31), date(2027, 1, 3)):
        row = cal.loc[d]
        assert (row["fiscal_year"], row["fiscal_week"], row["fiscal_period"]) == (2026, 53, 12)
        assert row["fiscal_quarter"] == 4
    assert cal.loc[date(2027, 1, 4), "fiscal_week"] == 1
    assert cal.loc[date(2027, 1, 4), "fiscal_year"] == 2027


def test_fiscal_fields_are_mutually_consistent(calendar_df):
    """Week, period, quarter and year never disagree, including at year edges."""
    assert calendar_df["fiscal_week"].between(1, 53).all()
    expected_quarter = (calendar_df["fiscal_period"] - 1) // 3 + 1
    assert (calendar_df["fiscal_quarter"] == expected_quarter).all()

    # Every full fiscal week is seven consecutive days in one fiscal year,
    # and weeks run 1..N without gaps inside each fiscal year.
    weeks = calendar_df.groupby(["fiscal_year", "fiscal_week"])["date_key"].agg(["count"])
    interior = weeks.iloc[1:-1]  # the first and last week can be cut by the range
    assert (interior["count"] == 7).all()
    for fy, grp in calendar_df.groupby("fiscal_year"):
        wk = sorted(grp["fiscal_week"].unique())
        assert wk == list(range(wk[0], wk[-1] + 1)), fy

    # A fiscal year's period 1 starts the same day as its week 1.
    starts = calendar_df[calendar_df["fiscal_week"] == 1].groupby("fiscal_year")["date_key"].min()
    p1 = calendar_df[calendar_df["fiscal_period"] == 1].groupby("fiscal_year")["date_key"].min()
    assert (starts == p1.loc[starts.index]).all()


def test_fiscal_period_follows_445_pattern(calendar_df):
    """fiscal_period maps from fiscal_week via the 4-4-5 pattern.

    Periods 3, 6, 9, 12 span five weeks; the rest span four. Cumulative
    week boundaries are 4, 8, 13, 17, 21, 26, 30, 34, 39, 43, 47, 52, and
    week 53, when a year has one, joins period 12. The pairs below
    straddle every boundary so an off-by-one in the mapping is caught.
    """
    assert calendar_df["fiscal_period"].between(1, 12).all()

    expected_period_for_week = {
        1: 1, 4: 1, 5: 2, 8: 2, 9: 3, 13: 3,
        14: 4, 17: 4, 18: 5, 21: 5, 22: 6, 26: 6,
        27: 7, 30: 7, 31: 8, 34: 8, 35: 9, 39: 9,
        40: 10, 43: 10, 44: 11, 47: 11, 48: 12, 52: 12,
    }
    period_by_week = calendar_df.groupby("fiscal_week")["fiscal_period"].unique()
    for week, expected_period in expected_period_for_week.items():
        actual = list(period_by_week.loc[week])
        assert actual == [expected_period], (
            f"fiscal_week {week} should map to period {expected_period}, got {actual}"
        )


def test_month_matches_date(calendar_df):
    """month equals the calendar month of date_key for every row."""
    assert calendar_df["month"].between(1, 12).all()
    expected = calendar_df["date_key"].apply(lambda d: d.month)
    assert (calendar_df["month"] == expected).all()


def test_quarter_derived_from_month(calendar_df):
    """quarter is the calendar quarter: months 1-3 -> Q1, 4-6 -> Q2, etc."""
    assert calendar_df["quarter"].between(1, 4).all()

    cal = calendar_df.set_index("date_key")
    assert cal.loc[date(2024, 1, 1), "quarter"] == 1
    assert cal.loc[date(2024, 3, 31), "quarter"] == 1   # Q1 upper edge
    assert cal.loc[date(2024, 4, 1), "quarter"] == 2    # Q2 lower edge
    assert cal.loc[date(2024, 6, 30), "quarter"] == 2
    assert cal.loc[date(2024, 9, 15), "quarter"] == 3
    assert cal.loc[date(2024, 12, 25), "quarter"] == 4

    expected = (calendar_df["month"] - 1) // 3 + 1
    assert (calendar_df["quarter"] == expected).all()


def test_no_duplicate_dates(calendar_df):
    assert calendar_df["date_key"].nunique() == len(calendar_df), \
        "Duplicate date_key values found in dim_calendar"


def test_dow_name_matches_num(calendar_df):
    """day_of_week string should match day_of_week_num."""
    day_names = {1: "Monday", 2: "Tuesday", 3: "Wednesday", 4: "Thursday",
                 5: "Friday", 6: "Saturday", 7: "Sunday"}
    for num, name in day_names.items():
        subset = calendar_df[calendar_df["day_of_week_num"] == num]
        wrong = subset[subset["day_of_week"] != name]
        assert wrong.empty, f"dow_num={num} has wrong day_of_week name(s)"


def test_each_year_marks_twelve_holidays_except_2027_where_two_share_a_date(calendar_df):
    """Super Bowl Sunday 2027 is February 14, so Valentine's Day takes the date."""
    per_year = (
        calendar_df[calendar_df["is_holiday"]].groupby("year")["holiday_name"].nunique().to_dict()
    )
    assert per_year == {y: 12 for y in range(2023, 2031)} | {2027: 11}

    feb_14 = calendar_df[calendar_df["date_key"] == date(2027, 2, 14)].iloc[0]
    assert feb_14["day_of_week"] == "Sunday"
    assert feb_14["holiday_name"] == "Valentine's Day"
    assert "Super Bowl Sunday" not in set(
        calendar_df[calendar_df["year"] == 2027]["holiday_name"]
    )
