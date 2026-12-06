"""
date_resolver.py - Resolves the set of dates to generate for a single run.

A run produces data for the anchor date, the six preceding calendar days,
and the calendar-matched date one year prior: eight dates total
(deduplicated, sorted ascending). check_supported_range guards every
command that generates data.
"""

from __future__ import annotations

from datetime import date, timedelta

from knot_shore.config import CALENDAR_END, CALENDAR_START


class DateOutOfRangeError(ValueError):
    """A requested date falls outside CALENDAR_START..CALENDAR_END."""


def check_supported_range(
    dates: list[date],
    first: date = CALENDAR_START,
    last: date = CALENDAR_END,
    label: str = "the supported range",
) -> None:
    """Raise DateOutOfRangeError if any date is outside first..last.

    Defaults to the engine's supported range; commands pass the chain's
    calendar window, which sits inside it. Outside the window there is no
    calendar row and no promotion schedule, so generating would silently
    produce promotion-free data.
    """
    outside = sorted(d for d in dates if not first <= d <= last)
    if outside:
        listed = ", ".join(d.isoformat() for d in outside[:3])
        more = f" and {len(outside) - 3} more" if len(outside) > 3 else ""
        raise DateOutOfRangeError(
            f"dates outside {label} {first.isoformat()} "
            f"to {last.isoformat()}: {listed}{more}"
        )


def check_initialised_range(dates: list[date], first: date, last: date) -> None:
    """Raise DateOutOfRangeError if any date is outside this folder's dim_calendar.

    init keeps files that already exist, so a folder initialised by an
    older version can have a shorter calendar and promotion schedule than
    the current supported range.
    """
    outside = sorted(d for d in dates if not first <= d <= last)
    if outside:
        listed = ", ".join(d.isoformat() for d in outside[:3])
        more = f" and {len(outside) - 3} more" if len(outside) > 3 else ""
        raise DateOutOfRangeError(
            f"dates outside this output folder's dim_calendar "
            f"({first.isoformat()} to {last.isoformat()}): {listed}{more}. "
            f"The folder was initialised by an older version; "
            f"re-run init in a fresh output directory."
        )


def resolve_required_dates(anchor: date) -> list[date]:
    """Return the eight dates a run must generate for the given anchor.

    The set is: the seven-day trailing window ending on anchor
    (anchor, anchor-1, ..., anchor-6) plus the same calendar date one year
    back.  When anchor is Feb 29 and the year before has no Feb 29, the
    one-year-back date falls back to Feb 28.

    Returns dates sorted chronologically ascending, deduplicated.
    """
    trailing = [anchor - timedelta(days=i) for i in range(7)]

    prior_year = anchor.year - 1
    try:
        prior = anchor.replace(year=prior_year)
    except ValueError:
        prior = date(prior_year, 2, 28)

    return sorted(set(trailing) | {prior})
