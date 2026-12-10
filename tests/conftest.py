"""
conftest.py - Shared fixtures for the test suite.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd
import pytest

from knot_shore.config import DEPARTMENTS, GLOBAL_SEED
from knot_shore.promotions import generate_promotions
from knot_shore.sales_generator import generate_day
from tests.reference_chain import STORES

# Stable non-holiday dates in mid-range of the calendar.
TEST_DATE = date(2025, 6, 15)  # Sunday - exercises weekend logic
TEST_DATE_WEEKDAY = date(2025, 6, 10)  # Tuesday


@pytest.fixture(scope="session")
def promos_df() -> pd.DataFrame:
    """Full 4-year promotion schedule (generated once for the whole test session)."""
    return generate_promotions(seed=GLOBAL_SEED)


@pytest.fixture(scope="session")
def dept_df_and_summary(promos_df) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Department sales and store summary DataFrames for TEST_DATE."""
    return generate_day(
        target_date=TEST_DATE,
        stores=STORES,
        departments=DEPARTMENTS,
        promos_df=promos_df,
        global_seed=GLOBAL_SEED,
    )


@pytest.fixture(scope="session")
def dept_df(dept_df_and_summary) -> pd.DataFrame:
    return dept_df_and_summary[0]


@pytest.fixture(scope="session")
def summary_df(dept_df_and_summary) -> pd.DataFrame:
    return dept_df_and_summary[1]


class RecordingLogger:
    """Stand-in for a structlog logger that keeps every event it receives.

    structlog caches bound loggers once logging is configured, so pytest's
    caplog and structlog's capture helpers are unreliable across a full
    run. Swapping the module logger for this recorder makes assertions on
    log output deterministic.
    """

    def __init__(self) -> None:
        self.events: list[tuple[str, str, dict[str, Any]]] = []

    def _record(self, level: str, event: str, **fields: Any) -> None:
        self.events.append((level, event, fields))

    def debug(self, event: str, **fields: Any) -> None:
        self._record("debug", event, **fields)

    def info(self, event: str, **fields: Any) -> None:
        self._record("info", event, **fields)

    def warning(self, event: str, **fields: Any) -> None:
        self._record("warning", event, **fields)

    def rendered(self) -> str:
        return " ".join(f"{lvl} {ev} {fields}" for lvl, ev, fields in self.events)

    def find(self, event: str) -> dict[str, Any]:
        matches = [fields for _, ev, fields in self.events if ev == event]
        assert matches, f"no {event!r} event logged; got: {self.rendered()}"
        return matches[0]

    def levels_of(self, event: str) -> list[str]:
        return [lvl for lvl, ev, _ in self.events if ev == event]


@pytest.fixture
def realism_log(monkeypatch) -> RecordingLogger:
    """Replace the realism module's logger with a recorder for one test."""
    import knot_shore.realism as realism

    rec = RecordingLogger()
    monkeypatch.setattr(realism, "logger", rec)
    return rec
