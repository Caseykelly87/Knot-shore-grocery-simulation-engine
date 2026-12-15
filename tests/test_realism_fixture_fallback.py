"""
test_realism_fixture_fallback.py

The realism layer reads the bundled parquet fixture, or skips Stage 2 when
the fixture is missing or incomplete. This file covers that resolution, the
resolved-source logging and the warning for an ignored KNOT_SHORE_DB_URL.
Tests assert against the committed fixture at
src/knot_shore/seed_data/economic/economic_observations.parquet.
"""

from __future__ import annotations

from datetime import date

import pandas as pd

import knot_shore.realism as realism
from knot_shore.config import DEPARTMENTS, GLOBAL_SEED
from knot_shore.promotions import generate_promotions
from knot_shore.sales_generator import generate_day
from tests.reference_chain import STORES

TEST_DATE = date(2024, 5, 15)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _base_frames():
    promos = generate_promotions(seed=GLOBAL_SEED)
    return generate_day(
        target_date=TEST_DATE,
        stores=STORES,
        departments=DEPARTMENTS,
        promos_df=promos,
        global_seed=GLOBAL_SEED,
    )


# ---------------------------------------------------------------------------
# Source resolution
# ---------------------------------------------------------------------------

def test_resolves_to_the_fixture_when_it_is_present(monkeypatch):
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism.clear_cache()

    assert realism._resolve_source() == "bundled_fixture"
    assert realism.is_available() is True


def test_resolves_to_none_when_fixture_missing(monkeypatch, tmp_path):
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    monkeypatch.setattr(realism, "BUNDLED_FIXTURE_PATH", tmp_path / "missing.parquet")
    realism.clear_cache()

    assert realism._resolve_source() == "none"
    assert realism.is_available() is False


# ---------------------------------------------------------------------------
# Honest logging - emits realism_source events at appropriate levels
# ---------------------------------------------------------------------------

def test_logging_emits_fixture_source_at_info(monkeypatch, realism_log):
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism.clear_cache()

    source = realism._resolve_source()

    assert source == "bundled_fixture"
    assert realism_log.levels_of("realism_source") == ["info"]
    assert realism_log.find("realism_source")["source"] == "bundled_fixture"
    assert realism_log.levels_of("realism_db_url_ignored") == []


def test_a_database_url_is_ignored_with_a_warning(monkeypatch, realism_log):
    """Stage 2 never reads a database, and a caller who set a URL is told so."""
    monkeypatch.setenv("KNOT_SHORE_DB_URL", "postgresql://nope:S3cret@127.0.0.1:1/none")
    realism.clear_cache()

    assert realism._resolve_source() == "bundled_fixture"

    assert realism_log.levels_of("realism_db_url_ignored") == ["warning"]
    assert "S3cret" not in realism_log.rendered()


def test_logging_emits_none_at_warning_when_neither_available(
    monkeypatch, tmp_path, realism_log
):
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    monkeypatch.setattr(realism, "BUNDLED_FIXTURE_PATH", tmp_path / "missing.parquet")
    realism.clear_cache()

    source = realism._resolve_source()

    assert source == "none"
    assert realism._SOURCE == "none"
    assert realism_log.levels_of("realism_source") == ["warning"]
    assert realism_log.find("realism_source")["source"] == "none"


# ---------------------------------------------------------------------------
# Fixture-reading shape
# ---------------------------------------------------------------------------

def test_fixture_series_frame_has_date_and_value_columns(monkeypatch):
    """_load_series must return columns [date, value]."""
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism.clear_cache()
    realism._resolve_source()

    df = realism._load_series("SENTIMENT")

    assert list(df.columns) == ["date", "value"]
    assert len(df) > 0
    # dtype contract: date column is datetime.date objects (not datetime64)
    assert isinstance(df["date"].iloc[0], date)
    # value column is numeric and has no gaps
    assert pd.api.types.is_float_dtype(df["value"])
    assert df["value"].notna().all()


def test_fixture_supplies_all_eleven_realism_series(monkeypatch):
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism.clear_cache()

    assert realism._resolve_source() == "bundled_fixture"

    missing = sorted(realism.REALISM_SERIES - realism._fixture_series_set())
    assert missing == [], f"fixture missing series: {missing}"


# ---------------------------------------------------------------------------
# Adjust() actually engages via the fixture (returns changed DataFrames)
# ---------------------------------------------------------------------------

def test_adjust_engages_via_the_fixture(monkeypatch):
    """With the fixture present, adjust() must change the input DataFrames."""
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism.clear_cache()

    dept_df, summary_df = _base_frames()

    dept_active, summary_active = realism.adjust(
        dept_df.copy(), summary_df.copy(), TEST_DATE
    )
    dept_disabled, summary_disabled = realism.adjust(
        dept_df.copy(),
        summary_df.copy(),
        TEST_DATE,
        force_disable=True,
    )

    assert not dept_active["gross_sales"].equals(dept_disabled["gross_sales"]), \
        "gross_sales identical with Stage 2 active vs disabled - Stage 2 did not engage"
    assert not summary_active["labor_cost"].equals(summary_disabled["labor_cost"]), \
        "labor_cost identical with Stage 2 active vs disabled - Stage 2 did not engage"


def test_adjust_returns_unchanged_when_resolved_source_is_none(monkeypatch, tmp_path):
    """No fixture, so adjust() returns DataFrames unchanged."""
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    monkeypatch.setattr(realism, "BUNDLED_FIXTURE_PATH", tmp_path / "missing.parquet")
    realism.clear_cache()

    dept_df, summary_df = _base_frames()
    dept_out, summary_out = realism.adjust(dept_df, summary_df, TEST_DATE)

    pd.testing.assert_frame_equal(dept_df, dept_out)
    pd.testing.assert_frame_equal(summary_df, summary_out)


# ---------------------------------------------------------------------------
# Refresh script - series catalog matches realism layer
# ---------------------------------------------------------------------------

def test_refresh_script_series_catalog_matches_realism_layer():
    """Drift guard: the refresh script's EXPECTED_SERIES must equal REALISM_SERIES."""
    import importlib.util
    from pathlib import Path

    script_path = Path(__file__).resolve().parents[1] / "scripts" / "refresh_economic_fixtures.py"
    spec = importlib.util.spec_from_file_location("refresh_economic_fixtures", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.EXPECTED_SERIES == set(realism.REALISM_SERIES), (
        f"Refresh script catalog drifted from realism layer. "
        f"Missing from script: {set(realism.REALISM_SERIES) - module.EXPECTED_SERIES}; "
        f"Extra in script: {module.EXPECTED_SERIES - set(realism.REALISM_SERIES)}"
    )

    # The guard function should also pass without raising.
    module._assert_series_match_realism_layer()
