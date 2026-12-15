"""
realism.py - Stage 2: Realism Engine.

Reads real economic series and applies multipliers to the base-generated
DataFrames. The data source is the bundled parquet fixture at
knot_shore/seed_data/economic/, shipped inside the package (the same table
shape the economic-data-etl macro pipeline writes). It is resolved once per run:

  1. Bundled fixture - used for the whole run when it is present and
     holds every series in REALISM_SERIES.
  2. Skip - if the fixture is missing or incomplete, Stage 2 is skipped
     and base data is returned unchanged. This is a broken-install state,
     not a normal operating mode, and is logged at warning level.

Stage 2 never reads a database. If KNOT_SHORE_DB_URL is set, a warning says
it is ignored, so a caller who expects database series is told they are not
used.

Series used:
  ERS_FOOD_HOME - food-at-home CPI   -> dollar sales (price up, volume slightly down)
  SENTIMENT     - consumer sentiment -> dollar sales
  UNRATE        - unemployment rate  -> dollar sales
  ERS_*         - category-level CPI -> margin pressure per department
  AVG_WAGES     - average wages      -> labor cost multiplier

Each effect is 1 + coefficient x (value / baseline - 1). The baseline is
the first observation on or after config.REALISM_BASELINE_DATE. A date
whose month has no observation (a gap, or past the end of the series)
reuses the latest earlier value and is logged as
realism_series_forward_filled. Coefficients and
their rationale are in config.py.
"""

from __future__ import annotations

import hashlib
import os
from datetime import date
from importlib import resources
from importlib.resources.abc import Traversable

import numpy as np
import pandas as pd
import structlog

from knot_shore.config import (
    DEPARTMENTS,
    ERS_DEPT_MAP,
    REALISM_BASELINE_DATE,
    REALISM_CPI_PRICE_PASSTHROUGH,
    REALISM_CPI_VOLUME_ELASTICITY,
    REALISM_LABOR_CLAMP,
    REALISM_MARGIN_COEFF,
    REALISM_MARGIN_MAX,
    REALISM_MARGIN_MIN,
    REALISM_SALES_CLAMP,
    REALISM_SENTIMENT_COEFF,
    REALISM_UNEMP_COEFF,
    REALISM_WAGES_COEFF,
    SERIES_AVG_WAGES,
    SERIES_ERS_ALL_FOOD,
    SERIES_ERS_BEVERAGES,
    SERIES_ERS_CEREALS,
    SERIES_ERS_DAIRY,
    SERIES_ERS_FOOD_AWAY,
    SERIES_ERS_FOOD_HOME,
    SERIES_ERS_FRUITS_VEG,
    SERIES_ERS_MEATS,
    SERIES_SENTIMENT,
    SERIES_UNRATE,
)

logger = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Series the realism layer requires. The bundled fixture must supply every
# name in this set, otherwise the source is considered incomplete.
# ---------------------------------------------------------------------------

REALISM_SERIES: frozenset[str] = frozenset(
    {
        SERIES_SENTIMENT,
        SERIES_UNRATE,
        SERIES_AVG_WAGES,
        SERIES_ERS_ALL_FOOD,
        SERIES_ERS_FOOD_HOME,
        SERIES_ERS_FOOD_AWAY,
        SERIES_ERS_CEREALS,
        SERIES_ERS_MEATS,
        SERIES_ERS_DAIRY,
        SERIES_ERS_FRUITS_VEG,
        SERIES_ERS_BEVERAGES,
    }
)

# ---------------------------------------------------------------------------
# Bundled fixture location (offline-mode data source).
# ---------------------------------------------------------------------------

# Package data, found through importlib.resources, so an editable install
# and a wheel installed into site-packages both find it.
BUNDLED_FIXTURE_PATH: Traversable = resources.files("knot_shore").joinpath(
    "seed_data", "economic", "economic_observations.parquet"
)

# ---------------------------------------------------------------------------
# Module-level state (cleared by clear_cache())
# ---------------------------------------------------------------------------

# Source resolution state for the current run.
# "bundled_fixture" / "none" / None (not yet resolved)
_SOURCE: str | None = None
_FIXTURE_FRAME: pd.DataFrame | None = None  # full parquet, loaded once

# Per-series caches (populated lazily once a source is resolved)
_series_cache: dict[str, pd.DataFrame] = {}
_baseline_cache: dict[str, float] = {}
_forward_fill_warned: set[tuple[str, date]] = set()


# ---------------------------------------------------------------------------
# Bundled fixture loading
# ---------------------------------------------------------------------------

def _load_fixture_frame() -> pd.DataFrame | None:
    """Read the bundled parquet once and cache. Return None if missing or unreadable.

    Returns the full multi-series DataFrame with columns
    [series_id, series_name, date, value, source]. Per-series filtering
    happens in _load_series_from_fixture.
    """
    global _FIXTURE_FRAME

    if _FIXTURE_FRAME is not None:
        return _FIXTURE_FRAME

    if not BUNDLED_FIXTURE_PATH.is_file():
        return None

    try:
        with BUNDLED_FIXTURE_PATH.open("rb") as fixture:
            df = pd.read_parquet(fixture)
    # Broad catch is intentional: pyarrow / parquet errors and OS-level IO
    # errors both surface here, and either one means the fixture path is
    # unusable - treat as "no fixture" so resolve_source moves to the next
    # tier instead of crashing.
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "realism_fixture_read_failed",
            path=str(BUNDLED_FIXTURE_PATH),
            error=str(exc),
        )
        return None

    _FIXTURE_FRAME = df
    return _FIXTURE_FRAME


def _fixture_series_set() -> set[str]:
    """Return the set of series_names present in the bundled fixture."""
    df = _load_fixture_frame()
    if df is None or df.empty or "series_name" not in df.columns:
        return set()
    return set(df["series_name"].unique())


def _load_series_from_fixture(series_key: str) -> pd.DataFrame:
    """Slice the bundled fixture for a series as a [date, value] frame."""
    df = _load_fixture_frame()
    if df is None or df.empty:
        return pd.DataFrame(columns=["date", "value"])

    sub = df[df["series_name"] == series_key][["date", "value"]].copy()
    if sub.empty:
        return pd.DataFrame(columns=["date", "value"])

    sub["date"] = pd.to_datetime(sub["date"]).dt.date
    sub["value"] = sub["value"].astype(float)
    sub = sub.sort_values("date").reset_index(drop=True)
    return sub


# ---------------------------------------------------------------------------
# Source resolution (the three-tier precedence)
# ---------------------------------------------------------------------------

def _resolve_source() -> str:
    """Resolve the data source once per run and log the resolution.

    Returns one of:
      - "bundled_fixture"  - the fixture is present and supplies every series
      - "none"             - it is missing or incomplete; Stage 2 will be skipped
    """
    global _SOURCE

    if _SOURCE is not None:
        return _SOURCE

    if os.environ.get("KNOT_SHORE_DB_URL", "").strip():
        logger.warning(
            "realism_db_url_ignored",
            stage=2,
            reason="Stage 2 reads only the bundled fixture",
        )

    if _load_fixture_frame() is None:
        _SOURCE = "none"
        logger.warning(
            "realism_source",
            stage=2,
            source="none",
            reason="fixture_missing",
        )
        return _SOURCE

    fixture_missing = sorted(REALISM_SERIES - _fixture_series_set())
    if fixture_missing:
        _SOURCE = "none"
        logger.warning(
            "realism_source",
            stage=2,
            source="none",
            reason="fixture_missing_series",
            missing_series=fixture_missing,
        )
        return _SOURCE

    _SOURCE = "bundled_fixture"
    logger.info("realism_source", stage=2, source="bundled_fixture")
    return _SOURCE


# ---------------------------------------------------------------------------
# Unified series accessors used by the multiplier functions
# ---------------------------------------------------------------------------

def _load_series(series_key: str) -> pd.DataFrame:
    """Load a series from the resolved source as [date, value]."""
    if series_key in _series_cache:
        return _series_cache[series_key]

    source = _SOURCE if _SOURCE is not None else _resolve_source()

    if source == "bundled_fixture":
        df = _load_series_from_fixture(series_key)
    else:
        df = pd.DataFrame(columns=["date", "value"])

    _series_cache[series_key] = df
    return df


def _get_baseline(series_key: str) -> float | None:
    """Return the series value for the baseline month.

    The baseline is the first observation dated on or after
    REALISM_BASELINE_DATE, so a refreshed fixture with a longer history
    still measures every ratio against the same month.
    """
    if series_key in _baseline_cache:
        return _baseline_cache[series_key]

    df = _load_series(series_key)
    if df.empty:
        return None
    eligible = df[df["date"] >= REALISM_BASELINE_DATE]
    if eligible.empty:
        return None
    val = float(eligible.iloc[0]["value"])
    _baseline_cache[series_key] = val
    return val


def _lookup(series_key: str, target_date: date) -> float | None:
    """Forward-fill monthly series to target_date (most recent value on or before).

    A date whose month has no observation of its own (a gap in the source
    or a date past its end) reuses the latest earlier value. Each such
    fill is logged once per run, per series and source observation, as
    realism_series_forward_filled.
    """
    df = _load_series(series_key)
    if df.empty:
        return None
    past = df[df["date"] <= target_date]
    if past.empty:
        return None
    last_obs = past.iloc[-1]["date"]
    if (target_date.year, target_date.month) > (last_obs.year, last_obs.month) and (
        (series_key, last_obs) not in _forward_fill_warned
    ):
        _forward_fill_warned.add((series_key, last_obs))
        logger.warning(
            "realism_series_forward_filled",
            stage=2,
            series=series_key,
            last_observation=last_obs.isoformat(),
            target_date=target_date.isoformat(),
        )
    return float(past.iloc[-1]["value"])


# ---------------------------------------------------------------------------
# Multiplier functions
# ---------------------------------------------------------------------------

def _cpi_price_factor(target_date: date) -> float:
    """Return the shelf-price factor from food-at-home CPI (1.0 when unavailable)."""
    cpi_food = _lookup(SERIES_ERS_FOOD_HOME, target_date)
    cpi_baseline = _get_baseline(SERIES_ERS_FOOD_HOME)
    if cpi_food is None or not cpi_baseline:
        return 1.0
    return 1.0 + REALISM_CPI_PRICE_PASSTHROUGH * (cpi_food / cpi_baseline - 1.0)


def _nominal_sales_multiplier(target_date: date) -> float:
    """Combine food CPI, sentiment and unemployment into one dollar-sales multiplier.

    Food-at-home CPI enters twice: as a price effect (shelf prices follow
    CPI, _cpi_price_factor) and as a smaller, opposite volume effect
    (fewer units at higher prices). The net effect of inflation on dollar
    sales is positive. adjust() puts the price part into the average
    ticket, so only the volume part moves transactions and units.
    """
    multiplier = _cpi_price_factor(target_date)

    cpi_food = _lookup(SERIES_ERS_FOOD_HOME, target_date)
    cpi_baseline = _get_baseline(SERIES_ERS_FOOD_HOME)
    if cpi_food is not None and cpi_baseline:
        multiplier *= 1.0 + REALISM_CPI_VOLUME_ELASTICITY * (cpi_food / cpi_baseline - 1.0)

    sentiment = _lookup(SERIES_SENTIMENT, target_date)
    sentiment_baseline = _get_baseline(SERIES_SENTIMENT)
    if sentiment is not None and sentiment_baseline:
        multiplier *= 1.0 + REALISM_SENTIMENT_COEFF * (sentiment / sentiment_baseline - 1.0)

    unemp = _lookup(SERIES_UNRATE, target_date)
    unemp_baseline = _get_baseline(SERIES_UNRATE)
    if unemp is not None and unemp_baseline:
        multiplier *= 1.0 + REALISM_UNEMP_COEFF * (unemp / unemp_baseline - 1.0)

    return float(np.clip(multiplier, *REALISM_SALES_CLAMP))


def _margin_adjustment(target_date: date, department_name: str) -> float:
    """Return additive margin adjustment for a department on a date."""
    series_key = ERS_DEPT_MAP.get(department_name, SERIES_ERS_ALL_FOOD)
    ers_value = _lookup(series_key, target_date)
    ers_baseline = _get_baseline(series_key)

    if ers_value is None or not ers_baseline:
        return 0.0

    return REALISM_MARGIN_COEFF * (ers_value / ers_baseline - 1.0)


def _labor_cost_multiplier(target_date: date) -> float:
    """Return multiplier on labor_pct_adjusted for rising wage costs."""
    wages = _lookup(SERIES_AVG_WAGES, target_date)
    wages_baseline = _get_baseline(SERIES_AVG_WAGES)

    if wages is None or not wages_baseline:
        return 1.0

    mult = 1.0 + REALISM_WAGES_COEFF * (wages / wages_baseline - 1.0)
    return float(np.clip(mult, *REALISM_LABOR_CLAMP))


# ---------------------------------------------------------------------------
# Public interface
# ---------------------------------------------------------------------------

def is_available(force_disable: bool = False) -> bool:
    """Return True if the realism engine has a usable data source.

    A source is usable if the bundled fixture is present and complete.
    """
    if force_disable:
        return False
    return _resolve_source() == "bundled_fixture"


def adjust(
    dept_df: pd.DataFrame,
    summary_df: pd.DataFrame,
    target_date: date,
    force_disable: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Apply realism engine adjustments to dept and summary DataFrames.

    Returns DataFrames unchanged if no data source is available or
    force_disable is True. Draws no random numbers.

    Expects dept_df to contain the helper columns written by Stage 1
    (see sales_generator.apply_derivations).
    """
    if force_disable:
        return dept_df, summary_df

    source = _resolve_source()
    if source == "none":
        return dept_df, summary_df

    from knot_shore.sales_generator import (  # noqa: PLC0415
        apply_derivations,
        summarize_store,
    )

    dept_df = dept_df.copy()

    # Sales multiplier on gross_sales. The CPI price part also raises the
    # ticket base, so inflation shows up as dearer baskets rather than as
    # extra transactions and units.
    sales_mult = _nominal_sales_multiplier(target_date)
    dept_df["gross_sales"] = (dept_df["gross_sales"] * sales_mult).round(2)
    dept_df["avg_ticket_base"] = dept_df["avg_ticket_base"] * _cpi_price_factor(
        target_date
    )

    # Margin pressure per department, applied through margin_rate
    for dept in DEPARTMENTS:
        mask = dept_df["department_id"] == dept["department_id"]
        if not mask.any():
            continue
        adj = _margin_adjustment(target_date, dept["department_name"])
        dept_df.loc[mask, "margin_rate"] = float(
            np.clip(dept["base_margin_pct"] + adj, REALISM_MARGIN_MIN, REALISM_MARGIN_MAX)
        )

    # Re-run the derivation chain. It reuses the Stage 1 ticket and units
    # noise stored on the frame, so Stage 2 is an overlay: with neutral
    # multipliers it reproduces Stage 1 exactly.
    dept_df = apply_derivations(dept_df)

    # Rebuild store totals; labor keeps its Stage 1 value and noise and is
    # scaled by the wage multiplier.
    labor_mult = _labor_cost_multiplier(target_date)
    summary_rows = []
    for _, row in summary_df.iterrows():
        store_id = int(row["store_id"])
        store_rows = dept_df[dept_df["store_id"] == store_id]
        labor = round(float(row["labor_cost"]) * labor_mult, 2)
        summary_rows.append(summarize_store(row["date_key"], store_id, store_rows, labor))

    return dept_df, pd.DataFrame(summary_rows)


def provenance(no_realism: bool) -> dict[str, str | None]:
    """Return what fed Stage 2 for this run, for the manifest.

    realism_source is "bundled_fixture", "none" or "disabled"
    (the --no-realism flag). realism_fixture_sha256 is the SHA-256 of the
    bundled parquet when it was the source, otherwise None.
    """
    if no_realism:
        return {"realism_source": "disabled", "realism_fixture_sha256": None}
    source = _resolve_source()
    digest = None
    if source == "bundled_fixture":
        digest = hashlib.sha256(BUNDLED_FIXTURE_PATH.read_bytes()).hexdigest()
    return {"realism_source": source, "realism_fixture_sha256": digest}


def clear_cache() -> None:
    """Clear series and baseline caches, the fixture cache and the resolved source."""
    global _SOURCE, _FIXTURE_FRAME
    _series_cache.clear()
    _baseline_cache.clear()
    _forward_fill_warned.clear()
    _SOURCE = None
    _FIXTURE_FRAME = None
