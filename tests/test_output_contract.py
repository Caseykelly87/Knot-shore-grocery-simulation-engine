"""
test_output_contract.py

Pins the file names and column lists other repos read. The ETL's source
adapter (economic-data-etl src/schemas.py) requires the subsets below and
writes dim_stores in the full order below; a rename or reorder here is a
breaking change for that repo and must fail this test first.
"""

from __future__ import annotations

import csv
from datetime import date

import pytest

from knot_shore.cli import cmd_init, cmd_run
from knot_shore.output import daily_dir_for

ANCHOR = date(2025, 3, 5)

STORE_SUMMARY_COLUMNS = [
    "date_key", "store_id", "gross_sales_total", "net_sales_total",
    "transactions_total", "labor_cost", "labor_cost_pct",
]
DEPARTMENT_SALES_COLUMNS = [
    "date_key", "store_id", "department_id", "gross_sales", "discount_amount",
    "net_sales", "cogs", "gross_margin", "gross_margin_pct", "transactions",
    "units_sold", "avg_ticket", "discount_rate", "promo_flag",
]
ANOMALY_LOG_COLUMNS = [
    "date_key", "store_id", "department_id", "anomaly_type", "description",
]
DIM_STORES_COLUMNS = [
    "store_id", "store_name", "street", "subdivision", "city", "zip", "county_fips",
    "trade_area_profile", "sqft", "open_date", "base_daily_revenue", "close_date", "region",
]
DIM_DEPARTMENTS_COLUMNS = [
    "department_id", "department_name", "is_perishable", "seasonal_profile",
    "base_margin_pct",
]
DIM_CALENDAR_COLUMNS = [
    "date_key", "day_of_week", "day_of_week_num", "is_weekend", "is_holiday",
    "holiday_name", "is_snap_window", "fiscal_week", "fiscal_period", "month",
    "quarter", "year", "fiscal_quarter", "fiscal_year",
]
PROMOTIONS_COLUMNS = [
    "promo_id", "department_id", "promo_name", "promo_type", "discount_pct",
    "start_date", "end_date", "lift_factor",
]

# What economic-data-etl validates on ingest (src/schemas.py).
ETL_STORE_SUMMARY_REQUIRED = {
    "date_key", "store_id", "net_sales_total", "transactions_total", "labor_cost_pct",
}
ETL_DEPARTMENT_SALES_REQUIRED = {
    "date_key", "store_id", "department_id", "net_sales", "transactions",
    "units_sold", "gross_margin_pct",
}
ANOMALY_TYPES = {"integrity_breach", "missing_department", "margin_outlier", "duplicate_row"}


@pytest.fixture(scope="module")
def out(tmp_path_factory):
    root = tmp_path_factory.mktemp("contract")
    cmd_init(seed=42, output_dir=root)
    cmd_run(seed=42, output_dir=root, anchor=ANCHOR, no_realism=True)
    return root


def _header(path):
    with open(path, encoding="utf-8", newline="") as fh:
        return next(csv.reader(fh))


def test_daily_folder_holds_exactly_three_files(out):
    names = sorted(p.name for p in daily_dir_for(out, ANCHOR).iterdir())
    assert names == ["anomaly_log.csv", "department_sales.csv", "store_summary.csv"]


@pytest.mark.parametrize(
    "name, columns",
    [
        ("store_summary.csv", STORE_SUMMARY_COLUMNS),
        ("department_sales.csv", DEPARTMENT_SALES_COLUMNS),
        ("anomaly_log.csv", ANOMALY_LOG_COLUMNS),
    ],
)
def test_daily_file_columns(out, name, columns):
    assert _header(daily_dir_for(out, ANCHOR) / name) == columns


@pytest.mark.parametrize(
    "relpath, columns",
    [
        ("dimensions/dim_stores.csv", DIM_STORES_COLUMNS),
        ("dimensions/dim_departments.csv", DIM_DEPARTMENTS_COLUMNS),
        ("dimensions/dim_calendar.csv", DIM_CALENDAR_COLUMNS),
        ("promotions/promotions.csv", PROMOTIONS_COLUMNS),
    ],
)
def test_init_file_columns(out, relpath, columns):
    assert _header(out / relpath) == columns


def test_written_files_carry_what_the_etl_requires(out):
    """Every daily file on disk has the columns the ETL validates on ingest."""
    for folder in sorted((out / "daily").glob("*/*/*")):
        assert ETL_STORE_SUMMARY_REQUIRED <= set(_header(folder / "store_summary.csv"))
        assert ETL_DEPARTMENT_SALES_REQUIRED <= set(_header(folder / "department_sales.csv"))


def test_every_logged_anomaly_type_is_known(out):
    types = set()
    for p in out.rglob("anomaly_log.csv"):
        with open(p, encoding="utf-8", newline="") as fh:
            types |= {row["anomaly_type"] for row in csv.DictReader(fh)}
    assert types, "the fixture folder holds no anomaly, so this checked nothing"
    assert types <= ANOMALY_TYPES


def test_manifest_keys(out):
    import json

    manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    assert set(manifest) == {
        "last_run", "last_invocation_dates", "last_command", "realism_engine",
        "realism_source", "realism_fixture_sha256", "chain_id", "chain_definition_sha256",
        "generator_version",
        "global_seed", "dates_generated", "total_dates_generated",
        "cumulative_row_counts", "anomaly_summary",
    }
