"""
test_anomaly_log_truth.py - Every anomaly_log row says what inject() did.

The ETL's detection recall is scored against anomaly_log.csv, so a log that
names the wrong row, or an injector that also changes a row it did not log,
corrupts the answer key without failing any other test. This runs inject()
over many seeds and checks, for each logged anomaly, that the named row
changed in the way its type promises and that no other row changed.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date
from typing import Any

import pandas as pd
import pytest

from knot_shore.anomalies import (
    TYPE_DUPLICATE,
    TYPE_INTEGRITY,
    TYPE_MARGIN,
    TYPE_MISSING,
    inject,
)
from knot_shore.config import DEPARTMENTS, GLOBAL_SEED
from knot_shore.promotions import generate_promotions
from knot_shore.sales_generator import generate_day
from tests.reference_chain import STORES

DAY = date(2025, 4, 10)
SEEDS = range(250)
KEY = ("store_id", "department_id")


@pytest.fixture(scope="module")
def day() -> tuple[pd.DataFrame, pd.DataFrame]:
    return generate_day(
        target_date=DAY,
        stores=STORES,
        departments=DEPARTMENTS,
        promos_df=generate_promotions(seed=GLOBAL_SEED),
        global_seed=GLOBAL_SEED,
    )


def _rows_by_key(df: pd.DataFrame) -> dict[tuple[int, int], list[dict[str, Any]]]:
    rows: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
    for rec in df.astype(object).where(df.notna(), None).to_dict("records"):
        rows[(int(rec["store_id"]), int(rec["department_id"]))].append(rec)
    return rows


def _changed_columns(before: dict[str, Any], after: dict[str, Any]) -> set[str]:
    return {c for c in before if before[c] != after[c]}


def _summary_rows(summary: pd.DataFrame) -> dict[int, dict[str, Any]]:
    return {
        int(r["store_id"]): r
        for r in summary.astype(object).where(summary.notna(), None).to_dict("records")
    }


def test_each_log_row_names_the_row_that_changed_and_no_other_row_changed(day):
    base_dept, base_summary = day
    before = _rows_by_key(base_dept)
    before_summary = _summary_rows(base_summary)
    seen: set[str] = set()

    for seed in SEEDS:
        dept_out, summary_out, log = inject(
            base_dept.copy(), base_summary.copy(), DAY, global_seed=seed
        )
        after = _rows_by_key(dept_out)
        after_summary = _summary_rows(summary_out)
        where = f"seed {seed}"

        assert log["store_id"].is_unique, f"{where}: more than one anomaly for a store"
        logged = {
            (int(r.store_id), int(r.department_id)): r.anomaly_type for r in log.itertuples()
        }
        assert set(log["date_key"]) <= {DAY}, where

        # Rows whose content or count differs from the input.
        touched = {key for key in set(before) | set(after) if before.get(key) != after.get(key)}
        assert touched == set(logged), (
            f"{where}: rows that changed {sorted(touched)} but the log names {sorted(logged)}"
        )

        # Store totals that changed.
        changed_stores = {s for s in before_summary if before_summary[s] != after_summary.get(s)}
        expected_stores = {k[0] for k, t in logged.items() if t == TYPE_MISSING}
        assert changed_stores == expected_stores, (
            f"{where}: store totals changed for {sorted(changed_stores)}, "
            f"expected only {sorted(expected_stores)}"
        )

        for key, anomaly_type in logged.items():
            seen.add(anomaly_type)
            old, new = before[key], after.get(key, [])
            label = f"{where} {anomaly_type} {key}"

            if anomaly_type == TYPE_INTEGRITY:
                assert len(new) == 1, label
                assert _changed_columns(old[0], new[0]) == {"net_sales"}, label
                gap = new[0]["gross_sales"] - new[0]["discount_amount"] - new[0]["net_sales"]
                assert abs(gap) >= 0.01, f"{label}: net_sales still equals gross less discount"

            elif anomaly_type == TYPE_MISSING:
                assert new == [], f"{label}: the row is still present"
                store = key[0]
                remaining = [r for k, rs in after.items() if k[0] == store for r in rs]
                total = after_summary[store]
                assert total["gross_sales_total"] == round(
                    sum(r["gross_sales"] for r in remaining), 2
                ), label
                assert total["net_sales_total"] == round(
                    sum(r["net_sales"] for r in remaining), 2
                ), label
                assert total["transactions_total"] == sum(
                    r["transactions"] for r in remaining
                ), label

            elif anomaly_type == TYPE_MARGIN:
                assert len(new) == 1, label
                assert _changed_columns(old[0], new[0]) <= {
                    "cogs", "gross_margin", "gross_margin_pct"
                }, label
                assert new[0]["cogs"] != old[0]["cogs"], label
                pct = new[0]["gross_margin_pct"]
                assert pct < 0 or pct > 0.85, f"{label}: margin {pct} is not an outlier"

            elif anomaly_type == TYPE_DUPLICATE:
                assert new == old * 2, f"{label}: expected the original row twice"

    assert seen == {TYPE_INTEGRITY, TYPE_MISSING, TYPE_MARGIN, TYPE_DUPLICATE}, (
        f"the seeds exercised only {sorted(seen)}"
    )
