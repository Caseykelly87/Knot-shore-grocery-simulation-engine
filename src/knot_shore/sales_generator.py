"""
sales_generator.py - Stage 1: base generation waterfall.

Produces two DataFrames for a given date:
  department_sales_df  - one row per store x department
  store_summary_df     - one row per store

All generation is economically blind. No database access.

Randomness: each store draws from its own stream,
``seeding.stream(global_seed, date, STAGE_SALES, store_id)``, in this
fixed order:

  1. sales noise,  one value per department in department_id order
  2. ticket noise, one value per department in department_id order
  3. units noise,  one value per department in department_id order
  4. labor noise,  one value for the store

The noise values are kept on the frame as helper columns, so Stage 2 can
re-run the derivation chain without drawing new numbers.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import numpy as np
import pandas as pd

from knot_shore import seeding
from knot_shore.config import (
    DEPARTMENTS,
    GLOBAL_SEED,
    ITEMS_PER_TRANSACTION,
    NOISE_CLIP_LOWER,
    NOISE_CLIP_UPPER,
    NOISE_SIGMA_LABOR,
    NOISE_SIGMA_SALES,
    NOISE_SIGMA_TICKET,
    NOISE_SIGMA_UNITS,
)
from knot_shore.factors import (
    dow_factor,
    labor_pct_adjusted,
    promo_volume_factor,
    seasonal_factor,
    snap_factor,
    yoy_growth_factor,
)
from knot_shore.profiles import BUILTIN_PROFILES, ProfileRegistry


def _noise(rng: np.random.Generator, sigma: float, n: int = 1) -> np.ndarray:
    """Draw n values from N(1.0, sigma), clipped to [NOISE_CLIP_LOWER, NOISE_CLIP_UPPER]."""
    vals = rng.normal(loc=1.0, scale=sigma, size=n)
    return np.clip(vals, NOISE_CLIP_LOWER, NOISE_CLIP_UPPER)


def apply_derivations(df: pd.DataFrame) -> pd.DataFrame:
    """Re-derive every field from gross_sales down. Draws no random numbers.

    Steps:
      1. discount_amount  = gross_sales x discount_pct   (0 if no promo)
      2. net_sales        = gross_sales - discount_amount
      3. cogs             = gross_sales x (1 - margin_rate)
                            - vendor_funding x discount_amount
         Cost is on the undiscounted price: a promotion cuts net sales
         but not what the store paid, so it lowers gross_margin_pct,
         less whatever share of the discount the supplier funds.
      4. gross_margin     = net_sales - cogs
      5. gross_margin_pct = gross_margin / net_sales
      6. transactions     = round(net_sales / (avg_ticket_base x ticket_noise))
      7. units_sold       = round(transactions x items_per_transaction x units_noise)
      8. avg_ticket       = net_sales / transactions
      9. discount_rate    = discount_amount / gross_sales  (0 if gross_sales == 0)

    Expects these helper columns, written by Stage 1:
      gross_sales, discount_pct, promo_flag, vendor_funding, margin_rate,
      avg_ticket_base, items_per_transaction, ticket_noise, units_noise
    """
    # Step 1
    df["discount_amount"] = (
        df["gross_sales"] * df["discount_pct"] * df["promo_flag"].astype(float)
    ).round(2)

    # Step 2
    df["net_sales"] = (df["gross_sales"] - df["discount_amount"]).round(2)

    # Step 3
    df["cogs"] = (
        df["gross_sales"] * (1.0 - df["margin_rate"])
        - df["vendor_funding"] * df["discount_amount"]
    ).round(2)

    # Step 4
    df["gross_margin"] = (df["net_sales"] - df["cogs"]).round(2)

    # Step 5, guarding against zero net_sales
    df["gross_margin_pct"] = np.where(
        df["net_sales"] != 0,
        (df["gross_margin"] / df["net_sales"]).round(4),
        0.0,
    )

    # Step 6
    raw_transactions = df["net_sales"].to_numpy() / (
        df["avg_ticket_base"].to_numpy() * df["ticket_noise"].to_numpy()
    )
    df["transactions"] = np.maximum(raw_transactions, 1).round(0).astype(int)

    # Step 7
    raw_units = (
        df["transactions"].to_numpy()
        * df["items_per_transaction"].to_numpy()
        * df["units_noise"].to_numpy()
    )
    df["units_sold"] = np.maximum(raw_units, 1).round(0).astype(int)

    # Step 8
    df["avg_ticket"] = np.where(
        df["transactions"] != 0,
        (df["net_sales"] / df["transactions"]).round(2),
        0.0,
    )

    # Step 9
    df["discount_rate"] = np.where(
        df["gross_sales"] != 0,
        (df["discount_amount"] / df["gross_sales"]).round(4),
        0.0,
    )

    return df


# Column order of store_summary.csv (the keys summarize_store returns).
STORE_SUMMARY_COLUMNS: list[str] = [
    "date_key", "store_id", "gross_sales_total", "net_sales_total",
    "transactions_total", "labor_cost", "labor_cost_pct",
]


def summarize_store(
    target_date: date,
    store_id: int,
    store_rows: pd.DataFrame,
    labor_cost: float,
) -> dict[str, Any]:
    """Build one store_summary row from that store's department rows."""
    net_total = round(float(store_rows["net_sales"].sum()), 2)
    return {
        "date_key": target_date,
        "store_id": store_id,
        "gross_sales_total": round(float(store_rows["gross_sales"].sum()), 2),
        "net_sales_total": net_total,
        "transactions_total": int(store_rows["transactions"].sum()),
        "labor_cost": labor_cost,
        "labor_cost_pct": round(labor_cost / net_total, 4) if net_total != 0 else 0.0,
    }


def generate_day(
    target_date: date,
    stores: list[dict[str, Any]] | None = None,
    departments: list[dict[str, Any]] | None = None,
    promos_df: pd.DataFrame | None = None,
    global_seed: int = GLOBAL_SEED,
    profiles: ProfileRegistry = BUILTIN_PROFILES,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Generate department_sales and store_summary DataFrames for one date.

    Parameters
    ----------
    target_date:
        The date to generate data for.
    stores:
        Store dicts with store_id, trade_area_profile and
        base_daily_revenue, as Chain.engine_stores returns them (defaults
        to every store of the reference-8 chain). Must not be empty.
    departments:
        List of department dicts (defaults to config.DEPARTMENTS).
    promos_df:
        Full promotion schedule DataFrame. Pass an empty DataFrame to
        disable promotions.
    global_seed:
        Master seed (non-negative). See the module docstring for how the
        per-store streams are derived from it.
    profiles:
        Registry that resolves each store's trade_area_profile (defaults
        to the three built-in profiles).
    """
    if stores is None:
        from knot_shore.chain import load_chain  # noqa: PLC0415

        stores = load_chain().engine_stores()
    if not stores:
        raise ValueError("generate_day needs at least one store")
    if departments is None:
        departments = DEPARTMENTS
    if promos_df is None:
        promos_df = pd.DataFrame()

    departments = sorted(departments, key=lambda d: d["department_id"])
    n_depts = len(departments)

    dow_num = target_date.isoweekday()          # 1=Monday, 7=Sunday
    month = target_date.month
    is_snap = target_date.day <= 10
    yoy_factor = yoy_growth_factor(target_date)

    # Promotions are chain-wide, so the lookup is the same for every store.
    promo_by_dept = {
        d["department_name"]: promo_volume_factor(d["department_name"], target_date, promos_df)
        for d in departments
    }

    store_frames: list[pd.DataFrame] = []
    summary_rows: list[dict[str, Any]] = []

    for store in stores:
        profile = profiles.get(store["trade_area_profile"])
        base_rev = store["base_daily_revenue"]
        store_id = store["store_id"]

        rng = seeding.stream(global_seed, target_date, seeding.STAGE_SALES, store_id)
        sales_noise = _noise(rng, NOISE_SIGMA_SALES, n_depts)
        ticket_noise = _noise(rng, NOISE_SIGMA_TICKET, n_depts)
        units_noise = _noise(rng, NOISE_SIGMA_UNITS, n_depts)
        labor_noise = float(_noise(rng, NOISE_SIGMA_LABOR, 1)[0])

        rows: list[dict[str, Any]] = []
        for i, dept in enumerate(departments):
            dept_name = dept["department_name"]
            lift, disc_pct, promo_active, funding = promo_by_dept[dept_name]

            gross = (
                base_rev
                * profile.dept_share[dept_name]
                * seasonal_factor(dept["seasonal_profile"], month)
                * dow_factor(profile, dow_num)
                * snap_factor(profile, is_snap)
                * lift
                * yoy_factor
                * float(sales_noise[i])
            )

            rows.append(
                {
                    "date_key": target_date,
                    "store_id": store_id,
                    "department_id": dept["department_id"],
                    "gross_sales": round(gross, 2),
                    # Helper columns: needed to re-run apply_derivations in
                    # Stage 2, stripped by output.py before writing.
                    "discount_pct": disc_pct,
                    "promo_flag": promo_active,
                    "vendor_funding": funding,
                    "margin_rate": dept["base_margin_pct"],
                    "avg_ticket_base": profile.avg_ticket_base,
                    "items_per_transaction": ITEMS_PER_TRANSACTION[dept_name],
                    "sales_noise": float(sales_noise[i]),
                    "ticket_noise": float(ticket_noise[i]),
                    "units_noise": float(units_noise[i]),
                }
            )

        store_df = apply_derivations(pd.DataFrame(rows))
        net_total = round(float(store_df["net_sales"].sum()), 2)
        labor = round(net_total * labor_pct_adjusted(profile, target_date.year) * labor_noise, 2)
        summary_rows.append(summarize_store(target_date, store_id, store_df, labor))
        store_frames.append(store_df)

    dept_df = pd.concat(store_frames, ignore_index=True)
    summary_df = pd.DataFrame(summary_rows)
    return dept_df, summary_df
