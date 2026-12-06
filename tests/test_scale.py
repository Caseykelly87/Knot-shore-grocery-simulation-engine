"""
test_scale.py - The engine runs any store count.

Generated chains of 8, 34 and 300 stores (two thirds open from the
start, the rest opening through the calendar) are backfilled over five
days around their first later opening. Each day's store_summary must
hold exactly the stores open that day, and every open store must have a
row for each department, give or take the one row an injected anomaly
removes or duplicates.

Marked slow: run with `pytest -m slow`.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest

from knot_shore.chain import load_chain
from knot_shore.chain_generator import chain_to_yaml, generate_chain
from knot_shore.cli import cmd_backfill, cmd_init
from knot_shore.config import DEPARTMENTS
from knot_shore.output import daily_dir_for

pytestmark = pytest.mark.slow

DAYS = 5


@pytest.mark.parametrize("n_stores", [8, 34, 300])
def test_rows_follow_open_dates_at_any_size(tmp_path: Path, n_stores: int):
    definition = generate_chain(
        f"scale-{n_stores}", n_stores, seed=n_stores, initial=max(1, n_stores * 2 // 3)
    )
    (tmp_path / "chain").mkdir()
    (tmp_path / "chain" / "chain.yaml").write_text(chain_to_yaml(definition), encoding="utf-8")
    chain = load_chain(tmp_path / "chain")

    first_later = min(s.open_date for s in chain.stores if s.open_date > date(2024, 1, 1))
    start = first_later - timedelta(days=2)
    out = tmp_path / "out"
    cmd_init(seed=None, output_dir=out, chain=chain)
    cmd_backfill(seed=None, output_dir=out, start_date=start, end_date=None, days=DAYS,
                 no_realism=False, chain=chain)

    counts = []
    for i in range(DAYS):
        d = start + timedelta(days=i)
        expected_ids = sorted(s.store_id for s in chain.stores if s.open_date <= d)
        summary = pd.read_csv(daily_dir_for(out, d) / "store_summary.csv")
        assert sorted(summary["store_id"]) == expected_ids, d
        dept = pd.read_csv(daily_dir_for(out, d) / "department_sales.csv")
        per_store = dept.groupby("store_id").size()
        assert per_store.between(len(DEPARTMENTS) - 1, len(DEPARTMENTS) + 1).all(), d
        counts.append(len(expected_ids))
    assert counts[0] < counts[-1], "the window must contain an opening"
