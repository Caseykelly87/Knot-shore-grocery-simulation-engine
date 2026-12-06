"""
test_ascii_output.py

Generated text (store names, promotion names, anomaly descriptions, store
reports) is plain ASCII. Downstream repos display these strings, and
typographic dashes, minus signs and multiplication signs render
inconsistently across terminals, spreadsheets and fonts.
"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import pandas as pd

from knot_shore import anomalies
from knot_shore.chain import builtin_chain_names, load_chain
from knot_shore.dimensions import generate_dim_stores
from knot_shore.promotions import generate_promotions


def test_store_names_are_ascii_with_plain_hyphen():
    for name in builtin_chain_names():
        for s in load_chain(name).dim_store_records():
            assert s["store_name"].isascii(), s["store_name"]
            assert s["store_name"].startswith("Knot Shore - ")


def test_promotion_names_are_ascii():
    names = generate_promotions(seed=42)["promo_name"]
    assert names.map(str.isascii).all()
    assert names.str.contains(" - ").any(), "department-flavoured names use ' - '"


def test_anomaly_descriptions_are_ascii(dept_df, summary_df):
    rng = np.random.default_rng(0)
    descriptions = [
        anomalies._inject_integrity_breach(dept_df.copy(), 1, 1, rng)[1],
        anomalies._inject_missing_department(dept_df.copy(), summary_df.copy(), 1, 1)[2],
        anomalies._inject_duplicate_row(dept_df.copy(), 1, 1)[1],
    ]
    for seed in range(20):  # covers both margin-outlier branches
        descriptions.append(
            anomalies._inject_margin_outlier(dept_df.copy(), 1, 1, np.random.default_rng(seed))[1]
        )
    bad = [d for d in descriptions if not d.isascii()]
    assert bad == []


def test_every_written_file_is_ascii(tmp_path, monkeypatch):
    from knot_shore.cli import cmd_init, cmd_run

    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    cmd_init(seed=42, output_dir=tmp_path)
    # Sweep anchors until a report day carries an anomaly note.
    for i in range(0, 120, 8):
        cmd_run(seed=42, output_dir=tmp_path, anchor=date(2025, 2, 1) + timedelta(days=i),
                no_realism=True)
    logs = pd.concat(pd.read_csv(p) for p in tmp_path.rglob("anomaly_log.csv"))
    assert not logs.empty
    bad = [p.relative_to(tmp_path) for p in tmp_path.rglob("*")
           if p.is_file() and not p.read_bytes().isascii()]
    assert bad == []
    assert generate_dim_stores(load_chain("knot-shore"))["store_name"].map(str.isascii).all()
