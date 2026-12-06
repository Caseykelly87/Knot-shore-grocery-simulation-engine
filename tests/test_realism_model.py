"""
test_realism_model.py

Economic rules the Stage 2 multipliers must follow:

  - Food-at-home inflation raises nominal (dollar) sales: shelf prices
    follow CPI, and the small volume response does not outweigh it.
  - Higher sentiment raises sales; higher unemployment lowers them.
  - Every ratio is measured against a fixed baseline month
    (REALISM_BASELINE_DATE), not against whatever row a source starts
    with, so a database with a longer history gives the same numbers as
    the bundled fixture.
  - A date whose month has no observation (a gap in the source, or past
    its end) reuses the latest earlier value, and that is announced, not
    silent.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date
from unittest.mock import patch

import pandas as pd
import pytest

import knot_shore.realism as realism
from knot_shore.config import (
    REALISM_BASELINE_DATE,
    SERIES_ERS_FOOD_HOME,
    SERIES_SENTIMENT,
    SERIES_UNRATE,
)
from tests.reference_chain import STORES

D = date(2025, 6, 15)


@pytest.fixture(autouse=True)
def _reset():
    realism.clear_cache()
    yield
    realism.clear_cache()


def _with_ratios(ratios: dict[str, float]) -> float:
    """Sales multiplier when each named series sits at ratio x its baseline."""
    def lookup(engine, key, target_date):
        return 100.0 * ratios.get(key, 1.0)

    with patch("knot_shore.realism._lookup", side_effect=lookup), \
         patch("knot_shore.realism._get_baseline", side_effect=lambda e, k: 100.0):
        return realism._nominal_sales_multiplier(None, D)


def test_food_inflation_raises_nominal_sales():
    assert _with_ratios({SERIES_ERS_FOOD_HOME: 1.05}) > 1.03


def test_food_deflation_lowers_nominal_sales():
    assert _with_ratios({SERIES_ERS_FOOD_HOME: 0.95}) < 0.97


def test_sentiment_and_unemployment_signs():
    assert _with_ratios({SERIES_SENTIMENT: 1.2}) > 1.0
    assert _with_ratios({SERIES_UNRATE: 1.2}) < 1.0


def test_neutral_inputs_are_neutral():
    assert _with_ratios({}) == 1.0


def test_baseline_is_pinned_to_baseline_month(monkeypatch):
    """A source with earlier history must not shift the baseline."""
    history = pd.DataFrame(
        {
            "date": [date(2020, 1, 1), REALISM_BASELINE_DATE, date(2024, 1, 1)],
            "value": [250.0, 300.0, 330.0],
        }
    )
    monkeypatch.setattr(realism, "_load_series", lambda engine, key: history)
    assert realism._get_baseline(None, SERIES_ERS_FOOD_HOME) == 300.0


def test_fixture_and_longer_db_history_agree(monkeypatch):
    """Prepending older rows to the fixture leaves the multiplier unchanged."""
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    plain = realism._nominal_sales_multiplier(None, D)

    realism.clear_cache()
    frame = realism._load_fixture_frame().copy()
    older = frame.assign(date=pd.Timestamp("2019-01-01"), value=frame["value"] * 0.5)
    monkeypatch.setattr(realism, "_FIXTURE_FRAME", pd.concat([older, frame]))
    assert realism._nominal_sales_multiplier(None, D) == pytest.approx(plain)


def test_forward_fill_past_last_observation_is_announced(monkeypatch, capsys):
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism._nominal_sales_multiplier(None, date(2026, 11, 1))
    out = capsys.readouterr().out
    assert "realism_series_forward_filled" in out
    assert SERIES_SENTIMENT in out


def test_month_missing_from_the_source_is_announced(monkeypatch, capsys):
    """October 2025 is missing from the BLS series; filling it is logged too."""
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism._nominal_sales_multiplier(None, date(2025, 10, 15))
    realism._nominal_sales_multiplier(None, date(2026, 11, 1))
    out = capsys.readouterr().out
    assert out.count("realism_series_forward_filled") >= 3
    assert "2025-09-01" in out  # the gap
    assert "2026-04-01" in out  # past the end of the series


def test_no_forward_fill_warning_inside_coverage(monkeypatch, capsys):
    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    realism._nominal_sales_multiplier(None, date(2025, 6, 15))
    assert "realism_series_forward_filled" not in capsys.readouterr().out


def test_manifest_records_realism_source_and_fixture_hash(tmp_path, monkeypatch):
    from knot_shore.cli import cmd_init, cmd_run

    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    cmd_init(seed=42, output_dir=tmp_path)
    cmd_run(seed=42, output_dir=tmp_path, anchor=D, no_realism=False)
    manifest = json.loads((tmp_path / "manifest.json").read_text())

    expected = hashlib.sha256(realism.BUNDLED_FIXTURE_PATH.read_bytes()).hexdigest()
    assert manifest["realism_source"] == "bundled_fixture"
    assert manifest["realism_fixture_sha256"] == expected


def test_manifest_records_disabled_realism(tmp_path, monkeypatch):
    from knot_shore.cli import cmd_init, cmd_run

    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    cmd_init(seed=42, output_dir=tmp_path)
    cmd_run(seed=42, output_dir=tmp_path, anchor=D, no_realism=True)
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest["realism_source"] == "disabled"
    assert manifest["realism_fixture_sha256"] is None


def test_food_inflation_shows_up_in_the_ticket(monkeypatch):
    """With the bundled fixture, food CPI moves the average ticket, not the shopper count.

    On 2025-12-10 food-at-home CPI is about 4.7% above its 2023-01 baseline.
    The average ticket must rise by the CPI price factor, and transactions
    must follow only the volume part of the sales multiplier.
    """
    from knot_shore.config import DEPARTMENTS
    from knot_shore.promotions import generate_promotions
    from knot_shore.sales_generator import generate_day

    monkeypatch.delenv("KNOT_SHORE_DB_URL", raising=False)
    d = date(2025, 12, 10)
    dept, summ = generate_day(d, STORES, DEPARTMENTS, generate_promotions(42), 42)
    price = realism._cpi_price_factor(None, d)
    sales = realism._nominal_sales_multiplier(None, d)
    assert price > 1.04

    out, _ = realism.adjust(dept.copy(), summ.copy(), d)
    ticket = out["net_sales"].sum() / out["transactions"].sum()
    base_ticket = dept["net_sales"].sum() / dept["transactions"].sum()
    assert ticket / base_ticket == pytest.approx(price, abs=0.002)
    txn_ratio = out["transactions"].sum() / dept["transactions"].sum()
    assert txn_ratio == pytest.approx(sales / price, abs=0.002)
