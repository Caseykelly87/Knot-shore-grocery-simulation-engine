"""
reference_chain.py - The reference-8 chain, loaded once for tests.

STORES is the chain's stores in the form generate_day takes. Unit tests
that generate a day directly use it; tests of the CLI pass the chain.
"""

from __future__ import annotations

from typing import Any

from knot_shore.chain import Chain, load_chain

CHAIN: Chain = load_chain("reference-8")
STORES: list[dict[str, Any]] = CHAIN.engine_stores()
