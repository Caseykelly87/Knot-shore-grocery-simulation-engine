"""
seeding.py - Independent random streams for every stage of the engine.

Each stream is a numpy Generator built from a ``numpy.random.SeedSequence``
keyed on four non-negative integers:

    (global seed, date ordinal, stage id, store id)

SeedSequence hashes the whole key, so two different keys give unrelated
streams. In particular:

  - seed N on day d and seed N+1 on day d-1 share no draws (plain
    ``seed + ordinal`` arithmetic would make them identical);
  - every store has its own stream, so adding, removing or reordering a
    store does not move any other store's numbers;
  - a date's streams depend only on (seed, date), so `run` and `backfill`
    produce the same files for the same date.

The key always has four elements. Streams that are not tied to a store
or a date use 0 in that slot; real store ids start at 1, so the two can
never collide.
"""

from __future__ import annotations

from datetime import date

import numpy as np

# Stage identifiers. They are part of the key, so changing a value changes
# every number that stage produces.
STAGE_SALES: int = 1        # Stage 1 waterfall: sales, ticket, units, labor noise
STAGE_ANOMALIES: int = 2    # Stage 3 anomaly injection
STAGE_PROMOTIONS: int = 3   # promotion schedule built by `init`

CHAIN_WIDE: int = 0         # store slot for streams not tied to one store
NO_DATE: int = 0            # date slot for streams not tied to one date


def _key(global_seed: int, ordinal: int, stage: int, store_id: int) -> list[int]:
    key = [global_seed, ordinal, stage, store_id]
    if any(k < 0 for k in key):
        raise ValueError(f"seed key values must be non-negative integers, got {key}")
    return key


def stream(
    global_seed: int,
    target_date: date,
    stage: int,
    store_id: int,
) -> np.random.Generator:
    """Return the random stream for one (seed, date, stage, store)."""
    key = _key(global_seed, target_date.toordinal(), stage, store_id)
    return np.random.default_rng(np.random.SeedSequence(key))


def promotion_stream(global_seed: int) -> np.random.Generator:
    """Return the stream used to build the chain-wide promotion schedule."""
    key = _key(global_seed, NO_DATE, STAGE_PROMOTIONS, CHAIN_WIDE)
    return np.random.default_rng(np.random.SeedSequence(key))
