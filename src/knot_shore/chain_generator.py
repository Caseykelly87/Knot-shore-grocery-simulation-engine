"""
chain_generator.py - Write a chain of N stores from a profile mix and a seed.

For chains nobody wants to write by hand: load tests, demos, other
regions. The result is an ordinary chain.yaml (no places, so stores
display as "Store <id>"); edit it, add a places.yaml, or use it as is.

  profiles     built-in profiles only; counts per profile follow the mix exactly (largest
               remainder), then the order of profiles across store ids
               is shuffled by the seed.
  sizes        sqft and base daily revenue are drawn uniformly inside the
               profile's sqft_range and base_daily_revenue_range,
               rounded to 500 sq ft and $1,000.
  open dates   the first `initial` stores open on `start`; the rest open
               one at a time, evenly spaced from `start` to the calendar
               end, in store id order.

The same arguments always write the same file.
"""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import yaml

from knot_shore.chain import CalendarWindow, ChainDef, StoreDef
from knot_shore.profiles import BUILTIN_PROFILES

DEFAULT_START: date = date(2024, 1, 1)
DEFAULT_MIX: dict[str, float] = {"suburban-family": 0.5, "urban-dense": 0.25, "value-market": 0.25}


def profile_counts(n_stores: int, mix: dict[str, float]) -> dict[str, int]:
    """Split n_stores across profiles in proportion to mix (largest remainder)."""
    if not mix or any(w <= 0 for w in mix.values()):
        raise ValueError("the profile mix needs at least one profile, all weights positive")
    total = sum(mix.values())
    exact = {name: n_stores * w / total for name, w in mix.items()}
    counts = {name: int(v) for name, v in exact.items()}
    short = n_stores - sum(counts.values())
    # Ties go to the profile listed first, so the split never depends on dict hashing.
    by_remainder = sorted(mix, key=lambda name: -(exact[name] - counts[name]))
    for name in by_remainder[:short]:
        counts[name] += 1
    return counts


def generate_chain(
    chain_id: str,
    n_stores: int,
    seed: int,
    mix: dict[str, float] | None = None,
    initial: int | None = None,
    start: date = DEFAULT_START,
    calendar: CalendarWindow | None = None,
) -> ChainDef:
    """Build a validated chain definition. See the module docstring for the rules."""
    mix = DEFAULT_MIX if mix is None else mix
    calendar = calendar or CalendarWindow()
    initial = n_stores if initial is None else initial
    if n_stores < 1:
        raise ValueError(f"a chain needs at least one store (got {n_stores})")
    if not 1 <= initial <= n_stores:
        raise ValueError(f"initial stores must be between 1 and {n_stores} (got {initial})")
    if not calendar.start <= start <= calendar.end:
        raise ValueError(
            f"start {start} is outside the calendar {calendar.start} to {calendar.end}"
        )
    for name in mix:
        BUILTIN_PROFILES.get(name)  # unknown names fail here, with the known list

    rng = np.random.default_rng(seed)
    counts = profile_counts(n_stores, mix)
    names = [name for name in mix for _ in range(counts[name])]
    order = [names[i] for i in rng.permutation(n_stores)]

    later = n_stores - initial
    span = (calendar.end - start).days
    stores = []
    for i, name in enumerate(order):
        p = BUILTIN_PROFILES.get(name)
        sqft = int(round(rng.uniform(*p.sqft_range) / 500) * 500)
        revenue = float(round(rng.uniform(*p.base_daily_revenue_range) / 1000) * 1000)
        k = i - initial + 1  # 1-based position among the later openings
        opens = start if k <= 0 else start + timedelta(days=round(span * k / (later + 1)))
        stores.append(
            StoreDef(
                store_id=i + 1, profile=name, sqft=sqft,
                base_daily_revenue=revenue, open_date=opens,
            )
        )
    return ChainDef(chain_id=chain_id, seed=seed, calendar=calendar, stores=stores)


def chain_to_yaml(definition: ChainDef) -> str:
    """Render a chain definition as chain.yaml text, leaving out empty fields."""
    data = definition.model_dump(mode="json")
    if not data["profiles"]:
        del data["profiles"]
    for store in data["stores"]:
        for key in ("close_date", "region"):
            if store[key] is None:
                del store[key]
    return yaml.safe_dump(data, sort_keys=False)
