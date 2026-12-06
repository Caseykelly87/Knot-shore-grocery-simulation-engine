"""
test_chain_generator.py - Generated chains for any store count.

The generator writes an ordinary chain.yaml: profile counts follow the
mix exactly, sizes stay inside each profile's bounds, the first stores
open on the start date and the rest open one by one through the
calendar, and the same arguments always give the same file.
"""

from __future__ import annotations

from collections import Counter
from datetime import date

import pytest

from knot_shore.chain import load_chain
from knot_shore.chain_generator import chain_to_yaml, generate_chain, profile_counts
from knot_shore.cli import main
from knot_shore.profiles import BUILTIN_PROFILES


@pytest.mark.parametrize(
    ("n", "mix", "expected"),
    [
        (8, {"a": 1, "b": 1}, {"a": 4, "b": 4}),
        (10, {"a": 2, "b": 1, "c": 1}, {"a": 5, "b": 3, "c": 2}),  # 2.5 and 2.5: first wins
        (7, {"a": 1, "b": 1, "c": 1}, {"a": 3, "b": 2, "c": 2}),
        (300, {"a": 0.5, "b": 0.25, "c": 0.25}, {"a": 150, "b": 75, "c": 75}),
    ],
)
def test_profile_counts_follow_the_mix_exactly(n, mix, expected):
    assert profile_counts(n, mix) == expected


def test_profiles_and_sizes():
    chain = generate_chain("gen", 34, seed=5)
    counts = Counter(s.profile for s in chain.stores)
    assert counts == {"suburban-family": 17, "urban-dense": 9, "value-market": 8}
    for s in chain.stores:
        p = BUILTIN_PROFILES.get(s.profile)
        assert p.sqft_range[0] - 250 <= s.sqft <= p.sqft_range[1] + 250
        lo, hi = p.base_daily_revenue_range
        assert lo - 500 <= s.base_daily_revenue <= hi + 500
        assert s.sqft % 500 == 0 and s.base_daily_revenue % 1000 == 0


def test_initial_stores_open_on_start_and_the_rest_spread_to_the_calendar_end():
    chain = generate_chain("gen", 10, seed=1, initial=6, start=date(2024, 1, 1))
    opens = [s.open_date for s in chain.stores]
    assert opens[:6] == [date(2024, 1, 1)] * 6
    later = opens[6:]
    assert later == sorted(later) and len(set(later)) == 4
    assert date(2024, 1, 1) < later[0] and later[-1] < date(2030, 12, 31)
    # Evenly spaced: 2556 days to the calendar end split into five gaps of ~511.
    gaps = [(b - a).days for a, b in zip([date(2024, 1, 1), *later], later, strict=False)]
    assert max(gaps) - min(gaps) <= 1


def test_same_arguments_give_the_same_chain_and_another_seed_does_not():
    a = chain_to_yaml(generate_chain("gen", 34, seed=5))
    assert a == chain_to_yaml(generate_chain("gen", 34, seed=5))
    assert a != chain_to_yaml(generate_chain("gen", 34, seed=6))


def test_unknown_profile_in_the_mix_is_rejected():
    with pytest.raises(KeyError, match="unknown profile 'rural-town'"):
        generate_chain("gen", 4, seed=1, mix={"rural-town": 1})


def test_cli_writes_a_loadable_chain_and_never_overwrites(tmp_path, capsys):
    target = tmp_path / "gen"
    main(["generate-chain", "--stores", "12", "--output", str(target), "--seed", "9",
          "--mix", "urban-dense=1,value-market=1", "--initial", "8"])
    chain = load_chain(target)
    assert chain.chain_id == "generated-12"
    assert chain.seed == 9
    assert Counter(s.profile for s in chain.stores) == {"urban-dense": 6, "value-market": 6}
    assert len(chain.stores_open_on(date(2024, 1, 1))) == 8
    assert chain.places is None

    with pytest.raises(SystemExit) as exc_info:
        main(["generate-chain", "--stores", "12", "--output", str(target)])
    assert exc_info.value.code == 2
    assert "already exists" in capsys.readouterr().err


@pytest.mark.parametrize("mix", ["urban-dense", "urban-dense=0", "urban-dense=x"])
def test_cli_rejects_a_malformed_mix(tmp_path, mix, capsys):
    with pytest.raises(SystemExit):
        main(["generate-chain", "--stores", "3", "--output", str(tmp_path / "c.yaml"),
              "--mix", mix])
    assert "profile=weight pairs" in capsys.readouterr().err
