"""
profiles.py - Store profiles and the registry that holds them.

A profile is everything about a store's trade area that drives generation:
the department sales mix, the day-of-week shape, the SNAP-window uplift,
the labor cost share and the average ticket. Generation looks profiles up
by name, never by store, so two stores with the same profile differ only
in size, base revenue and their own random draws.

The three built-in profiles come from the tables in config.py. A chain
file may define more (see chain.py); ProfileRegistry.extended returns a
new registry with them added, so the built-ins are never changed and a
name can mean only one thing.

sqft_range and base_daily_revenue_range are not used in generation. They
are the size bounds the chain generator draws from.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Iterator

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from knot_shore.config import (
    AVG_TICKET_BASE,
    BASE_REVENUE_RANGE,
    DEPARTMENTS,
    DEPT_SHARE,
    DOW_FACTORS,
    LABOR_PCT,
    SNAP_FACTORS,
    SQFT_RANGE,
)

_DEPARTMENT_NAMES: frozenset[str] = frozenset(d["department_name"] for d in DEPARTMENTS)


class UnknownProfileError(KeyError):
    """A store names a profile the registry does not hold."""

    def __str__(self) -> str:  # KeyError would quote the whole message
        return str(self.args[0])


class Profile(BaseModel):
    """Generation parameters shared by every store of one trade-area type."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(pattern=r"^[a-z][a-z0-9-]*$")
    dept_share: dict[str, float]
    dow_factors: tuple[float, float, float, float, float, float, float]
    snap_factor: float = Field(gt=0)
    labor_pct: float = Field(gt=0, lt=1)
    avg_ticket_base: float = Field(gt=0)
    sqft_range: tuple[int, int]
    base_daily_revenue_range: tuple[float, float]

    @field_validator("dept_share")
    @classmethod
    def _shares_cover_every_department(cls, value: dict[str, float]) -> dict[str, float]:
        missing = sorted(_DEPARTMENT_NAMES - value.keys())
        unknown = sorted(value.keys() - _DEPARTMENT_NAMES)
        if missing or unknown:
            raise ValueError(
                f"dept_share must name every department exactly once "
                f"(missing: {missing or 'none'}; unknown: {unknown or 'none'})"
            )
        if any(v <= 0 for v in value.values()):
            raise ValueError("dept_share values must be positive")
        if not math.isclose(sum(value.values()), 1.0, abs_tol=1e-9):
            raise ValueError(f"dept_share must sum to 1.0 (got {sum(value.values()):.6f})")
        return value

    @field_validator("dow_factors")
    @classmethod
    def _dow_positive(cls, value: tuple[float, ...]) -> tuple[float, ...]:
        if any(v <= 0 for v in value):
            raise ValueError("dow_factors must be positive")
        return value

    @model_validator(mode="after")
    def _ranges_ordered(self) -> Profile:
        for label, (lo, hi) in (
            ("sqft_range", self.sqft_range),
            ("base_daily_revenue_range", self.base_daily_revenue_range),
        ):
            if not 0 < lo <= hi:
                raise ValueError(f"{label} must be positive and low <= high (got {lo}, {hi})")
        return self


class ProfileRegistry:
    """Profiles by name. Immutable: extend by building a new registry."""

    def __init__(self, profiles: Iterable[Profile]) -> None:
        self._by_name: dict[str, Profile] = {}
        for p in profiles:
            if p.name in self._by_name:
                raise ValueError(f"profile {p.name!r} is defined more than once")
            self._by_name[p.name] = p

    def get(self, name: str) -> Profile:
        try:
            return self._by_name[name]
        except KeyError:
            raise UnknownProfileError(
                f"unknown profile {name!r}; known profiles: {', '.join(self.names())}"
            ) from None

    def __contains__(self, name: object) -> bool:
        return name in self._by_name

    def __iter__(self) -> Iterator[Profile]:
        return iter(self._by_name.values())

    def names(self) -> list[str]:
        return list(self._by_name)

    def extended(self, extra: Iterable[Profile]) -> ProfileRegistry:
        """A new registry holding these profiles plus extra (names must be new)."""
        extra = list(extra)
        clashes = sorted(p.name for p in extra if p.name in self._by_name)
        if clashes:
            raise ValueError(f"profile names already defined: {', '.join(clashes)}")
        return ProfileRegistry([*self._by_name.values(), *extra])


def _builtin(name: str) -> Profile:
    return Profile(
        name=name,
        dept_share=DEPT_SHARE[name],
        dow_factors=tuple(DOW_FACTORS[name]),  # type: ignore[arg-type]
        snap_factor=SNAP_FACTORS[name],
        labor_pct=LABOR_PCT[name],
        avg_ticket_base=AVG_TICKET_BASE[name],
        sqft_range=SQFT_RANGE[name],
        base_daily_revenue_range=BASE_REVENUE_RANGE[name],
    )


BUILTIN_PROFILES: ProfileRegistry = ProfileRegistry(_builtin(name) for name in DEPT_SHARE)
