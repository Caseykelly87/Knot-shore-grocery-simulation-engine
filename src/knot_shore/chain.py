"""
chain.py - A chain as data: which stores exist, their profiles and when they open.

A chain lives in a folder with two files:

  chain.yaml   what generation needs: chain id, default seed, calendar
               window, any profiles beyond the built-in three, and the
               stores (id, profile, sqft, base daily revenue, open date,
               optional close date, region).
  places.yaml  optional presentation: the chain's display name and, per
               store, a display name, street, subdivision or
               neighbourhood, city, zip and county FIPS code.

Generation never reads places.yaml. Names and addresses are applied only
when the dimension files and store reports are written, so renaming or
moving a store cannot change a number. A store without a place displays
as "Store <id>".

A store generates rows on dates d with open_date <= d, and d < close_date
when it has a close date.

Chains shipped with the engine sit under knot_shore/chains/<name>/;
load_chain accepts such a name or the path to any chain folder or
chain.yaml file.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import date
from functools import cached_property
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from knot_shore.config import CALENDAR_END, CALENDAR_START, GLOBAL_SEED
from knot_shore.profiles import BUILTIN_PROFILES, Profile, ProfileRegistry

BUILTIN_CHAINS_DIR: Path = Path(__file__).parent / "chains"
DEFAULT_CHAIN: str = "reference-8"
CHAIN_FILE = "chain.yaml"
PLACES_FILE = "places.yaml"

# The downstream database stores the chain id in a 64-character column, so a
# longer id would load here and fail later in the load step.
MAX_CHAIN_ID_LENGTH = 64


class ChainError(ValueError):
    """A chain or places file is missing or does not validate."""


# ---------------------------------------------------------------------------
# File models
# ---------------------------------------------------------------------------

class CalendarWindow(BaseModel):
    """Dates this chain can generate. Must sit inside the engine's supported range."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    start: date = CALENDAR_START
    end: date = CALENDAR_END

    @model_validator(mode="after")
    def _inside_supported_range(self) -> CalendarWindow:
        if self.start > self.end:
            raise ValueError(f"calendar start {self.start} is after end {self.end}")
        if self.start < CALENDAR_START or self.end > CALENDAR_END:
            raise ValueError(
                f"calendar {self.start} to {self.end} is outside the engine's supported "
                f"range {CALENDAR_START} to {CALENDAR_END}"
            )
        return self


class StoreDef(BaseModel):
    """One store as generation sees it. No names or addresses."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    store_id: int = Field(gt=0)
    profile: str
    sqft: int = Field(gt=0)
    base_daily_revenue: float = Field(gt=0)
    open_date: date
    close_date: date | None = None
    region: str | None = None

    @model_validator(mode="after")
    def _opens_before_it_closes(self) -> StoreDef:
        if self.close_date is not None and self.close_date <= self.open_date:
            raise ValueError(
                f"store {self.store_id} opens {self.open_date} but closes "
                f"{self.close_date}; the close date must be after the open date"
            )
        return self

    def is_open_on(self, d: date) -> bool:
        return self.open_date <= d and (self.close_date is None or d < self.close_date)


class ChainDef(BaseModel):
    """Contents of chain.yaml."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    chain_id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]*$", max_length=MAX_CHAIN_ID_LENGTH)
    seed: int = Field(default=GLOBAL_SEED, ge=0)
    calendar: CalendarWindow = CalendarWindow()
    profiles: list[Profile] = []
    stores: list[StoreDef] = Field(min_length=1)

    @model_validator(mode="after")
    def _stores_are_consistent(self) -> ChainDef:
        ids = [s.store_id for s in self.stores]
        dupes = sorted({i for i in ids if ids.count(i) > 1})
        if dupes:
            raise ValueError(f"duplicate store ids: {', '.join(map(str, dupes))}")
        registry = BUILTIN_PROFILES.extended(self.profiles)
        unknown = sorted(
            {
                f"{s.profile!r} (store {s.store_id})"
                for s in self.stores
                if s.profile not in registry
            }
        )
        if unknown:
            raise ValueError(
                f"unknown profile {', '.join(unknown)}; known profiles: "
                f"{', '.join(registry.names())}"
            )
        return self


class StorePlace(BaseModel):
    """Presentation for one store. Only the display name is required."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    store_id: int = Field(gt=0)
    display_name: str = Field(min_length=1)
    street: str | None = None
    subdivision: str | None = None
    city: str | None = None
    zip: str | None = Field(default=None, pattern=r"^\d{5}$")
    county_fips: str | None = Field(default=None, pattern=r"^\d{5}$")


class PlacesDef(BaseModel):
    """Contents of places.yaml."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    chain_display_name: str = Field(min_length=1)
    stores: list[StorePlace] = []

    @model_validator(mode="after")
    def _one_place_per_store(self) -> PlacesDef:
        ids = [p.store_id for p in self.stores]
        dupes = sorted({i for i in ids if ids.count(i) > 1})
        if dupes:
            raise ValueError(f"more than one place for store ids: {', '.join(map(str, dupes))}")
        return self


# ---------------------------------------------------------------------------
# Loaded chain
# ---------------------------------------------------------------------------

# Column order of dimensions/dim_stores.csv.
DIM_STORES_COLUMNS: list[str] = [
    "store_id", "store_name", "street", "subdivision", "city", "zip", "county_fips",
    "trade_area_profile", "sqft", "open_date", "base_daily_revenue", "close_date", "region",
]


@dataclass(frozen=True)
class Chain:
    """A validated chain with its optional places applied for display."""

    definition: ChainDef
    places: PlacesDef | None = None
    source: Path | None = None
    definition_sha256: str = ""

    def __post_init__(self) -> None:
        if self.places is not None:
            known = {s.store_id for s in self.definition.stores}
            orphans = sorted(p.store_id for p in self.places.stores if p.store_id not in known)
            if orphans:
                raise ChainError(
                    f"places.yaml names stores that are not in chain "
                    f"{self.definition.chain_id!r}: {', '.join(map(str, orphans))}"
                )

    @cached_property
    def profiles(self) -> ProfileRegistry:
        """Built-in profiles plus any the chain file defines."""
        return BUILTIN_PROFILES.extended(self.definition.profiles)

    @property
    def chain_id(self) -> str:
        return self.definition.chain_id

    @property
    def seed(self) -> int:
        return self.definition.seed

    @property
    def calendar(self) -> CalendarWindow:
        return self.definition.calendar

    @property
    def display_name(self) -> str:
        return self.places.chain_display_name if self.places else self.chain_id

    @property
    def stores(self) -> list[StoreDef]:
        """Every store in the chain, by store id."""
        return sorted(self.definition.stores, key=lambda s: s.store_id)

    def store_ids(self) -> list[int]:
        return [s.store_id for s in self.stores]

    def stores_open_on(self, d: date) -> list[StoreDef]:
        return [s for s in self.stores if s.is_open_on(d)]

    def engine_stores(self, on: date | None = None) -> list[dict[str, Any]]:
        """Stores in the form generate_day takes, optionally only those open on a date."""
        stores = self.stores if on is None else self.stores_open_on(on)
        return [
            {
                "store_id": s.store_id,
                "trade_area_profile": s.profile,
                "base_daily_revenue": s.base_daily_revenue,
            }
            for s in stores
        ]

    def place(self, store_id: int) -> StorePlace | None:
        if self.places is None:
            return None
        return next((p for p in self.places.stores if p.store_id == store_id), None)

    def store_name(self, store_id: int) -> str:
        p = self.place(store_id)
        return p.display_name if p else f"Store {store_id}"

    def dim_store_records(self) -> list[dict[str, Any]]:
        """dim_stores rows: chain data plus presentation from places."""
        rows = []
        for s in self.stores:
            p = self.place(s.store_id)
            rows.append(
                {
                    "store_id": s.store_id,
                    "store_name": self.store_name(s.store_id),
                    "street": p.street if p else None,
                    "subdivision": p.subdivision if p else None,
                    "city": p.city if p else None,
                    "zip": p.zip if p else None,
                    "county_fips": p.county_fips if p else None,
                    "trade_area_profile": s.profile,
                    "sqft": s.sqft,
                    "open_date": s.open_date.isoformat(),
                    "base_daily_revenue": s.base_daily_revenue,
                    "close_date": s.close_date.isoformat() if s.close_date else None,
                    "region": s.region,
                }
            )
        return rows


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------

def builtin_chain_names() -> list[str]:
    return sorted(p.parent.name for p in BUILTIN_CHAINS_DIR.glob(f"*/{CHAIN_FILE}"))


def resolve_chain_path(name_or_path: str | Path) -> Path:
    """Return the chain.yaml for a built-in chain name, a chain folder or a chain.yaml path."""
    candidate = Path(name_or_path)
    if candidate.is_dir():
        candidate = candidate / CHAIN_FILE
    if candidate.is_file():
        return candidate
    builtin = BUILTIN_CHAINS_DIR / str(name_or_path) / CHAIN_FILE
    if builtin.is_file():
        return builtin
    raise ChainError(
        f"no chain {str(name_or_path)!r}: not a chain folder or {CHAIN_FILE} file, and not a "
        f"built-in chain ({', '.join(builtin_chain_names())})"
    )


def _parse_yaml(text: str, path: Path) -> Any:
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ChainError(f"{path}: not valid YAML: {exc}") from None


def _read_yaml(path: Path) -> Any:
    return _parse_yaml(path.read_text(encoding="utf-8"), path)


def _validation_message(path: Path, exc: ValidationError) -> str:
    lines = []
    for err in exc.errors():
        where = ".".join(str(part) for part in err["loc"])
        msg = err["msg"].removeprefix("Value error, ")
        lines.append(f"  {where}: {msg}" if where else f"  {msg}")
    return f"{path} does not validate:\n" + "\n".join(lines)


def parse_chain(data: Any, path: Path) -> ChainDef:
    try:
        return ChainDef.model_validate(data)
    except ValidationError as exc:
        raise ChainError(_validation_message(path, exc)) from None


def parse_places(data: Any, path: Path) -> PlacesDef:
    try:
        return PlacesDef.model_validate(data)
    except ValidationError as exc:
        raise ChainError(_validation_message(path, exc)) from None


def load_chain(name_or_path: str | Path = DEFAULT_CHAIN) -> Chain:
    """Load and validate a chain and, if present beside it, its places file."""
    chain_path = resolve_chain_path(name_or_path)
    # One read: the definition is parsed from the bytes that are hashed.
    raw = chain_path.read_bytes()
    definition = parse_chain(_parse_yaml(raw.decode("utf-8"), chain_path), chain_path)
    places_path = chain_path.parent / PLACES_FILE
    places = parse_places(_read_yaml(places_path), places_path) if places_path.is_file() else None
    return Chain(
        definition=definition,
        places=places,
        source=chain_path,
        definition_sha256=hashlib.sha256(raw).hexdigest(),
    )
