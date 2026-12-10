"""
reference_output.py - Read an output tree into comparable values.

Helpers for the reference tests. They compare parsed values, not bytes:
every daily CSV of one kind is read, optionally filtered to a set of
stores, sorted on all columns (row position is not a value) and hashed
row by row, with floats written as float.hex so no rounding hides a
difference.

tree_sha256 reproduces the shell check in CONTRIBUTING.md:
  find . -name '*.csv' -type f | LC_ALL=C sort | xargs sha256sum | sha256sum
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pandas as pd

DAILY_TABLES: tuple[str, ...] = ("store_summary", "department_sales", "anomaly_log")


def tree_sha256(root: Path) -> str:
    """SHA-256 over the sha256sum listing of every CSV under root."""
    rels = sorted(
        ("./" + p.relative_to(root).as_posix() for p in root.rglob("*.csv") if p.is_file()),
        key=lambda s: s.encode("utf-8"),
    )
    listing = "".join(
        f"{hashlib.sha256((root / rel[2:]).read_bytes()).hexdigest()}  {rel}\n" for rel in rels
    )
    return hashlib.sha256(listing.encode("utf-8")).hexdigest()


def file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_daily(root: Path, table: str, store_ids: Iterable[int] | None = None) -> pd.DataFrame:
    """All rows of one daily table, filtered to store_ids, sorted on every column."""
    frames = [pd.read_csv(p) for p in sorted((root / "daily").rglob(f"{table}.csv"))]
    frames = [f for f in frames if not f.empty]
    df = pd.concat(frames, ignore_index=True)
    if store_ids is not None:
        df = df[df["store_id"].isin(list(store_ids))]
    return df.sort_values(list(df.columns), kind="mergesort").reset_index(drop=True)


def _cell(value: Any) -> str:
    if isinstance(value, float):
        return "nan" if value != value else value.hex()
    return str(value)


def values_sha256(df: pd.DataFrame) -> str:
    """SHA-256 of the frame's header and every row's parsed values."""
    h = hashlib.sha256()
    h.update(("|".join(df.columns) + "\n").encode("utf-8"))
    for row in df.itertuples(index=False, name=None):
        h.update(("|".join(_cell(v) for v in row) + "\n").encode("utf-8"))
    return h.hexdigest()


def table_digest(root: Path, table: str, store_ids: Iterable[int] | None = None) -> dict[str, Any]:
    """Row count and value hash of one daily table (the comparison unit)."""
    df = read_daily(root, table, store_ids)
    return {"rows": len(df), "values_sha256": values_sha256(df)}
