"""
test_audit_allowlist.py - Every advisory the dependency audit accepts says why.

CI fails on any known advisory that is not in .pip-audit-allowlist. An entry
without a reason would turn the audit off for that advisory with nothing to
review.
"""

from __future__ import annotations

import re
from pathlib import Path

ALLOWLIST = Path(__file__).resolve().parents[1] / ".pip-audit-allowlist"


def test_every_accepted_advisory_has_a_reason():
    for line in ALLOWLIST.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        entry, _, reason = line.partition("#")
        assert re.fullmatch(r"[A-Za-z0-9-]+", entry.strip()), f"not an advisory id: {line!r}"
        assert len(reason.strip()) >= 10, f"no reason given for {entry.strip()}"
