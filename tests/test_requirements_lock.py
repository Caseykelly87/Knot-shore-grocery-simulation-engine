"""
test_requirements_lock.py - The pinned install and pyproject.toml agree.

CI installs from requirements-dev.txt, while a person installing the
package gets the bounds in pyproject.toml. If a pin drifts outside those
bounds, or a dependency is added to one file only, CI would stop testing
what users install.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

from packaging.requirements import Requirement

ROOT = Path(__file__).resolve().parents[1]


def _pins(filename: str) -> dict[str, str]:
    pins: dict[str, str] = {}
    for line in (ROOT / filename).read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if not line or line.startswith("-r"):
            continue
        req = Requirement(line)
        specs = list(req.specifier)
        assert len(specs) == 1 and specs[0].operator == "==", f"{line!r} is not an exact pin"
        pins[_norm(req.name)] = specs[0].version
    return pins


def _norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _project() -> dict:
    return tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]


def test_runtime_dependencies_are_pinned_in_requirements_txt():
    runtime = {_norm(Requirement(n).name) for n in _project()["dependencies"]}
    assert runtime <= set(_pins("requirements.txt"))


def test_every_pin_sits_inside_the_bounds_pyproject_declares():
    pinned = _pins("requirements.txt") | _pins("requirements-dev.txt")
    project = _project()
    declared = list(project["dependencies"])
    for extra in ("realism", "fixtures"):
        declared += project["optional-dependencies"][extra]
    for text in declared:
        req = Requirement(text)
        key = _norm(req.name)
        assert key in pinned, f"{req.name} has no pin"
        assert req.specifier.contains(pinned[key]), (
            f"{req.name}=={pinned[key]} is outside pyproject.toml's {req.specifier}"
        )
