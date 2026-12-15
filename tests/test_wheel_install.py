"""
test_wheel_install.py

A wheel install puts knot_shore in site-packages, away from the source
tree. Stage 2 must still find its bundled fixture there, so the fixture
ships inside the package. The wheel is built from this checkout and
unpacked into a temporary folder that comes first on sys.path; a wheel
is a zip of the installed files, so that is what an install leaves.
The wheel is built from a copy of pyproject.toml and src/, so a build
folder left in the checkout cannot supply files the package lacks.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]

_PROBE = """
import json, sys
sys.path.insert(0, sys.argv[1])
import knot_shore.realism as realism
print(json.dumps({
    "module": realism.__file__,
    "source": realism.provenance(no_realism=False)["realism_source"],
}))
"""


@pytest.mark.slow
def test_a_wheel_install_finds_the_bundled_fixture(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    shutil.copy2(REPO_ROOT / "pyproject.toml", source)
    shutil.copytree(
        REPO_ROOT / "src", source / "src",
        ignore=shutil.ignore_patterns("__pycache__", "*.egg-info"),
    )
    wheels = tmp_path / "wheels"
    subprocess.run(
        [sys.executable, "-m", "pip", "wheel", "--no-deps", "-q", "-w", str(wheels),
         str(source)],
        check=True,
    )
    (wheel,) = wheels.glob("knot_shore_sim-*.whl")
    installed = tmp_path / "site-packages"
    with zipfile.ZipFile(wheel) as archive:
        archive.extractall(installed)

    # Run from an empty folder so neither the checkout nor its src/ is on
    # the path; the unpacked wheel is the only knot_shore found first.
    workdir = tmp_path / "elsewhere"
    workdir.mkdir()
    result = subprocess.run(
        [sys.executable, "-c", _PROBE, str(installed)],
        cwd=workdir, check=True, capture_output=True, text=True,
    )
    probe = json.loads(result.stdout.strip().splitlines()[-1])

    assert Path(probe["module"]).is_relative_to(installed)
    assert probe["source"] == "bundled_fixture"
