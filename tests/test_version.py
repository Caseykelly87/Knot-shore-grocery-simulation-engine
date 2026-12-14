"""
test_version.py - The package, the build and the manifest share one version.
"""

from __future__ import annotations

import json
import logging
import re
import tomllib
from pathlib import Path

import knot_shore
from knot_shore.cli import cmd_init

ROOT = Path(__file__).resolve().parents[1]


def test_the_build_reads_the_version_from_the_package():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert "version" not in project["project"], "pyproject.toml must not repeat the version"
    assert "version" in project["project"]["dynamic"]
    assert project["tool"]["setuptools"]["dynamic"]["version"] == {
        "attr": "knot_shore.__version__"
    }


def test_the_manifest_records_the_package_version(tmp_path):
    logging.disable(logging.CRITICAL)
    try:
        cmd_init(seed=42, output_dir=tmp_path)
    finally:
        logging.disable(logging.NOTSET)
    manifest = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["generator_version"] == knot_shore.__version__


def test_the_package_version_is_the_newest_release_in_the_changelog():
    changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    releases = re.findall(r"^## \[(\d+\.\d+\.\d+)\] - \d{4}-\d{2}-\d{2}$", changelog, re.MULTILINE)
    assert releases, "CHANGELOG.md has no dated release heading"
    assert knot_shore.__version__ == releases[0]
