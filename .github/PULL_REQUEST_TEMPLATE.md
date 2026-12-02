## What changed

<!-- A short description of the change. -->

## Why

<!-- The problem this solves or the decision behind it. -->

## How it was verified

<!-- Commands you ran and what they reported. -->

- [ ] `ruff check src tests scripts`
- [ ] `mypy src scripts`
- [ ] `pytest -q --cov=src --cov-report=term-missing --cov-fail-under=90`
- [ ] Default backfill output is unchanged, or the change to it is described above
- [ ] `CHANGELOG.md` updated under `Unreleased` where users would notice
