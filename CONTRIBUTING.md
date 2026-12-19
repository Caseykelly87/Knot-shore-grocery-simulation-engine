# Contributing

This is a small portfolio project, but changes follow the same routine as any shared
codebase.

## Branches

Branch from `main` and name the branch for the work, with a type prefix:
`feature/per-store-reports`, `fix/forward-fill-logging`, `refactor/seeding`,
`docs/readme-determinism`, `chore/ci-path-filters`.

## Commits

Use conventional commit prefixes (`feat`, `fix`, `refactor`, `test`, `docs`, `build`,
`chore`, `style`) in the imperative mood, for example
`fix(margin): cost goods on the undiscounted price`. Keep each commit to one logical
change. Use the body to say why when the reason is not obvious.

## Running the checks locally

Python 3.12 or newer.

```bash
pip install -r requirements-dev.txt
pip install --no-deps -e .
ruff check src tests scripts
mypy src scripts
pytest -q --cov=src --cov-report=term-missing --cov-fail-under=90
```

These are the same steps CI runs. A change that touches generation logic must also leave
the default output unchanged unless the change is meant to alter it. To check:

```bash
python -m knot_shore init --output ./check
python -m knot_shore backfill --output ./check
cd check && find . -name '*.csv' -type f | LC_ALL=C sort | xargs sha256sum | sha256sum
```

Compare the final hash before and after your change. For the default chain
(reference-8, seed 42, 2024-01-01 to 2025-12-31) it is
`8da48aadbf7ea277067f4bbe1453f9bc66f652bb06bfd24a1544f33a65723818`.
`pytest -m slow` checks the same hash, every parsed value for seeds 42 and 43, and that
knot-shore's stores 1-8 give the same values. If the output is meant to change, update
`tests/expected/reference-8.json` in one commit that says why, say so in the pull
request and update the changelog.

## Pull requests

Open the pull request against `main` and fill in the template. CI must pass before
merge. Update `CHANGELOG.md` under `Unreleased` for any change a user of the engine
would notice, and update the README when behaviour or the output contract changes.

Every pull request runs the CI workflow. Its `changes` job lists the files the
pull request changes, and the `ci` job is skipped when all of them are Markdown or
under `docs/`. The `gate` job always runs and fails when a job it waits on failed
or was cancelled; it is the one check to require on `main`.
