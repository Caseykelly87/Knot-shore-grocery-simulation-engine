# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added
- Tests for the fixture refresh script's retry wrapper (HTTP stubbed) and for the identity between `run` and `backfill` at the first and last anchor, on a leap day, past the end of the bundled fixture and across consecutive daily runs.
- README paragraph on what a daily caller can rely on.

### Changed
- `scripts/refresh_economic_fixtures.py` masks API keys in everything it logs or raises, and fails at once on a 4xx response instead of retrying.
- CI lints and type-checks `scripts/` as well as `src` and `tests`, and installs the `realism` and `fixtures` extras so the SQLAlchemy-backed tests run instead of skipping.
- `mypy` is configured for `src` and `scripts`.

### Fixed
- The realism layer logs the exception class and a credential-free message when a database connect, load or schema probe fails, instead of the raw error text, which can echo `KNOT_SHORE_DB_URL`.
- The margin clamp tests run `realism.adjust` instead of re-implementing the clamp, the realism logging tests assert on the events they record, and the default logging test checks the handler it installs.
- README no longer says the public portal runs offline, and `docs/testing.md` states what CI installs and runs for the database path.
- README no longer says the ETL's detection rules target different phenomena from the injected anomalies: three department-grain rules cover all four injected types, and the six store-day band rules have nothing injected to score against.

Generated output is unchanged: a default backfill still produces the same bytes.

## [1.1.0] - 2026-11-29

### Added
- `mypy` in strict mode over `src`, configured in `pyproject.toml` and run in CI.
- `CHANGELOG.md`, `CONTRIBUTING.md` and a pull request template.
- CI skips the test suite for changes that only touch Markdown files or `docs/`.

### Changed
- Source comments and docstrings use plain ASCII.
- Type annotations added across `src` so the type check passes. Generated output is
  unchanged: a default backfill still produces the same bytes.

## [1.0.0] - 2026-11-29

The state of `main` after the seeding and margin refactor was merged.

### Added
- Three-stage generator for 8 stores and 10 departments: a multiplicative sales
  waterfall (Stage 1), an optional economic overlay from FRED and BLS series
  (Stage 2) and anomaly injection with a ground-truth log (Stage 3).
- Commands `init`, `run`, `backfill` and `reports`, with `--seed`, `--output`,
  `--no-realism` and `--rebuild-manifest` where they apply.
- Output tree of `store_summary.csv`, `department_sales.csv` and `anomaly_log.csv` per
  date, three dimension files, a promotion schedule, store reports and `manifest.json`.
- Bundled economic fixture (`seed_data/economic/`) so Stage 2 runs without a database.
- `dim_calendar.csv` columns `fiscal_quarter` and `fiscal_year`, on an ISO 8601
  week-numbering fiscal year.
- Supported date range 2023-01-01 to 2030-12-31, enforced by the CLI.
- Test suite with a 90% coverage gate, a CI workflow running ruff and pytest, and a
  non-blocking pip-audit step.

### Determinism
- Random streams are keyed on seed, date, stage and store, so a date's output depends
  only on those four values. Every file is UTF-8 with LF line endings on every operating
  system. The default backfill (seed 42, 2024-01-01 to 2025-12-31) is byte-identical
  between runs on the same numpy and pandas versions.

### Modelling
- Cost of goods is taken on the undiscounted price, so promotions cut margin. Suppliers
  fund half of a BOGO discount (a stated modelling assumption).
- Food-at-home inflation raises the average ticket (price pass-through 1.0) and trims
  volume slightly (elasticity -0.20), so dollar sales rise with the CPI.
- Date folders are written to a `.partial` staging folder and renamed into place.
- `run` and `backfill` refuse dates outside the supported range and dates past the
  output folder's own calendar.
- All generated text is ASCII.
