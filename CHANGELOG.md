# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [2.5.0] - 2026-12-27

### Fixed
- `generate-chain --mix` rejects a weight of `nan` or `inf` as a usage error. Before, it was accepted and the command failed later with a traceback.
- `load_chain` reads `chain.yaml` once and parses the bytes it hashes. Before, it read the file twice, so a file replaced between the reads gave a chain whose `chain_definition_sha256` named another definition. The hash of an unchanged file is the same.

### Changed
- README: the portal link points at https://knotshore.caseykelly.dev, the portal's public address.
- The `--no-realism` help of `run` and `backfill`, and two docstrings, no longer name `KNOT_SHORE_DB_URL` or a database source. Stage 2 reads only the bundled fixture.

## [2.3.0] - 2026-12-19

### Fixed
- The economic fixture ships inside the package, at `knot_shore/seed_data/economic/`, and is read with `importlib.resources`. Before, it sat at the repository root outside the package, so a regular (non-editable) install found no fixture and ran with realism turned off. The fixture bytes and their SHA-256 are unchanged.

### Changed
- CI starts on every pull request. A `changes` job lists the changed files with `git diff`, the `ci` job runs unless all of them are Markdown or under `docs/`, and a `gate` job always runs and fails when a job it waits on failed or was cancelled. `gate` is the one check to require on `main`. Before, a pull request that changed only Markdown started no workflow, so a required check never reported.

## [2.2.1] - 2026-12-14

### Fixed
- The package reports version 2.2.1. The v2.2.0 tag points at code that still reported 2.1.0, so manifests written by 2.2.0 record `generator_version` 2.1.0.
- `run` and `backfill` refuse a folder that holds date folders its `manifest.json` does not list (a first run that stopped before recording them) unless `--rebuild-manifest` is passed. Before, such a folder accepted a run with another realism source and labelled every date with it.
- Each tagged release has its own section in this file; 1.3.0 to 2.2.0 were all listed under Unreleased, and the 1.3.0 fixes under 1.2.0.

Daily files, dimensions and the promotion schedule are unchanged; `manifest.json` records `generator_version` 2.2.1.

## [2.2.0] - 2026-12-13

### Added
- `run` and `backfill` refuse a run whose chain id, chain definition hash, seed, realism source or realism fixture hash differs from what the folder's `manifest.json` already records, before writing any date.
- `.mailmap` joining the owner's older author addresses to the noreply address.
- `.pip-audit-allowlist`; the CI audit fails on any advisory not listed with a reason.

### Changed
- Init files and `manifest.json` are written to a temporary file and renamed, so a failed write leaves no cut-off file.
- `--rebuild-manifest` rebuilds the date list and counts from the `daily/YYYY/MM/DD` folders on disk. `init`, `run` and `backfill` refuse a folder that holds date folders but no readable manifest unless it is passed; `init` accepts the flag for that purpose.
- The package version is written once, in `knot_shore.__version__`; the build and `generator_version` in the manifest both use it.
- CI runs with `contents: read` only, actions pinned to commit hashes.

### Removed
- The Stage 2 database source (`KNOT_SHORE_DB_URL`, the `realism` extra, sqlalchemy and psycopg2). A set `KNOT_SHORE_DB_URL` logs `realism_db_url_ignored`. `realism_source` is now `bundled_fixture`, `none` or `disabled`.

## [2.1.0] - 2026-12-10

### Changed
- `init` writes `manifest.json` (chain id, chain definition hash, seed, empty date list, `last_command` `init`) when the folder has none, so a run that loads no dates still carries the chain. An existing manifest is never touched.
- `requirements.txt` and `requirements-dev.txt` pin every runtime, test and extra dependency to the versions the suite and the reference tree hash are verified on; CI installs from them. `pyproject.toml` keeps its bounds, and a test checks the pins sit inside them.
- `chain_id` is limited to 64 characters, matching the database column downstream.

## [2.0.0] - 2026-12-10

This release changes generated output (dim_stores) and the command line;
downstream readers of dim_stores must adapt.

### Added
- Chains as data: `chain.yaml` (chain id, seed, calendar window, extra profiles, stores with profile, size, base daily revenue, open and close dates, region) and an optional `places.yaml` (display names and addresses), validated on load with messages that name the file, store and rule.
- Two shipped chains: `reference-8` (the original eight stores) and `knot-shore` (34 stores: 20 trading from 2024-01-01, then two openings a year through 2030).
- `--chain NAME|PATH` on `init`, `run`, `backfill` and `reports` (default `reference-8`), and a `generate-chain` command that writes a chain of N stores from a profile mix and a seed.
- Stores generate rows only on dates from their open date and before their close date; a date with no open store is written as header-only files.
- One profile registry; a chain can define profiles beyond the built-in three.
- `manifest.json` fields `chain_id` and `chain_definition_sha256`.
- Slow tests (`pytest -m slow`) that pin every reference-8 value for seeds 42 and 43, check that knot-shore's stores 1-8 equal them, and run generated chains of 8, 34 and 300 stores.

### Changed
- `dim_stores.csv`: `address` is replaced by `street` and `subdivision` (no house numbers), and `close_date` and `region` are appended. Reference tree hash for seed 42 over 2024-01-01 to 2025-12-31 is now `8da48aad...3818` (was `2097b884...441c`); every daily file, the other dimensions and the promotion schedule are byte-identical.
- `--seed` defaults to the chain's seed (42 for both shipped chains).
- `init` writes the calendar and promotion schedule for the chain's calendar window.
- Store reports take their heading and store names from the chain's places.
- New runtime dependencies, pinned: `pydantic==2.14.4`, `PyYAML==6.0.4`.

### Removed
- The hard-coded store list in `config.py` and its copy `seed_data/store_locations.json`.

## [1.3.0] - 2026-12-04

### Fixed
- The realism layer logs the exception class and a credential-free message when a database connect, load or schema probe fails, instead of the raw error text, which can echo `KNOT_SHORE_DB_URL`.
- The margin clamp tests run `realism.adjust` instead of re-implementing the clamp, the realism logging tests assert on the events they record, and the default logging test checks the handler it installs.
- README no longer says the public portal runs offline, and `docs/testing.md` states what CI installs and runs for the database path.

## [1.2.0] - 2026-12-03

### Added
- Tests for the fixture refresh script's retry wrapper (HTTP stubbed) and for the identity between `run` and `backfill` at the first and last anchor, on a leap day, past the end of the bundled fixture and across consecutive daily runs.
- README paragraph on what a daily caller can rely on.

### Changed
- `scripts/refresh_economic_fixtures.py` masks API keys in everything it logs or raises, and fails at once on a 4xx response instead of retrying.
- CI lints and type-checks `scripts/` as well as `src` and `tests`, and installs the `realism` and `fixtures` extras so the SQLAlchemy-backed tests run instead of skipping.
- `mypy` is configured for `src` and `scripts`.

### Fixed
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
