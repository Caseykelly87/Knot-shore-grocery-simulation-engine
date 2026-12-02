# Knot Shore Grocery Simulation Engine

[![CI](https://github.com/Caseykelly87/Knot-shore-grocery-simulation-engine/actions/workflows/test.yml/badge.svg)](https://github.com/Caseykelly87/Knot-shore-grocery-simulation-engine/actions/workflows/test.yml)

Synthetic data generator for Knot Shore Grocery, a fictional 8-store grocery chain in the St. Louis metropolitan area. It produces deterministic store and department-level retail data with injected anomalies and a ground-truth log of every injection. The output is the upstream source for a four-repo analytics platform: an ETL pipeline ingests it, an API serves the result as JSON, and a Next.js portal renders stakeholder dashboards.

## Table of contents

- [What it does](#what-it-does)
- [Quick start](#quick-start)
- [Commands](#commands)
- [Supported date range](#supported-date-range)
- [Three-stage pipeline](#three-stage-pipeline)
- [Business rules worth knowing](#business-rules-worth-knowing)
- [Determinism](#determinism)
- [Anomaly injection](#anomaly-injection)
- [Output contract](#output-contract)
- [Realism layer (Stage 2)](#realism-layer-stage-2)
- [Logging](#logging)
- [Testing](#testing)
- [Known limits](#known-limits)
- [Where this fits in the platform](#where-this-fits-in-the-platform)
- [How this was built](#how-this-was-built)

## What it does

The engine generates daily operational data for 8 stores and 10 departments: per-store summaries (gross and net sales, transactions, labor cost and labor cost percentage) and per-store-department detail (sales, discounts, cost of goods, margin, transactions, units). Output is a tree of CSV files under `output/daily/{YYYY}/{MM}/{DD}/` that the ETL repo ingests.

The same seed and date always produce the same bytes, on any machine and operating system, given the same numpy and pandas versions (see [Determinism](#determinism)).

## Quick start

```bash
# Install (Python 3.12+)
pip install -e .

# Optional extras
pip install -e ".[realism]"   # Postgres driver for the Stage 2 database path
pip install -e ".[fixtures]"  # refresh the bundled economic fixture from FRED and BLS
pip install -e ".[dev]"       # pytest, pytest-cov, ruff, mypy, type stubs

# Initialize an output directory (dimensions and promotion schedule)
python -m knot_shore init --seed 42 --output ./output

# Backfill the canonical two-year window (2024-01-01 through 2025-12-31)
python -m knot_shore backfill --seed 42 --output ./output

# Or generate one day: today, the 6 days before it, and the same date a year earlier
python -m knot_shore run --seed 42 --output ./output
```

Runtime dependencies: `numpy>=1.26`, `pandas>=2.1`, `structlog>=24`, `pyarrow>=14` (so the realism layer can read the bundled economic fixture). The `realism` extra adds `sqlalchemy>=2` and `psycopg2-binary>=2.9`; the `fixtures` extra adds `requests>=2.31`, `python-dotenv` and `truststore>=0.10`. The package installs a `knot-shore` console script equivalent to `python -m knot_shore`.

## Commands

Four commands. Every command accepts `--output` (default `./output`); `init`, `run` and `backfill` accept `--seed` (a non-negative integer, default 42). Run any command with `--help` for details.

| Command | Options | What it writes |
|---|---|---|
| `init` | `--seed`, `--output` | `dimensions/dim_{stores,departments,calendar}.csv` and `promotions/promotions.csv` for the whole supported range. Files that exist are kept. |
| `run` | `--seed`, `--output`, `--date YYYY-MM-DD` (default today), `--no-realism`, `--rebuild-manifest` | 8 date folders: the anchor, the 6 days before it, and the same calendar date one year earlier (Feb 29 falls back to Feb 28). Store reports for the anchor only. |
| `backfill` | `--seed`, `--output`, `--start-date` or `--end-date` (mutually exclusive), `--days N` (default 731), `--no-realism`, `--rebuild-manifest` | A contiguous range. With neither date it ends on 2025-12-31; `--start-date` extends forward, `--end-date` backward. No year-ago date, no reports. |
| `reports` | `--date YYYY-MM-DD` (required), `--output` | Re-renders the store reports for a date that already has daily data. |

`run` and `backfill` exit with status 1 if `init` has not been run, and `reports` exits with status 1 if the date has no daily data. A malformed date, a negative seed or a date outside the supported range is a usage error (status 2).

A date folder that already exists is never overwritten, so re-running is safe. When `run` finds its anchor already generated it logs `reports_skipped`; use `reports` to re-render them.

`--no-realism` turns Stage 2 off even when a data source is available. `--rebuild-manifest` recounts every generated date from disk instead of updating the manifest incrementally.

## Supported date range

The engine covers 2023-01-01 through 2030-12-31 (`CALENDAR_START` and `CALENDAR_END` in `config.py`). `init` generates `dim_calendar` and the promotion schedule for every date in that range. `run` and `backfill` check every target date, including `run`'s year-ago date, before writing anything, and refuse a date outside the range. The earliest `run` anchor is therefore 2024-01-01. They also refuse a date past the last date in the output folder's own `dim_calendar.csv`: `init` keeps existing files, so a folder initialised by an older version has a shorter calendar and promotion schedule. Re-run `init` in a fresh output directory to use the full range.

For a daily caller: run `init` once in a fresh output folder, then `run --date YYYY-MM-DD` each day with the same `--seed` as `init`. For any anchor date from 2024-01-01 to 2030-12-31 (the earliest is 2024-01-01 because `run` also writes the year-ago date), the date folders `run` writes are byte-identical to the ones a `backfill` covering those dates writes, whether the dates arrive in one run or across successive runs into the same folder. Stage 2 uses the bundled realism fixture unless `KNOT_SHORE_DB_URL` is set and the database holds all eleven series, so a caller that sets neither gets the same bytes on every machine with the same numpy and pandas versions. `tests/test_daily_caller.py` proves the identity at the first and last anchor, on a leap day, past the end of the fixture, and for consecutive daily runs; `tests/test_seeding.py::test_run_and_backfill_write_identical_files` covers a mid-range anchor.

Economic data for Stage 2 is a separate question: the bundled fixture holds monthly observations from 2023-01 to 2026-04 (sentiment to 2026-03). See [Realism layer](#realism-layer-stage-2) for what happens outside that.

## Three-stage pipeline

Each generated date passes through three stages in order:

```
Stage 1: BASE GENERATION        Stage 2: REALISM LAYER           Stage 3: ANOMALY INJECTION      OUTPUT
Multiplicative waterfall:       Economic multipliers from        Inject up to one of four        Write the three
base revenue x department       real FRED and BLS series         data-quality anomalies per      CSVs for the date
share x season x weekday x      (skipped with --no-realism).     store-day and log each one.     and update
SNAP window x promotion lift                                                                     manifest.json.
x year-over-year growth x noise.
```

Stage 1 is economically blind and needs no database. Stage 2 is an overlay: it scales Stage 1's numbers and re-runs the same derivation chain with Stage 1's own noise, so with neutral multipliers it returns Stage 1 unchanged. Stage 3 always runs, and `anomaly_log.csv` is written for every date (header only when nothing was injected).

## Business rules worth knowing

- **Derivation chain.** For every department row: `discount_amount = gross_sales x discount_pct` (on promotion days), `net_sales = gross_sales - discount_amount`, `cogs = gross_sales x (1 - margin) - vendor funding x discount_amount`, `gross_margin = net_sales - cogs`, `gross_margin_pct = gross_margin / net_sales`, `transactions = net_sales / (ticket base x noise)`, `units_sold = transactions x items per transaction x noise`, `avg_ticket = net_sales / transactions`.
- **Promotions cut margin.** Cost of goods is on the undiscounted price, so a department with base margin m on a discount d earns `(m - d) / (1 - d)`. A 30% loss leader on Produce (48% base margin) earns about 25.7%, and a 35% loss leader on Grocery (27%) sells below cost. Modelling assumption: suppliers fund half of a BOGO discount, because BOGO deals are commonly trade-funded, and other promotion types are unfunded (`PROMO_VENDOR_FUNDING` in `config.py`). Under that assumption a 50% BOGO on Grocery earns about 4% instead of losing money.
- **Promotions are chain-wide.** Every store runs the same promotion on the same days. Promotions never cross a month end and never overlap within a department.
- **Store totals are sums.** `transactions_total` is the sum of department transactions, so a basket that touches five departments counts five times.
- **Fiscal calendar.** `fiscal_year` is the ISO 8601 week-numbering year (weeks start Monday; week 1 holds the year's first Thursday). `fiscal_week` is the ISO week (1 to 53), `fiscal_period` follows a 4-4-5 pattern over weeks 1 to 52 with week 53 closing period 12, and `fiscal_quarter` comes from the period. So 2024-12-30 is fiscal 2025, week 1, period 1. `month`, `quarter` and `year` are plain calendar fields of `date_key`. The supported range starts and ends mid fiscal year, so the first and last fiscal years are partial: 2023-01-01 is the only day of fiscal 2022 (week 52), and 2030-12-30 and 2030-12-31 are the first two days of fiscal 2031. Filter to fiscal 2023 through 2030 when comparing whole fiscal years.
- **Holidays are flags only.** `dim_calendar` marks twelve holidays; sales follow month-level seasonality and do not react to them.

## Determinism

Every random number comes from a stream built with `numpy.random.SeedSequence` on a four-part key (`src/knot_shore/seeding.py`):

```python
SeedSequence([global_seed, date.toordinal(), stage, store_id])
```

`stage` is a named constant: `STAGE_SALES` (Stage 1 noise), `STAGE_ANOMALIES` (Stage 3) and `STAGE_PROMOTIONS` (the schedule built by `init`, which uses 0 for date and store). Stage 2 draws nothing. Within a store's Stage 1 stream the draws are in a fixed order: sales noise for each department in `department_id` order, then ticket noise for each department, then units noise for each department, then one labor value.

What this guarantees, each with a test in `tests/test_seeding.py`:

- **Reproducible.** A date's output depends only on the seed and the date, never on what else the run generated or in what order.
- **Seeds are independent.** Seed 43 on one day shares no draws with seed 42 on the next day.
- **Stores are independent.** Adding, removing or reordering a store leaves every other store's numbers unchanged, in Stage 1 and in anomaly injection.
- **`run` and `backfill` agree.** The 2024-07-01 folder written by `run --date 2025-07-01` (its year-ago date) is byte-identical to the one written by `backfill --start-date 2024-07-01`.

Every file is UTF-8 with LF line endings on every operating system, so the bytes match across Windows and Linux. `tests/test_deterministic_seed.py` generates a full `init` plus `run` twice and compares SHA-256 hashes of every CSV; `manifest.json` is excluded because it records the wall-clock time of the run.

The guarantee assumes the same numpy and pandas versions: numpy does not promise identical random streams across releases, and the dependencies are lower-bound only. Stage 2 output also depends on its economic inputs, which the manifest records (see below).

## Anomaly injection

For each store on each date there is a 5% chance of one anomaly. The type is chosen by weight:

| Type | Weight | Effect |
|---|---:|---|
| `integrity_breach` | 40% | One department's `net_sales` shifts by plus or minus $50 to $200, so it no longer equals `gross_sales - discount_amount`. The store summary is left as it was, so it no longer matches the department rows either. |
| `missing_department` | 30% | One department row is dropped. The store summary totals and `labor_cost_pct` are recomputed from the remaining rows, so the only tell is a store with 9 department rows instead of 10. |
| `margin_outlier` | 20% | One department's cost of goods is set to 5% of net sales (margin 0.95) or to 1.05 to 1.30 times net sales (negative margin). |
| `duplicate_row` | 10% | One department row is repeated exactly. The summary is not recomputed, so the detail sums to more than the summary. |

`anomaly_log.csv` records each injection: `date_key, store_id, department_id, anomaly_type, description`. The ETL's `scripts/evaluate_detection.py` scores its detection rules against this log. Three of the ETL's nine rules work at department grain and between them target all four injected types: `department_coverage` for `missing_department` and `duplicate_row`, `department_reconciliation` for `integrity_breach`, and `gross_margin_band` for `margin_outlier`. The other six are store-day bands (revenue, labor percentage, average basket, transactions, year over year, 28-day z-score). Nothing is injected at that grain, so they have no injected anomalies to score against.

## Output contract

```
output/
├── dimensions/
│   ├── dim_stores.csv          # 8 rows
│   ├── dim_departments.csv     # 10 rows
│   └── dim_calendar.csv        # 2,922 rows, 2023-01-01 to 2030-12-31
├── promotions/
│   └── promotions.csv          # chain-wide schedule for the supported range
├── daily/
│   └── {YYYY}/{MM}/{DD}/       # zero-padded; lexical order is calendar order
│       ├── store_summary.csv
│       ├── department_sales.csv
│       └── anomaly_log.csv
├── reports/
│   └── YYYY-MM-DD/store_NNN_report.txt   # `run` anchor and `reports` only
└── manifest.json
```

Daily file columns, in order (pinned by `tests/test_output_contract.py`):

| File | Columns |
|---|---|
| `store_summary.csv` (8 rows) | `date_key, store_id, gross_sales_total, net_sales_total, transactions_total, labor_cost, labor_cost_pct` |
| `department_sales.csv` (80 rows; 79 or 81 on a missing or duplicate anomaly) | `date_key, store_id, department_id, gross_sales, discount_amount, net_sales, cogs, gross_margin, gross_margin_pct, transactions, units_sold, avg_ticket, discount_rate, promo_flag` |
| `anomaly_log.csv` | `date_key, store_id, department_id, anomaly_type, description` |

The ETL requires `date_key, store_id, net_sales_total, transactions_total, labor_cost_pct` from store summaries and `date_key, store_id, department_id, net_sales, transactions, units_sold, gross_margin_pct` from department sales, and ignores the rest.

`dim_calendar.csv` columns: `date_key, day_of_week, day_of_week_num, is_weekend, is_holiday, holiday_name, is_snap_window, fiscal_week, fiscal_period, month, quarter, year, fiscal_quarter, fiscal_year`. All generated text is plain ASCII; store names read `Knot Shore - Kirkwood`.

Each date folder is written to a `DD.partial` staging folder and renamed into place once all three files exist, so an interrupted run never leaves a folder that later runs would skip as complete.

`manifest.json` records `dates_generated` (every date ever written to this output directory), `last_invocation_dates` and `last_command` for the latest `run` or `backfill`, `global_seed`, `generator_version`, row counts and anomaly counts by type, `realism_engine` (whether Stage 2 ran), `realism_source` (`database`, `bundled_fixture`, `none` or `disabled`) and `realism_fixture_sha256` (the bundled fixture's hash when it was the source).

## Realism layer (Stage 2)

Stage 2 reads monthly economic series and turns each into a multiplier of the form `1 + coefficient x (value / baseline - 1)`. The baseline is the first observation on or after 2023-01-01 (`REALISM_BASELINE_DATE`), so every source measures change from the same month.

| Series | Effect | Coefficient and reasoning |
|---|---|---|
| `ERS_FOOD_HOME` (food-at-home CPI) | dollar sales | Price pass-through 1.0 (shelf prices follow CPI) and volume elasticity -0.20 (food demand is inelastic). Net: inflation raises dollar sales. |
| `SENTIMENT` (U. of Michigan) | dollar sales | +0.06: higher confidence, slightly larger baskets. |
| `UNRATE` | dollar sales | -0.05: a higher unemployment rate trims spend. |
| `ERS_*` category CPI | department margin | -0.20 margin points per unit change in the ratio: cost inflation squeezes margin before prices catch up. |
| `AVG_WAGES` | labor cost | +0.50: half of wage growth reaches labor cost; Stage 1 already adds 1.5% a year. |

The combined sales multiplier is clamped to 0.90 to 1.10, margins to 0.05 to 0.70 and the labor multiplier to 0.90 to 1.15. Each department maps to one category series (`ERS_DEPT_MAP` in `config.py`); Frozen, Snacks & Candy and Health/Beauty/Household use `ERS_ALL_FOOD`. The `ERS_` prefix is historical: the categories were first pulled from the USDA ERS Food Price Outlook and now come from the underlying BLS CPI indexes.

### Data source

The source is resolved once per run:

1. **Database**, when `KNOT_SHORE_DB_URL` is set (for example `postgresql+psycopg2://user:pass@host:5432/db`), the database is reachable, and `raw.fact_economic_observations` (populated by the `economic-data-etl` macro pipeline) has all eleven series.
2. **Bundled fixture** at [`seed_data/economic/economic_observations.parquet`](seed_data/economic/) otherwise. Falling back when a database URL was set logs a warning.
3. **None**, when neither is available: Stage 2 is skipped.

Every run logs one `realism_source` event, and the manifest records the source and fixture hash.

A date whose month has no observation reuses the latest earlier value and logs `realism_series_forward_filled`. In the bundled fixture this happens for October 2025 (no BLS release that month) and for every month after 2026-04 (2026-03 for sentiment).

### Refreshing the fixture

[`scripts/refresh_economic_fixtures.py`](scripts/refresh_economic_fixtures.py) fetches the eleven series from FRED and BLS since 2023-01-01 and rewrites the parquet and `metadata.json`. Any failed series aborts the script without writing. A 4xx response aborts at once, other failures are retried up to three times, and API keys are masked in everything the script logs or raises.

```bash
pip install -e ".[fixtures]"
# Put FRED_API_KEY and BLS_API_KEY in the repo-root .env (see .env.example)
python scripts/refresh_economic_fixtures.py
```

Refreshing changes every realism-adjusted number after the new data's first changed month, and the fixture hash in the manifest changes with it.

## Logging

Logs are structured events via [structlog](https://www.structlog.org/): colored text when stdout is a terminal, one JSON object per line otherwise.

| Variable | Values | Default |
|---|---|---|
| `LOG_LEVEL` | `debug`, `info`, `warning`, `error`, `critical` | `info` |
| `LOG_FORMAT` | `console`, `json` | console on a terminal, otherwise json |

```json
{"command": "backfill", "target_date_count": 731, "start_date": "2024-01-01", "end_date": "2025-12-31", "event": "backfill_started", "level": "info", "timestamp": "2026-11-28T17:34:42.118000Z"}
```

```bash
LOG_LEVEL=debug python -m knot_shore backfill --output ./output --no-realism
LOG_FORMAT=json python -m knot_shore backfill --output ./output > run.log
```

The configuration lives in `src/knot_shore/observability.py` and also routes stdlib `logging` calls through the same renderer.

## Testing

```bash
pip install -e ".[dev,realism,fixtures]"
ruff check src tests scripts
mypy src scripts
pytest -q --cov=src --cov-report=term-missing --cov-fail-under=90
```

This is what CI runs on Python 3.12, plus a non-blocking dependency audit. No test touches the network. CI installs the `realism` and `fixtures` extras, so the tests that drive the database path through SQLAlchemy and the tests of the fixture refresh script run there; without the extras they skip. [docs/testing.md](docs/testing.md) describes how the suite is organised and which tests hold which guarantees.

## Known limits

- Byte-identical output assumes the same numpy and pandas versions; there is no lockfile.
- Promotions are generated from the `init` seed and sales from the `run` or `backfill` seed. Nothing checks that they match; use the same seed for both.
- The bundled fixture is found relative to the source tree, so Stage 2 needs an editable install (`pip install -e .`). A regular install runs with `realism_source` `none` and says so in the log.
- Store reports live under a flat `reports/YYYY-MM-DD/` folder, unlike the nested daily tree.
- Margin and sales effects are independent multipliers; there are no interactions between them, and holidays do not move sales.

## Where this fits in the platform

```
knot-shore-grocery-simulation-engine  ->  economic-data-etl  ->  economic-data-api  ->  knot-shore-portal
(this repo)                               ingestion and          service layer          dashboards and
                                          detection                                     docs hub
```

The ETL reads the daily tree, validates schemas, writes canonical parquet artifacts and runs its detection rules. The API serves those artifacts as JSON, and the portal renders them. The deployed portal is at [https://knot-shore-portal.vercel.app](https://knot-shore-portal.vercel.app) (offline mode, bundled fixtures); the orchestration repo is [knot-shore-platform](https://github.com/Caseykelly87/knot-shore-platform).

Adjacent repositories:

- [`economic-data-etl`](https://github.com/Caseykelly87/economic-data-etl): ingests this engine's output and runs the macro pipeline that fills the database Stage 2 can read.
- [`economic-data-api`](https://github.com/Caseykelly87/economic-data-api): serves the canonical artifacts via FastAPI.
- [`knot-shore-portal`](https://github.com/Caseykelly87/knot-shore-portal): Next.js 14 dashboards and the platform's `/about` pages.

## How this was built

I built this project with AI coding assistance. I set the direction, made the design decisions and am responsible for the result.
