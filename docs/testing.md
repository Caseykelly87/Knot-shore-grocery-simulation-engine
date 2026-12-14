# Testing the simulation engine

How the test suite is organised, what counts as a good test here, and which tests hold each guarantee the README makes.

## Running it

```bash
pip install -r requirements-dev.txt
pip install --no-deps -e .
ruff check src tests scripts
mypy src scripts
pytest -q --cov=src --cov-report=term-missing --cov-fail-under=90
```

That is what CI runs on Python 3.12, plus a dependency audit that fails on any advisory not listed with a reason in `.pip-audit-allowlist` (`test_audit_allowlist.py` checks the reasons). Tests marked `slow` (full two-year reference runs and the scale runs) are left out of that run; `pytest -m slow` runs them. `pytest --collect-only -q` gives the current test count; it is not recorded here because it changes with every test added.

The suite is plain `pytest`: function-style tests, module- and session-scoped fixtures in `tests/conftest.py`, `parametrize` for input sweeps and `monkeypatch` for environment variables and module attributes. Nothing touches the network. The tests of the fixture refresh script (`test_refresh_script.py`, HTTP stubbed) skip when the `fixtures` extra is not installed; CI installs it.

## What a good test is here

Tests fall into three grades:

- **Business rule.** Asserts a value you can work out from the inputs without running the code: Thanksgiving 2024 is 2024-11-28, a 30% loss leader on a 48% margin department earns about 25.7%, ISO week 1 of 2025 starts on 2024-12-30.
- **Structural.** Asserts shape (columns, row counts, ranges) but not specific values. Fine for contracts and guard rails, not enough for the core generation path.
- **Ceremony.** Runs code and checks only that it did not raise. Avoided.

Three techniques recur in business-rule tests: expectations derived independently (calendar facts, hand-computed margins), invariant cross-checks (re-derive a field from its inputs and compare within a stated rounding tolerance), and determinism by hashing (generate twice, compare SHA-256 of every file).

## Which tests hold which guarantee

| Guarantee | Tests |
|---|---|
| Same seed and date give the same data | `test_seeding.py`, `test_deterministic_seed.py` |
| Adjacent seeds share no draws | `test_seeding.py::test_adjacent_seed_and_date_do_not_share_draws`, `::test_adjacent_seeds_produce_unrelated_data` |
| Adding or removing a store leaves other stores unchanged | `test_seeding.py::test_adding_a_store_leaves_other_stores_unchanged`, `::test_removing_a_store_leaves_other_stores_unchanged`, `::test_anomaly_draws_are_per_store` |
| `run` and `backfill` write identical files for a date | `test_seeding.py::test_run_and_backfill_write_identical_files` (mid-range), `test_daily_caller.py` (first and last anchor, leap day, past the fixture, consecutive daily runs) |
| The fixture refresh script never logs or raises the API key and does not retry 4xx | `test_refresh_script.py` |
| Byte-identical files across runs | `test_deterministic_seed.py::test_engine_output_byte_identical_across_runs` |
| LF line endings on every OS | `test_line_endings.py` (simulates a Windows `os.linesep`) |
| Plain ASCII in every written file | `test_ascii_output.py` |
| Output file names and columns | `test_output_contract.py`, `test_output_layout.py` |
| Interrupted writes leave no date folder | `test_output_layout.py::test_interrupted_write_leaves_no_date_folder` |
| Accounting identities hold on every row | `test_waterfall_integrity.py`, `test_summary_matches_detail.py` |
| Promotions lower margin; cost is on the undiscounted price | `test_margin_model.py` |
| Values sit in industry ranges | `test_output_ranges.py` |
| Food inflation raises dollar sales; pinned baseline; announced forward fill | `test_realism_model.py` |
| Stage 2 is an overlay on Stage 1 | `test_realism_overlay.py` |
| Stage 2 clamps hold | `test_realism_clamps.py` |
| Source resolution: fixture or none; an ignored `KNOT_SHORE_DB_URL` is announced | `test_realism_fixture_fallback.py`, `test_realism_skip.py` |
| Anomaly effects and the 5% rate | `test_anomaly_injection.py` (the rate is checked against a binomial confidence interval over thousands of trials) |
| Each anomaly_log row names the row that changed, and no other row or store total changed | `test_anomaly_log_truth.py` |
| One folder holds one chain, seed and realism source; a run that differs, or one into dates the manifest does not list, is refused | `test_manifest_provenance.py` |
| A failed write leaves no cut-off init file or manifest | `test_output_atomic.py` |
| One version source for the build and the manifest, equal to the newest release in the changelog | `test_version.py` |
| Calendar facts and fiscal consistency | `test_calendar.py` |
| Supported date range and refusal outside it | `test_supported_range.py` |
| Manifest counts match the files on disk; `--rebuild-manifest` recovers a lost or truncated manifest | `test_output_manifest.py`, `test_cmd_backfill.py` |
| CLI arguments and entry points | `test_cli_parser.py`, `test_cli_main.py`, `test_backfill_dates.py`, `test_date_resolver.py` |
| Reference output: every store-day, department-day and anomaly value for seeds 42 and 43, the dimension and promotion files, the tree hash | `test_reference_output.py` (slow), against `tests/expected/reference-8.json` |
| knot-shore's stores 1-8 give the reference values | `test_reference_output.py::test_live_chain_stores_1_to_8_match_the_reference_values` (slow) |
| A store has rows only while open; empty days are header-only; reports and manifest follow | `test_open_dates.py` |
| Chain and places files validate with clear errors; places never reach generation | `test_chain.py` |
| The shipped chains: 20 stores at the start, two openings a year, Missouri side, no house numbers | `test_shipped_chains.py` |
| `--chain`, the chain's seed, the chain's calendar, the folder guard | `test_cli_chain.py` |
| Generated chains follow the mix, size bounds and opening rule | `test_chain_generator.py` |
| Any store count: 8, 34 and 300 generated stores | `test_scale.py` (slow) |
| Profiles resolve through one registry; a chain-defined profile generates like a built-in | `test_profiles.py` |
| Promotion schedule rules | `test_promo_no_overlap.py` |
| Store report content | `test_reports.py` |

## Weak spots

- `test_calendar.py::test_day_of_week_num_range` and `test_anomaly_injection.py::test_anomaly_log_columns` are structural. The first is redundant with the day-name test; the second is a deliberate schema guard for an empty log.
- The reference values are compared after parsing and sorting, so they do not catch a change in row order alone; the tree hash in the same test does.
- Byte identity is checked within one environment. Across operating systems it rests on the LF test plus the fact that numpy and pandas produce the same values; it is not checked across numpy or pandas versions.

## For consumers of the output

The ETL, API and portal can treat this engine's CSVs as a stable fixture: pin a seed and a date range rather than tolerating drift. Exclude `manifest.json` from byte comparisons, since it records the time of the run.
