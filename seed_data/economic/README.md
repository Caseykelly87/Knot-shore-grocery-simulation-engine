# Bundled economic fixture

`economic_observations.parquet` is the offline data source for the Stage 2
realism layer. When `KNOT_SHORE_DB_URL` is unset, unreachable, or the
database is missing any of the eleven realism series, the realism layer
reads this file instead.

It holds real monthly observations from FRED (`UMCSENT`, `UNRATE`) and BLS
(average hourly earnings and eight food CPI indexes) from 2023-01 to
2026-04; consumer sentiment ends at 2026-03, and the BLS series have no
October 2025 observation. `scripts/refresh_economic_fixtures.py` rewrites
it, along with `metadata.json`, from the live APIs.

## Schema

| column        | type           | notes                                              |
|---------------|----------------|----------------------------------------------------|
| `series_id`   | string         | source-system identifier (e.g. `UMCSENT`)          |
| `series_name` | string         | realism-layer key (e.g. `SENTIMENT`)               |
| `date`        | datetime64[us] | observation date, first of the month               |
| `value`       | float64        | observation value                                  |
| `source`      | string         | `FRED` or `BLS`                                    |

The columns mirror the ETL pipeline's `raw.fact_economic_observations`
table, so the fixture path and the database path give the realism layer
frames of the same shape.

## Metadata

`metadata.json` is written by the refresh script: `last_updated`,
`is_placeholder` (false for real data), the list of `series`, `row_count`
and `date_range`. The engine records the SHA-256 of the parquet file in
`manifest.json` whenever it is the source, so a generated dataset can be
traced to the exact fixture that produced it.
