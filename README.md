# Manitoba Water Data

This Rust program collects near-real-time water level and discharge readings
for Manitoba from Environment and Climate Change Canada (ECCC). Manitoba is a
useful focus because its rivers, lakes, floods, and varied station reporting
patterns make a small but realistic data pipeline.

The source is ECCC's Hydrometric Data - Real-time API. It contains the most
recent 30 days of readings and is not an official emergency warning service.

## How it works

```text
ECCC API
   |
   +--> unchanged JSON in data/raw
   |
   v
parse --> validate --> remove duplicates --> Parquet by observation date
                                                |
                                                v
                                          DuckDB queries

state.json --> next run starts 15 minutes before the saved watermark
```

One run follows every API pagination link. Raw JSON is saved before parsing,
so a bad response remains available for debugging. The state file is replaced
only after every page finishes successfully.

## Run it

Run once:

```sh
cargo run --release
```

Run repeatedly, once every five minutes:

```sh
POLL_INTERVAL_SECONDS=300 cargo run --release
```

Without `POLL_INTERVAL_SECONDS`, the program exits after one collection. If
`data/state.json` is missing, the first run downloads the full history offered
by the API. Later runs use the saved timestamp with a 15-minute overlap.

Logs are JSON, one event per line. Set `RUST_LOG` to change the log level:

```sh
RUST_LOG=debug cargo run --release
```

## Data model

| Field                   | Meaning                                           |
| ----------------------- | ------------------------------------------------- |
| `observation_id`        | ECCC observation identifier and deduplication key |
| `station_number`        | ECCC station number                               |
| `station_name`          | Station name                                      |
| `province`              | Province code; processed rows must be `MB`        |
| `observed_at`           | Observation time in UTC                           |
| `observed_at_local`     | Source local time with its UTC offset             |
| `water_level`           | Water level, or null when unavailable             |
| `discharge`             | Water flow, or null when unavailable              |
| `longitude`, `latitude` | Station coordinates                               |
| `collected_at`          | Time this program received the API page           |

Water level and discharge are independent. A station may report either, both,
or neither, so null values are kept.

## Validation and duplicates

Processed observations must have an identifier, station number, station name,
Manitoba province code, valid coordinates, finite measurements, and a timestamp
that is not more than 15 minutes in the future.

Before writing a date partition, the program reads its existing
`observation_id` values. This removes duplicates within the current response
and across earlier runs. Overlapping requests are therefore safe.

## Files

Raw responses keep the exact bytes returned by ECCC:

```text
data/raw/ingestion_date=2026-07-31/hour=18/hydrometric-...json
```

Processed rows are grouped by observation date:

```text
data/processed/observations/year=2026/month=07/day=31/part-...parquet
```

`data/state.json` records the last successful collection, latest processed
observation, last HTTP status, final page number, and state update time. Raw,
processed, and state files are ignored by Git.

## Query with DuckDB

Run any saved query from the project root:

```sh
duckdb -c ".read analytics/sql/station_summary.sql"
duckdb -c ".read analytics/sql/latest_observation.sql"
duckdb -c ".read analytics/sql/missing_measurements.sql"
duckdb -c ".read analytics/sql/reporting_frequency.sql"
duckdb -c ".read analytics/sql/water_level_changes.sql"
duckdb -c ".read analytics/sql/stale_observations.sql"
```

Example results from the local dataset on July 31, 2026:

| Observations | Stations | Latest observation   |
| -----------: | -------: | -------------------- |
|      272,555 |      253 | 2026-07-31 13:45 UTC |

These numbers change as new data is collected.

## Reliability

Requests have connection and total timeouts. Network errors, HTTP `429`, and
server errors are retried twice. A numeric `Retry-After` header is respected up
to 60 seconds. Other client errors are returned immediately.

Raw files use collision-safe names and cannot overwrite earlier responses.
Parquet files are written to a temporary file and renamed after the writer
closes. If any request, parse, or file write fails, the watermark is not moved.
A polling process logs the failure, waits for the configured interval, and
tries the same window again.

## Check it

```sh
cargo fmt --check
cargo test
cargo clippy -- -D warnings
```

Tests use a saved multi-station response and local mock HTTP servers. They do
not call ECCC. They cover parsing, timestamps, nullable and missing values,
coordinates, validation, pagination links, raw storage, Parquet partitions,
same-run and cross-run deduplication, state replacement, retries, and permanent
HTTP failures.
