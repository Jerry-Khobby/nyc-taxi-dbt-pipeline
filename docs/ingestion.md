# Ingestion

Ingestion is the extract-and-load half of the pipeline. Two Airflow DAGs in [`airflow/dags/`](../airflow/dags/) call shared functions in [`ingestion/loaders.py`](../ingestion/loaders.py). The loader module doesn't import Airflow, so it can be tested or reused on its own.

## `ingest_yellow_trips`

```mermaid
flowchart LR
    A[resolve_month] --> B[download] --> C[validate] --> D[load] --> E[dbt_build]
```

| Task | What it does |
|---|---|
| `resolve_month` | Uses the `year_month` setting if given. Otherwise it picks the month three months before the run date, because TLC publishes each month with a delay of about two months. |
| `download` | Streams the Parquet file to `data/raw/` in 1 MB chunks. It writes to a `.part` file and renames it only once complete, so a dropped connection never leaves a half-written file that looks finished. |
| `validate` | Opens the file with PyArrow and checks that it reads, has the 10 columns the models need, and has at least one row. It returns the row count. |
| `load` | Loads the file into `raw.yellow_trips` (see [Loading](#loading)) and checks the loaded count against the file's count. |
| `dbt_build` | Runs `dbt deps && dbt build` in the dbt project. It's skipped when `run_dbt` is false. |

**Settings** (Trigger DAG w/ config):

| Setting | Default | Meaning |
|---|---|---|
| `year_month` | empty | Month to load as `YYYY-MM`. Empty means three months before the run date. |
| `run_dbt` | `true` | Run `dbt build` after the load. Turn it off when loading several months in a row. |

**Schedule:** 06:00 UTC on the 1st of each month, with `catchup=False` and `max_active_runs=1`, so two loads never run at the same time.

## `load_zone_lookup`

`download → validate → load`, on demand only. It downloads `taxi_zone_lookup.csv`, checks that the header is exactly `LocationID, Borough, Zone, service_zone`, then truncates `raw.taxi_zones` and reloads it in a single transaction.

## Loading

`load_trip_file` does the following, all inside **one database transaction**:

1. Creates the `raw` schema, the tables and the indexes if they don't exist yet.
2. Adds any column in the file that the table doesn't have yet (see [Schema drift](#schema-drift)).
3. Deletes the month's existing rows, matched on `source_file`.
4. Streams the file in batches of 100,000 rows. Each batch is converted to CSV in memory with PyArrow and sent with Postgres `COPY`, the fastest way to bulk-load Postgres.
5. Checks that the rows loaded equal the file's row count. If not, it raises an error, and the whole transaction rolls back, delete included.
6. Writes a row to `raw.ingestion_log` with the rows deleted and loaded.

Because the delete and insert are one transaction:

- **Re-running a month is always safe.** It replaces the month instead of adding to it.
- **A failure part-way changes nothing.** The previous data stays in place.

Both were verified: loading 2024-01 a second time logged `rows_deleted = 2964624, rows_loaded = 2964624`, and the month's total didn't change.

**Raw table rules:**

- Data is stored as published. The one change is that **column names are lowercased**, because TLC spells some names differently between months (`Airport_fee` and `airport_fee`).
- Numeric types are kept loose: `double precision` for amounts and counts, `bigint` for IDs. TLC switches some columns between integer and float, and staging does the real casting.
- Each row gets `source_file` (which monthly file it came from) and `loaded_at` (the transaction time, the same for every row in a load).
- There are indexes on `tpep_pickup_datetime`, `pulocationid`, `dolocationid` and `source_file`. The last one makes the per-month delete fast.

## Schema drift

TLC adds and renames columns over time. The loader handles this without code changes:

- **Renamed by case only:** lowercasing maps `Airport_fee` and `airport_fee` to the same column.
- **New columns:** any file column the table doesn't have is added with `ALTER TABLE ... ADD COLUMN`, with its type taken from the Parquet schema. This happened for real: 2026 files contain a new `request_source` column, which was added automatically and logged as a warning.
- **Missing columns:** columns absent from a file, such as `cbd_congestion_fee` in files before 2025, are left null.

## Failure handling

| Situation | Behaviour |
|---|---|
| Month not published yet | The TLC CDN answers 403 for missing files, which the loader treats as "not published". The task fails at once with a clear message. Retrying wouldn't help. |
| Network error or server error | Retried 3 times with exponential backoff (2 minutes, rising to at most 30). |
| Empty download | The CDN occasionally answers with an empty body. It's treated as a failed download and retried like a network error. Found while setting up CI. |
| Corrupt file or missing columns | Fails at once in `validate`, without retrying. |
| Row count mismatch | The load rolls back and the task fails. |
| A dbt test fails | `dbt_build` fails with no retries, because a failing test would fail the same way again. Its time limit is 2 hours. |

## Measured on real data

| Month | Rows | Load time |
|---|---|---|
| 2024-01 | 2,964,624 | about 5 minutes |
| 2026-08 | 3,336,716 | about 4.5 minutes |
| Zone lookup | 265 | seconds |
