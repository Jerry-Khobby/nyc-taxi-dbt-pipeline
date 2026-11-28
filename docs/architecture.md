# Architecture

## Data flow

```mermaid
flowchart LR
    TLC["NYC TLC<br/>Parquet per month<br/>zone lookup CSV"]
    subgraph Airflow
        I["ingest_yellow_trips"]
        Z["load_zone_lookup"]
    end
    subgraph PostgreSQL["PostgreSQL: warehouse database"]
        RAW[("raw")]
        STG[("staging")]
        INT[("intermediate")]
        MART[("marts tables")]
    end
    MB["Metabase"]

    TLC --> I & Z --> RAW
    RAW -- dbt --> STG -- dbt --> INT -- dbt --> MART --> MB
    I -. "dbt build after each load" .-> STG
```

1. **Extract and load.** Airflow downloads a month of trips (or the zone lookup), checks it, and loads it into the `raw` schema unchanged.
2. **Transform.** After each trip load, the same DAG runs `dbt build`. dbt cleans the raw data in staging, adds shared logic in intermediate, and builds dimensions, the fact table and reporting tables in marts. It tests each layer as it goes.
3. **Serve.** Metabase reads the marts tables.

## Who does what

| Layer | Tool | Responsibility | Not allowed |
|---|---|---|---|
| Extract and load | Airflow + Python ([`ingestion/loaders.py`](../ingestion/loaders.py)) | Download, check the file's shape, load as-is, record row counts | Cleaning, filtering, renaming or business rules |
| Transform | dbt ([`dbt_project/`](../dbt_project/)) | Every cleaning rule, derived metric and model | Talking to TLC or managing files |
| Serve | Metabase | Dashboards | Reading anything except the marts |

This split means a cleaning rule can be changed and the history rebuilt (`dbt build --full-refresh`) without downloading anything again. The raw layer always holds exactly what TLC published.

## Schemas in the warehouse

| Schema | Written by | Contents |
|---|---|---|
| `raw` | Ingestion | `yellow_trips`, `taxi_zones`, `ingestion_log` |
| `staging` | dbt | `stg_yellow_trips`, `stg_taxi_zones` (views) |
| `intermediate` | dbt | `int_taxi_zones`, `int_trips_enriched` (views) |
| `marts` | dbt | Dimensions, `fct_trips` and reporting tables (tables). The only schema Metabase can see. |
| `analytics` | dbt | Seeds (`payment_types`, `rate_codes`): dbt's default target schema |

dbt's default would be to prefix custom schemas with the target schema (`analytics_staging`). The [`generate_schema_name`](../dbt_project/macros/generate_schema_name.sql) macro uses each custom name as-is instead.

The schema for each layer is set with `+schema` in [`dbt_project.yml`](../dbt_project/dbt_project.yml). Seeds have no custom schema, so they land in the profile's target schema, `analytics`. They're inputs to the dimensions, not something the dashboard reads.

## Key design decisions

| Decision | Why |
|---|---|
| **ELT, not ETL.** Load raw data first, transform in the warehouse. | Cleaning rules live in versioned SQL that can be tested, and changing one doesn't mean re-ingesting. |
| **One Postgres instance with three databases** (warehouse, `airflow`, `metabase`), each with its own user. | One container to run, but the application metadata is kept apart from the analytics data. |
| **Airflow LocalExecutor** instead of Celery. | A single machine processes one month at a time, so Redis and Celery workers would only add moving parts. |
| **dbt runs inside the Airflow image**, in its own virtual environment. | No extra container, and Airflow can call `dbt` directly. The separate environment stops dbt's dependency pins clashing with Airflow's. |
| **Load with Postgres `COPY`, streamed in batches.** | About 3M rows a month load in about 5 minutes, without ever holding a whole month in memory. |
| **Delete-then-insert per month, in one transaction.** | Re-running a month is always safe, and a failed load leaves the previous data in place. |
| **Incremental `fct_trips` keyed on `trip_id`.** | New months are added without rebuilding history, and running dbt twice can't duplicate trips. |
| **Shared rules defined once** (`valid_trip_filter` macro, `is_airport` in `int_taxi_zones`). | Every model that needs a rule uses the same definition, so two models can't disagree on the rule. |
