# Transformations (dbt)

All business logic lives in the dbt project in [`dbt_project/`](../dbt_project/). It runs on dbt Core 1.12 with the `dbt-postgres` adapter, inside the Airflow containers.

## Layers

```mermaid
flowchart LR
    yt[(raw.yellow_trips)] --> stg_yellow_trips
    tz[(raw.taxi_zones)] --> stg_taxi_zones
    stg_taxi_zones --> int_taxi_zones
    stg_yellow_trips --> int_trips_enriched
    int_taxi_zones --> int_trips_enriched
    int_taxi_zones --> dim_zones
    pt[/"seed: payment_types"/] --> dim_payment_types
    rc[/"seed: rate_codes"/] --> dim_rate_codes
    int_trips_enriched --> fct_trips
    fct_trips --> hourly_demand_by_zone
    fct_trips --> avg_tip_by_time_of_day
    fct_trips --> airport_trip_revenue
    dim_zones --> hourly_demand_by_zone
    dim_zones --> airport_trip_revenue
```

| Layer | Folder | Materialised as | Purpose |
|---|---|---|---|
| Staging | `models/staging/` | views, schema `staging` | One model per source table: rename, cast, clean and deduplicate. No joins. |
| Intermediate | `models/intermediate/` | views, schema `intermediate` | Logic shared by several marts: joins and derived columns |
| Marts | `models/marts/` | tables, schema `marts` | What Metabase reads: dimensions, the fact table and reporting tables |

Each folder has one YAML properties file (`_sources.yml`, `_staging.yml`, `_intermediate.yml`, `_marts.yml`) holding the descriptions and tests for its models. dbt reads every `.yml` file under `models/` whatever its name. The leading underscore only sorts the file to the top of the folder.

## Sources

[`_sources.yml`](../dbt_project/models/staging/_sources.yml) declares the `raw` schema's tables, so models refer to them with `{{ source('raw', 'yellow_trips') }}`. It also configures freshness on `yellow_trips`, using `loaded_at` (see [Data quality](data-quality.md#source-freshness)).

## Staging

### `stg_yellow_trips`

| Step | How |
|---|---|
| Rename | TLC names become clear snake_case: `tpep_pickup_datetime` → `pickup_at`, `pulocationid` → `pickup_location_id`, `fare_amount` stays `fare_amount`, and so on. |
| Cast | IDs to `integer`, money and distance to `numeric(14, 2)`, `store_and_fwd_flag` from `Y`/`N` to a boolean. |
| Source month | `source_month` is parsed from the file name (`yellow_tripdata_2024-01.parquet` → `2024-01-01`). It's used by the month check in the cleaning rules. |
| Clean | `where {{ valid_trip_filter() }}` applies the cleaning rules (see [Data quality](data-quality.md)). |
| Key | `trip_id` = `dbt_utils.generate_surrogate_key` over vendor, pickup and drop-off times, both zones, passengers, distance, payment type, fare and total. TLC publishes no trip ID. |
| Deduplicate | `select distinct on (trip_id) ... order by trip_id, loaded_at desc` keeps one row per trip, the most recently loaded. |

### `stg_taxi_zones`

Renames (`locationid` → `location_id`, `zone` → `zone_name`), trims whitespace, turns empty strings into nulls, and keeps one row per `location_id`.

## Intermediate

### `int_taxi_zones`

Adds `is_airport`: true when `service_zone` is `Airports` or `EWR`. Checked against the real lookup, that's exactly Newark (zone 1), JFK (132) and LaGuardia (138). The rule lives here once, so `dim_zones` and the trip models can't disagree on what counts as an airport.

### `int_trips_enriched`

One row per trip: every staging column plus the derived columns the marts need.

| Column(s) | Definition |
|---|---|
| `trip_duration_minutes` | Drop-off minus pickup, in minutes |
| `avg_speed_mph` | `trip_distance` divided by the duration in hours |
| `is_card_payment` | `payment_type_id = 1` |
| `tip_pct` | `tip_amount / fare_amount * 100`, **for card payments only**, null otherwise. Cash tips aren't recorded, so including them would make tipping look lower than it is. |
| `pickup_date`, `pickup_month`, `pickup_hour` | Pickup time attributes |
| `pickup_day_of_week`, `pickup_day_name`, `is_weekend` | ISO weekday (1 = Monday … 7 = Sunday), its name, and Saturday or Sunday |
| `is_airport_pickup`, `is_airport_dropoff`, `is_airport_trip` | From `int_taxi_zones`. Zones missing from the lookup count as non-airport. |
| `airport_location_id` | The single airport a trip is credited to. If both ends are airports (JFK to LaGuardia), the pickup airport wins, so each trip counts once in airport revenue. |

## Marts

### Dimensions

| Model | Built from | Key |
|---|---|---|
| `dim_zones` | `int_taxi_zones` | `location_id` |
| `dim_payment_types` | seed [`payment_types.csv`](../dbt_project/seeds/payment_types.csv) | `payment_type_id` |
| `dim_rate_codes` | seed [`rate_codes.csv`](../dbt_project/seeds/rate_codes.csv) | `rate_code_id` |

The seeds are small lookup CSVs copied from the TLC data dictionary. [`_seeds.yml`](../dbt_project/seeds/_seeds.yml) sets their column types, so the IDs load as integers and join cleanly to the fact table.

### `fct_trips` (incremental)

One row per cleaned trip, built from `int_trips_enriched`.

```sql
config(
    materialized='incremental',
    unique_key='trip_id',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    indexes=[pickup_date, pickup_location_id, airport_location_id]
)
...
{% if is_incremental() %}
where loaded_at >= (select max(loaded_at) from {{ this }})
{% endif %}
```

- **First run, or `--full-refresh`:** builds the whole table from every trip.
- **Later runs:** process only rows loaded since the last run. `>=` rather than `>` deliberately reprocesses the latest batch. That's safe because `delete+insert` on `trip_id` replaces rows instead of duplicating them.
- **New columns** in the source flow through without a full refresh (`append_new_columns`).
- **Indexes** on the columns the reporting tables filter and group by.

**Measured:** the first full build produced 6,029,917 rows from the two loaded months. That's exactly the number of rows that pass the cleaning rules, so no duplicates were dropped.

### Reporting tables

| Model | Grain | Built from | Main measures |
|---|---|---|---|
| `hourly_demand_by_zone` | pickup zone × date × hour | `fct_trips`, `dim_zones` | trips, passengers, average distance and fare, fare and total revenue |
| `avg_tip_by_time_of_day` | weekday × hour | `fct_trips` (card trips only) | average, median and weighted tip % |
| `airport_trip_revenue` | airport × month | `fct_trips`, `dim_zones` | trips from and to the airport, average distance and fare, revenue |

`avg_tip_by_time_of_day` reports three tip measures, because they answer different questions:

- **Average** of the per-trip percentages: what a typical trip looks like.
- **Median:** the same, but resistant to outliers such as a large tip on a tiny fare.
- **Weighted:** total tips divided by total fares, which is what drivers actually earn.

## Macros

| Macro | Purpose |
|---|---|
| [`valid_trip_filter`](../dbt_project/macros/valid_trip_filter.sql) | The cleaning rules, written once as a `WHERE` condition. The bounds come from the `max_trip_distance_miles` and `max_trip_duration_minutes` variables. |
| [`generate_schema_name`](../dbt_project/macros/generate_schema_name.sql) | Uses custom schema names as-is (`staging`, not `analytics_staging`) |

## Running dbt

Run it inside the Airflow container, where dbt is installed and the connection settings are set:

```bash
docker compose exec -w /opt/project/dbt_project airflow-scheduler dbt build
docker compose exec -w /opt/project/dbt_project airflow-scheduler dbt build --full-refresh   # rebuild fct_trips
docker compose exec -w /opt/project/dbt_project airflow-scheduler dbt build --select marts   # one layer
```

On Git Bash for Windows, prefix these with `MSYS_NO_PATHCONV=1` (see [Operations](operations.md#git-bash-rewrites-container-paths)).

## Known limitations

- **Tests through views are slow.** Staging and intermediate are views, so every test on them re-runs the hashing and deduplication over all raw rows. A full `dbt build` on two months takes about 41 minutes, mostly in those tests. The spec allows making staging a table "if performance requires it".
- **Incremental runs still read all of raw.** Postgres must finish the staging view's `distinct on` over every raw row before it can apply `fct_trips`'s `loaded_at` filter.
- **Old rows can linger in `fct_trips`.** If a reloaded month no longer contains a trip, or a tightened cleaning rule now rejects it, its old row stays, because `delete+insert` only replaces trip IDs present in the new batch. `assert_fct_trips_matches_staging` catches this, and `--full-refresh` fixes it.
