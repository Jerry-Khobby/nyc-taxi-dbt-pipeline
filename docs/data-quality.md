# Data quality

Quality is enforced at three points:

- **At ingestion:** the file is checked before loading, and row counts are checked after it.
- **In staging:** the cleaning rules filter out invalid trips.
- **Across all dbt layers:** tests run on every `dbt build`.

## Cleaning rules

The rules are written once in the [`valid_trip_filter`](../dbt_project/macros/valid_trip_filter.sql) macro and applied in `stg_yellow_trips`. A trip is kept only if it passes every rule:

| Rule | Kept when | Bound |
|---|---|---|
| Positive fare | `fare_amount > 0` | — |
| Positive distance | `trip_distance > 0` | — |
| Plausible distance | `trip_distance < max_trip_distance_miles` | 100 miles |
| Drop-off after pickup | `dropoff_at > pickup_at` | — |
| Plausible duration | trip lasts under `max_trip_duration_minutes` | 180 minutes |
| Correct month | pickup falls inside the month of its source file | — |

The two bounds are dbt variables in `dbt_project.yml`, so they can be changed for a single run:

```bash
dbt build --vars '{max_trip_distance_miles: 50}' --full-refresh
```

### Rows removed by each rule

Measured on the two loaded months, using the same conditions as the macro:

| Rule failed | 2024-01 | 2026-08 | Total |
|---|---:|---:|---:|
| Fare not positive | 38,341 | 17,249 | 55,590 |
| Distance not positive | 60,371 | 119,059 | 179,430 |
| Distance 100 miles or more | 59 | 135 | 194 |
| Drop-off not after pickup | 870 | 43,185 | 44,055 |
| Duration 180 minutes or more | 1,983 | 873 | 2,856 |
| Pickup outside the file's month | 18 | 15 | 33 |
| **Raw rows** | **2,964,624** | **3,336,716** | **6,301,340** |
| **Kept** | **2,867,591** | **3,162,326** | **6,029,917** |
| **Removed** | **97,033 (3.3%)** | **174,390 (5.2%)** | **271,423 (4.3%)** |

A trip can fail several rules, so the per-rule counts add up to more than the total removed.

**What stands out:**

- **Zero-distance trips** are the biggest single cause, and they doubled between the two months.
- **Drop-off not after pickup** jumped from 870 to 43,185. A jump that large suggests something changed in how the timestamps were recorded, and it's worth investigating before loading more 2026 months.
- **The month check** removes almost nothing, but it guards against files that contain a few stray trips from other months.

## Other source issues

| Issue | Handling | Where |
|---|---|---|
| Null `passenger_count` | Kept as null, never imputed. Sums of passengers skip nulls. | `stg_yellow_trips` |
| Cash tips aren't recorded | `tip_pct` is calculated for card payments only and is null otherwise. The tip reporting table uses card trips only. | `int_trips_enriched`, `avg_tip_by_time_of_day` |
| No trip ID in the source | Surrogate `trip_id` hashed from the trip's identifying columns | `stg_yellow_trips` |
| Duplicate rows | Deduplicated on `trip_id`, keeping the latest load (none found in the two loaded months) | `stg_yellow_trips` |
| Column names change between months | Lowercased on load; new columns added automatically | `ingestion/loaders.py` |
| Columns missing from older files | Left null (for example `cbd_congestion_fee` before 2025) | raw and staging |
| Zone IDs 264 and 265 ("Unknown" / "Outside of NYC") | Kept. They're real lookup entries. | `stg_taxi_zones` |

## Checks at ingestion

Before dbt sees the data:

- **File checks:** the file must be readable Parquet, contain the 10 columns the models depend on, and have at least one row. The zone CSV must have exactly the expected header.
- **Row counts:** the loaded count must equal the file's row count, or the load rolls back.
- **Audit log:** every completed load is recorded in `raw.ingestion_log` (file, target table, rows deleted, rows loaded, time).

## Tests

A full `dbt build` runs 57 tests, and all of them currently pass.

| Kind | Examples |
|---|---|
| `unique` / `not_null` | every primary key (`trip_id`, `location_id`, `payment_type_id`, `rate_code_id`) and required columns such as pickup and drop-off times |
| `relationships` | trip pickup and drop-off zones → zones; `fct_trips` payment type and rate code → their dimensions; `airport_location_id` → zones |
| `accepted_values` | payment type codes 0–6; rate codes 1–6 and 99; airport IDs 1, 132, 138 |
| `dbt_utils.accepted_range` | fare above 0; distance between 0 and the bound; duration under the bound; hour 0–23; weekday 1–7; tip % 0–100; trip counts above 0 |
| `dbt_utils.expression_is_true` | tip % is null unless the payment is by card; `airport_location_id` is set exactly when `is_airport_trip` is true |
| `dbt_utils.unique_combination_of_columns` | the grain of each reporting table (zone × date × hour, weekday × hour, airport × month) |
| Singular | [`assert_fct_trips_matches_staging`](../dbt_project/tests/assert_fct_trips_matches_staging.sql): `fct_trips` holds exactly as many trips as staging. [`assert_dropoff_not_before_pickup`](../dbt_project/tests/assert_dropoff_not_before_pickup.sql): no trip in `fct_trips` ends before it starts. [`assert_tip_pct_null_unless_card`](../dbt_project/tests/assert_tip_pct_null_unless_card.sql): `tip_pct` is null on every non-card trip in `fct_trips`. |

**Severity:** some tests are set to `warn` instead of failing the build, because a breach is worth seeing but shouldn't stop the pipeline:

- the code checks: payment type and rate code values in staging, and airport IDs in `airport_trip_revenue`
- every relationship test from trips to zones, payment types and rate codes, so an unknown code or zone ID is reported without blocking the load
- the tip % range on `avg_tip_by_time_of_day`

Primary keys, required columns and the core business rules all fail the build.

## Source freshness

`raw.yellow_trips` is checked on `loaded_at`. Loads are monthly, so it warns after 35 days without a load and errors after 45. Run the check with:

```bash
dbt source freshness
```
