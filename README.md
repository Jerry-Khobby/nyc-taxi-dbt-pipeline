# NYC Taxi Analytics Pipeline

[![dbt CI](https://github.com/Jerry-Khobby/nyc-taxi-dbt-pipeline/actions/workflows/dbt-ci.yml/badge.svg)](https://github.com/Jerry-Khobby/nyc-taxi-dbt-pipeline/actions/workflows/dbt-ci.yml)

An end-to-end ELT pipeline built on real NYC yellow taxi trip data. Apache Airflow downloads the monthly Parquet files and loads them into PostgreSQL. dbt cleans and models the raw data into tested dimensions, an incremental fact table and reporting tables. Metabase sits on top for dashboards.

Everything runs locally with Docker Compose.

**Short on time?** The [project overview (PDF)](docs/project-overview.pdf) covers the business questions this project answers, the answers, and how it all works.

> **Status:** Ingestion, all dbt layers and the Metabase dashboard are built. A full `dbt build` passes all its tests. See the [Findings](#findings).

---

## Business questions

The project plays the role of an analytics engineer at a transport analytics company. The pipeline answers:

- When and where is taxi demand highest?
- Which zones and routes generate the most trips?
- How much revenue comes from airport trips?
- How do tip percentages vary by hour, day and trip type?
- How do fares, distances and speeds change month to month?

---

## Architecture

```mermaid
flowchart TD
    TLC["NYC TLC<br/>monthly Parquet + zone CSV"]
    subgraph Airflow
        DAG1["ingest_yellow_trips<br/>download → validate → load → dbt_build"]
        DAG2["load_zone_lookup<br/>download → validate → load"]
    end
    subgraph PostgreSQL
        RAW["raw<br/>yellow_trips · taxi_zones · ingestion_log"]
        STG["staging (views)"]
        INT["intermediate (views)"]
        MART["marts (tables)<br/>dimensions · fct_trips · reporting"]
    end
    MB["Metabase"]

    TLC --> DAG1 & DAG2
    DAG1 & DAG2 --> RAW
    RAW --> STG --> INT --> MART
    DAG1 -. "runs dbt build" .-> STG
    MART --> MB
```

| Layer | Tool | Responsibility |
|---|---|---|
| Extract and load | Airflow + Python | Download the files and load them into `raw` as-is |
| Transform | dbt | All cleaning rules and business logic |
| Serve | Metabase | Dashboards, reading only from the marts |

---

## Tech stack

| Component | Tool |
|---|---|
| Orchestration | Apache Airflow 3.3 (LocalExecutor) |
| Warehouse | PostgreSQL 17 |
| Transformation | dbt Core 1.12 with `dbt-postgres` |
| dbt packages | `dbt_utils` |
| Ingestion | Python: `pyarrow`, `psycopg`, `requests` |
| BI | Metabase |
| Infrastructure | Docker and Docker Compose |

---

## Getting started

**Prerequisites:** Docker Desktop (or Docker Engine with Compose v2), with at least 4 GB of memory and about 10 GB of free disk.

1. **Clone the repo and create your `.env`:**

   ```bash
   git clone https://github.com/Jerry-Khobby/nyc-taxi-dbt-pipeline.git
   cd nyc-taxi-dbt-pipeline
   cp .env.example .env
   ```

2. **Fill in `.env`.** Replace every `change_me`. Use only letters, digits and underscores, because the values are embedded in connection strings. Generate the two Airflow secrets with:

   ```bash
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"   # AIRFLOW_FERNET_KEY
   python -c "import secrets; print(secrets.token_urlsafe(32))"                                # AIRFLOW_JWT_SECRET
   ```

   On Linux, also set `AIRFLOW_UID` to the output of `id -u`.

3. **Create `dbt_project/profiles.yml`.** It's git-ignored. It only needs to read the connection from environment variables, which Docker Compose already passes into the Airflow containers:

   ```yaml
   nyc_taxi:
     target: dev
     outputs:
       dev:
         type: postgres
         host: "{{ env_var('WAREHOUSE_HOST', 'localhost') }}"
         port: "{{ env_var('WAREHOUSE_PORT', '5432') | as_number }}"
         dbname: "{{ env_var('WAREHOUSE_DB') }}"
         user: "{{ env_var('WAREHOUSE_USER') }}"
         password: "{{ env_var('WAREHOUSE_PASSWORD') }}"
         schema: analytics
         threads: 4
   ```

4. **Start the stack.** The first build takes a few minutes:

   ```bash
   docker compose up -d --build
   ```

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Metabase | http://localhost:3000 | `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` from `.env` (created by the dashboard setup, step 4 below) |
| PostgreSQL | `localhost:5432` | `WAREHOUSE_USER` / `WAREHOUSE_PASSWORD`, database `WAREHOUSE_DB` |

---

## Running the pipeline

1. **Load the zone lookup once.** In the Airflow UI, unpause and trigger `load_zone_lookup`.
2. **Load a month of trips.** Trigger `ingest_yellow_trips` with a config such as:

   ```json
   {"year_month": "2024-01", "run_dbt": true}
   ```

   The DAG downloads the month, checks it, loads it into `raw.yellow_trips` and then runs `dbt build`.

3. **Loading several months:** set `"run_dbt": false` on all but the last one, so dbt runs once at the end.
4. **Build the dashboard** once the marts exist:

   ```bash
   docker compose run --rm metabase-setup
   ```

   This creates the Metabase admin user, connects the warehouse (marts schema only) and builds the **NYC Yellow Taxi Overview** dashboard. It prints the dashboard's URL. Re-running it rebuilds the dashboard. See [docs/dashboard.md](docs/dashboard.md).

**What the DAG guarantees:**

- **Re-runs are safe.** Re-loading a month deletes that month's rows and inserts the new ones in a single transaction. If the load fails part-way, the previous data stays in place.
- **Row counts are checked.** If the rows loaded don't match the file's row count, the load is rolled back. Every load is recorded in `raw.ingestion_log`.
- **Months not published yet fail straight away**, with a clear message instead of retrying. TLC publishes each month about two months late. Scheduled runs (06:00 UTC on the 1st) therefore load the month three months back.
- **New columns are added automatically.** If TLC adds a column, the loader adds it to the raw table (for example, `request_source` appeared in 2026 files).

**Running dbt by hand**, inside the Airflow container:

```bash
docker compose exec -w /opt/project/dbt_project airflow-scheduler dbt build
```

---

## Data sources

| Source | Format | Link |
|---|---|---|
| Yellow taxi trip records | One Parquet file per month | [TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) · [data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) |
| Taxi zone lookup | CSV, 265 zones | Same page, under "Taxi Zone Maps and Lookup Tables" |

The raw layer is loaded as-is. The only change is that column names are lowercased, because TLC spells some of them differently between months (`Airport_fee` in some files, `airport_fee` in others).

---

## dbt models

```mermaid
flowchart LR
    yt[(raw.yellow_trips)] --> stg_yellow_trips
    tz[(raw.taxi_zones)] --> stg_taxi_zones
    stg_taxi_zones --> int_taxi_zones
    stg_yellow_trips --> int_trips_enriched
    int_taxi_zones --> int_trips_enriched
    int_taxi_zones --> dim_zones
    payment_types[/"seed: payment_types"/] --> dim_payment_types
    rate_codes[/"seed: rate_codes"/] --> dim_rate_codes
    int_trips_enriched --> fct_trips
    fct_trips --> hourly_demand_by_zone
    fct_trips --> avg_tip_by_time_of_day
    fct_trips --> airport_trip_revenue
    dim_zones --> hourly_demand_by_zone
    dim_zones --> airport_trip_revenue
```

| Model | Layer | Grain | Description |
|---|---|---|---|
| `stg_yellow_trips` | Staging (view) | One row per trip | Renamed, cast, cleaned with `valid_trip_filter`, given a surrogate `trip_id` and deduplicated |
| `stg_taxi_zones` | Staging (view) | One row per zone | Renamed and trimmed |
| `int_taxi_zones` | Intermediate (view) | One row per zone | Adds the shared `is_airport` flag (Newark, JFK, LaGuardia) |
| `int_trips_enriched` | Intermediate (view) | One row per trip | Adds duration, speed, tip %, pickup time attributes and airport flags |
| `dim_zones` | Mart | One row per zone | Borough, zone name, service zone, `is_airport` |
| `dim_payment_types` | Mart | One row per code | Readable payment labels, from a seed |
| `dim_rate_codes` | Mart | One row per code | Readable rate code labels, from a seed |
| `fct_trips` | Mart (incremental) | One row per trip | The fact table. Processes only newly loaded rows on each run |
| `hourly_demand_by_zone` | Mart | Zone × date × hour | Trips, passengers and revenue |
| `avg_tip_by_time_of_day` | Mart | Weekday × hour | Average, median and weighted tip %, card payments only |
| `airport_trip_revenue` | Mart | Airport × month | Trips to and from each airport, with fares and revenue |

`fct_trips` is incremental on `loaded_at`, with `unique_key = trip_id`, so re-running dbt never duplicates trips. Run `dbt build --full-refresh` to rebuild it from scratch, for example after changing a cleaning rule.

---

## Findings

From the two months loaded so far: **January 2024** and **August 2026**, 6.03 million cleaned trips and $173.7M of revenue. The two months are 2.5 years and two seasons apart, so differences between them mix the long-term trend with seasonal effects. More months are needed to separate the two.

### When and where is demand highest?

- **The evening rush is the peak.** 18:00 is the busiest hour, averaging 6,622 pickups a day, followed by 17:00 (6,410). The quietest hours are 04:00–05:00, with about 750 an hour, nine times fewer than the peak.
- **Thursday and Saturday are the busiest days**, with about 108,000 trips each. Monday is the quietest, with 82,900, 23% fewer.
- **Manhattan dominates.** It has 88.2% of all pickups. Queens is second with 9.3%, almost all of it from the airports. Brooklyn and the Bronx together account for 2.3%.

### Which zones and routes generate the most trips?

- **JFK Airport is the single busiest pickup zone** (284,904 pickups). Midtown Center (270,715) and Upper East Side South (262,575) are close behind.
- **The top routes are short trips within the Upper East Side.** The busiest is Upper East Side South to Upper East Side North (36,135 trips), followed by the reverse (31,309). The next two are trips that start and end in the same zone.

### How much revenue comes from airport trips?

- **Airport trips are 9.5% of trips but 25.2% of revenue.** An airport trip averages $76.29, more than three times the $23.83 of other trips.
- **JFK earns the most** ($26.7M), then LaGuardia ($15.5M), then Newark ($1.5M).
- **Direction differs by airport.** 86% of JFK trips and 75% of LaGuardia trips start at the airport. Newark trips almost all go *to* the airport (1.4% start there), as NYC yellow cabs rarely pick up in New Jersey.

### How do tips vary? (card payments only)

- **Card is the norm.** 71.2% of trips are paid by card. Only 6.8% of card trips leave no tip at all.
- **Tips peak in the evening.** Measured as total tips divided by total fares, tipping is highest at 18:00 (24.0%) and lowest in the early morning, around 18.5% at 05:00.
- **The simple average is misleading.** It peaks at 03:00 (36.0%), because a few very large tips on very small fares inflate it. The median and the weighted measure don't show that peak.
- **Thursday is the most generous day** (27.7% average). The other days range from 24.4% (Sunday) to 25.8%.
- **Airport trips tip less as a share of the fare**: a median of 23.1% against 26.8% for other trips. The fares are much larger, so the tips are still bigger in dollars.

### How do fares, distances and speeds change?

| | Jan 2024 | Aug 2026 | Change |
|---|---:|---:|---:|
| Trips | 2,867,591 | 3,162,326 | +10.3% |
| Average fare | $18.49 | $21.12 | +14.2% |
| Average total paid | $27.34 | $30.15 | +10.3% |
| Average distance | 3.29 mi | 3.72 mi | +13.1% |
| Average duration | 15.0 min | 17.2 min | +14.7% |
| Median speed | 9.7 mph | 9.8 mph | flat |

- **Trips got longer, and fares rose with them.** Average distance and fare both rose by 13–14%, so the price per mile barely changed.
- **Traffic speed didn't change.** The median speed stayed under 10 mph in both months.
- **The total paid rose less than the fare.** That points to a smaller share of surcharges and tips in 2026.

---

## Data quality

### Cleaning rules

Defined once in the [`valid_trip_filter`](dbt_project/macros/valid_trip_filter.sql) macro and applied in `stg_yellow_trips`. The bounds are dbt variables in `dbt_project.yml`.

| Rule | A trip is kept when |
|---|---|
| Positive fare | `fare_amount > 0` |
| Plausible distance | `trip_distance > 0` and below `max_trip_distance_miles` (default 100) |
| Valid duration | drop-off is after pickup, and the trip lasts under `max_trip_duration_minutes` (default 180) |
| Correct month | pickup falls inside the month of the file the row came from |

The number of rows each rule removes will be added here once it's been measured on the loaded months.

### Other source issues

| Issue | Handling |
|---|---|
| Null `passenger_count` | Kept as null, not imputed |
| Cash tips are not recorded | Tip % is only calculated for card payments, and is null otherwise |
| No unique trip ID in the source | Surrogate `trip_id` generated from the trip's identifying columns |
| Exact duplicate rows | Deduplicated on `trip_id` |
| Column names change between months | Lowercased on load; new columns added automatically |

### Tests

- **Generic:** `unique` and `not_null` on every key, `relationships` from trips to zones, payment types and rate codes, and `accepted_values` on payment and rate codes.
- **`dbt_utils`:** value ranges (fare, distance, duration, hour, weekday), expression checks (tip % only on card payments, airport flags consistent) and unique combinations on the reporting tables.
- **Singular:** [`assert_fct_trips_matches_staging`](dbt_project/tests/assert_fct_trips_matches_staging.sql) checks that `fct_trips` holds exactly the trips in staging.
- **Source freshness:** `raw.yellow_trips` warns after 35 days without a load and errors after 45.

---

## Repository structure

```
nyc-taxi-dbt-pipeline/
├── docker-compose.yml        # Postgres, Airflow, Metabase
├── .env.example              # every setting the stack needs
├── airflow/
│   ├── Dockerfile            # Airflow image with pyarrow and dbt
│   └── dags/                 # ingest_yellow_trips, load_zone_lookup
├── ingestion/
│   └── loaders.py            # download, validate and load functions
├── .github/workflows/
│   └── dbt-ci.yml            # CI: dbt build on a sample of real data
├── ci/                       # CI sample loader, profile and requirements
├── metabase/
│   └── setup_dashboard.py    # builds the Metabase dashboard from code
├── docker/postgres/
│   └── init-databases.sh     # creates the Airflow and Metabase databases
├── dbt_project/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── macros/               # valid_trip_filter, generate_schema_name
│   ├── seeds/                # payment_types, rate_codes
│   └── tests/                # singular tests
└── docs/
```

---

## Roadmap

- [x] Repository structure
- [x] **Environment:** Docker Compose with Postgres, Airflow and Metabase; dbt connected
- [x] **Ingestion:** idempotent monthly trips DAG and zone lookup DAG, verified on real data
- [x] **Staging:** staging models, `valid_trip_filter` macro and tests
- [x] **Intermediate:** shared zone and trip enrichment logic
- [x] **Marts:** dimensions, incremental `fct_trips` and reporting tables; full `dbt build` passes
- [x] **Quality:** singular tests from spec 7.3, rows removed per cleaning rule, source freshness
- [x] **Dashboard:** Metabase panels and filters, built from code
- [x] **Findings:** answers to the business questions, in this README
- [x] **CI:** GitHub Actions runs `dbt build` on a 50,000-trip sample on every push and pull request
- [ ] **Polish:** architecture and lineage images
