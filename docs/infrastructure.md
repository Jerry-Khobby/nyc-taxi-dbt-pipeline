# Infrastructure

The whole stack is defined in [`docker-compose.yml`](../docker-compose.yml) and starts with `docker compose up -d --build`.

## Services

| Service | Image | Port | Role |
|---|---|---|---|
| `postgres` | `postgres:17` | 5432 | Warehouse plus the Airflow and Metabase metadata databases |
| `airflow-init` | custom Airflow image | — | One-off: migrates the Airflow database and creates the admin user, then exits |
| `airflow-apiserver` | custom Airflow image | 8080 | Airflow UI and API |
| `airflow-scheduler` | custom Airflow image | — | Schedules DAG runs and runs the tasks (LocalExecutor) |
| `airflow-dag-processor` | custom Airflow image | — | Parses the DAG files |
| `metabase` | `metabase/metabase:v0.58.42` (LTS) | 3000 | Dashboards |
| `metabase-setup` | `python:3.12-slim` | — | One-off, run on demand: builds the dashboard (see [Dashboard](dashboard.md)). Under the `setup` profile, so `up` doesn't start it. |

The Airflow services share one configuration block (`x-airflow-common`), so their settings can't drift apart. They only start after `airflow-init` has **completed successfully** and Postgres reports healthy.

The setup follows the official Airflow 3.3 Compose file, trimmed for a single machine:

- **LocalExecutor:** no Redis, no Celery workers and no Flower.
- **No triggerer:** none of the tasks are deferrable.
- **No `airflow.cfg` volume:** all settings are passed as environment variables.

Host ports can be changed in `.env` (`POSTGRES_HOST_PORT`, `AIRFLOW_HOST_PORT`, `METABASE_HOST_PORT`) if they clash with something else on your machine.

## The Airflow image

[`airflow/Dockerfile`](../airflow/Dockerfile) extends `apache/airflow:3.3.2-python3.12` in two steps:

1. **Ingestion libraries** from [`airflow/requirements.txt`](../airflow/requirements.txt) (`pandas`, `pyarrow`), installed against Airflow's official constraints file. That pins them to versions known to work with Airflow 3.3.2. SQLAlchemy and the Postgres drivers already ship with Airflow.
2. **dbt** (`dbt-core 1.12.6`, `dbt-postgres 1.11.0`) in a separate virtual environment at `/home/airflow/dbt_venv`. dbt and Airflow pin conflicting versions of shared libraries, so installing them together would break one of them. The venv's `bin` is **appended** to `PATH`, so tasks can call `dbt` while `python` still resolves to Airflow's interpreter.

## Mounted folders

| Host | Container | Used by |
|---|---|---|
| `airflow/dags/` | `/opt/airflow/dags` | DAG definitions |
| `airflow/plugins/` | `/opt/airflow/plugins` | Airflow plugins (none yet) |
| `ingestion/` | `/opt/project/ingestion` | Shared loader code (importable because `PYTHONPATH=/opt/project`) |
| `dbt_project/` | `/opt/project/dbt_project` | dbt project; also `DBT_PROJECT_DIR` and `DBT_PROFILES_DIR` |
| `data/` | `/opt/project/data` | Downloaded files (git-ignored) |
| named volume `postgres-data` | Postgres data directory | All warehouse data |
| named volume `airflow-logs` | `/opt/airflow/logs` | Task logs |

The project code is mounted under `/opt/project` rather than `/opt/airflow`. Putting `/opt/airflow` on `PYTHONPATH` would make its `dags`, `logs` and `config` folders importable as top-level packages, which could shadow real libraries.

## Postgres initialisation

[`docker/postgres/init-databases.sh`](../docker/postgres/init-databases.sh) runs once, when the data volume is first created. It runs the following, inside the warehouse database the image creates from `WAREHOUSE_DB`:

- creates the `airflow` and `metabase` databases, each owned by its own user
- creates the `raw` schema

It's a shell script rather than SQL because it reads the usernames and passwords from environment variables. [`.gitattributes`](../.gitattributes) forces Unix line endings on `*.sh` files. Git on Windows would otherwise check the script out with CRLF endings, and bash inside the container would then fail to run it.

## Health checks and start-up order

Two start-up problems showed up on a fresh install and were fixed in the Compose file.

1. **Postgres reported healthy too early.** On first start, the Postgres image runs its init scripts on a temporary server that only accepts local socket connections. A plain `pg_isready` passed against that temporary server, so Airflow connected over the network and was refused. The health check is now `pg_isready -h 127.0.0.1 ...`, which forces a TCP check that only passes once the real server is listening.
2. **`airflow-init` succeeded even when its migration failed.** The image's entrypoint logs a failed migration but still exits 0, so the other services started against an empty database. The init command now runs with `set -e` and ends with `airflow db check-migrations --migration-wait-timeout 0`, which fails if the database isn't fully migrated.

## Configuration and secrets

All settings live in `.env`, which is git-ignored. [`.env.example`](../.env.example) lists every variable:

| Group | Variables |
|---|---|
| Warehouse | `WAREHOUSE_USER`, `WAREHOUSE_PASSWORD`, `WAREHOUSE_DB` |
| Metadata databases | `AIRFLOW_DB_USER/PASSWORD`, `METABASE_DB_USER/PASSWORD` |
| Airflow secrets | `AIRFLOW_FERNET_KEY` (encrypts stored connections), `AIRFLOW_JWT_SECRET` (signs requests between Airflow components) |
| Airflow login | `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` |
| Metabase | `METABASE_ADMIN_EMAIL`, `METABASE_ADMIN_PASSWORD` (admin login), `MARTS_SCHEMA` (the only schema Metabase sees) |
| Other | `AIRFLOW_UID` (Linux file ownership), host ports |

- **Required values:** Compose refuses to start if either Airflow secret is missing, because `${VAR:?}` makes them required.
- **Allowed characters:** credentials should use only letters, digits and underscores, because they're embedded in connection URIs and SQL.
- **Shared credentials:** the same `WAREHOUSE_*` variables are passed to the loaders and to dbt's `profiles.yml` through `env_var()`. Both use one set of credentials, and no password appears in any committed file.
