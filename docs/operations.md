# Operations

How to run the pipeline day to day, and what to do when something goes wrong. The troubleshooting entries are all problems that have actually occurred in this project.

## Everyday tasks

| Task | How |
|---|---|
| Start the stack | `docker compose up -d` (add `--build` after changing the Dockerfile or `requirements.txt`) |
| Stop the stack, keeping data | `docker compose down` |
| Wipe everything and start fresh | `docker compose down -v` (**deletes the warehouse**; months must be reloaded) |
| Load the zone lookup | Trigger `load_zone_lookup` in the Airflow UI |
| Load one month and update the marts | Trigger `ingest_yellow_trips` with `{"year_month": "2024-01"}` |
| Load several months | Trigger each month with `"run_dbt": false`, and the last one with `"run_dbt": true` |
| Re-load a month | Trigger it again. Its rows are replaced, never duplicated. |
| Rebuild the marts from scratch | `dbt build --full-refresh` (see [Transformations](transformations.md#running-dbt)) |
| Check source freshness | `dbt source freshness` |
| Build or rebuild the dashboard | `docker compose run --rm metabase-setup` (see [Dashboard](dashboard.md)) |
| See what has been loaded | `select * from raw.ingestion_log order by loaded_at;` |

Expect about 5 minutes per month for the load, and about 40 minutes for a full `dbt build` on two months.

## Before you unpause `ingest_yellow_trips`

The DAG is scheduled monthly. When it's unpaused, Airflow immediately creates a run for the most recent schedule date, which loads the month three months before it. The first time this project's DAG was unpaused, that run unexpectedly loaded 2026-08. That's harmless, because the load is safe to repeat, but it takes time and disk space. If you only want manual loads, trigger runs from the UI without unpausing, or delete the scheduled run.

## Continuous integration

[`.github/workflows/dbt-ci.yml`](../.github/workflows/dbt-ci.yml) runs on every push and pull request to `main`. It:

1. Starts an empty Postgres 17 service with throwaway credentials.
2. Runs [`ci/load_sample.py`](../ci/load_sample.py), which downloads the zone lookup and January 2024 with the project's own loaders. It keeps the first 50,000 trips (`SAMPLE_ROWS`) and loads them into `raw`, exactly as the DAGs do.
3. Runs `dbt deps` and `dbt build --fail-fast` with the CI profile in [`ci/profiles.yml`](../ci/profiles.yml). The profile reads the connection from environment variables, so it holds no secrets.

Downloads are retried up to 3 times, because the TLC CDN occasionally returns an empty file to GitHub's runners. If a step fails, the last lines of its output and any failed dbt models or tests appear as annotations on the run's summary page ([`ci/report_failures.py`](../ci/report_failures.py)), so the cause is visible without opening the full logs.

It takes a few minutes end to end. Most of that is installing packages and downloading the month; `dbt build` itself takes about 15 seconds on the sample. A dry run of the same steps locally passed all 68 nodes. CI checks that the models compile, run and pass their tests. It doesn't check full-volume results.

## Troubleshooting

### Docker reports `input/output error`

**What it looks like:**

- Containers stop.
- `docker compose logs` or `docker system df` fail with `input/output error` reading files under `/var/lib/docker` or `/var/lib/desktop-containerd`.
- Statuses look stale, such as "Up 18 hours" for a container that has actually stopped.

**Cause:** Docker Desktop's virtual machine lost access to its disk, typically after Windows slept or hibernated with Docker running. It isn't the host disk, which had plenty of free space when this happened.

**Fix:**

1. Quit Docker Desktop fully from the tray icon, and start it again.
2. If the errors continue, run `wsl --shutdown` in PowerShell, then start Docker Desktop again.
3. As a last resort, use Docker Desktop's *Troubleshoot → Clean / Purge data*. That deletes all volumes, including the warehouse.

### Postgres says "not yet accepting connections" after a restart

```
FATAL: the database system is not yet accepting connections
DETAIL: Consistent recovery state has not been yet reached.
```

**Cause:** Postgres is replaying its log after an unclean shutdown, for example when Docker crashed.

**Fix:** wait. It finishes on its own, usually within a minute or two, and then logs `database system is ready to accept connections`. Run `docker compose up -d` again so the services that depend on Postgres start. No data is lost.

### Airflow services never start on a fresh install

**What it looks like:** `airflow-init` logs `Connection refused` to Postgres, or `Database migration required`.

**Cause:** this was the health-check race described in [Infrastructure](infrastructure.md#health-checks-and-start-up-order). It's already fixed. If you see it again, check that the Postgres health check still uses `-h 127.0.0.1`.

**Fix:** `docker compose up -d` re-runs `airflow-init` once Postgres is properly up.

### The image build fails during `pip install`

Exit code 2 from pip in the dbt step was a temporary network failure while downloading packages. Re-run `docker compose build`. Steps that already succeeded are cached.

### Git Bash rewrites container paths

**What it looks like:** `docker compose exec -w /opt/project/dbt_project ...` fails with `Cwd must be an absolute path`.

**Cause:** Git Bash on Windows rewrites arguments that look like Unix paths into Windows paths before Docker sees them.

**Fix:** prefix the command with `MSYS_NO_PATHCONV=1`, or run it from PowerShell instead:

```bash
MSYS_NO_PATHCONV=1 docker compose exec -w /opt/project/dbt_project airflow-scheduler dbt build
```

### A month fails with "not available (HTTP 403)"

TLC hasn't published that month yet. It publishes each month about two months late. The task fails at once instead of retrying. Trigger it again once the month appears on the [TLC page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

### `dbt build` is very slow

That's expected for now. Tests on the staging and intermediate views re-run the full deduplication over all raw rows, taking 3–9 minutes each. Ways to speed it up:

- Run one layer at a time (`--select marts`).
- Make staging a table.
