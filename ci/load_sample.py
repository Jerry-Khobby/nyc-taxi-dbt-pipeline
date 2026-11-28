"""Load a small sample of real data into the warehouse, for CI.

Downloads the zone lookup and one month of trips with the project's own
loaders, keeps the first SAMPLE_ROWS trips, and loads both into `raw`, exactly
as the Airflow DAGs do. dbt can then build and test on a dataset that takes
seconds instead of minutes.

Usage:  python ci/load_sample.py [YYYY-MM]   (default 2024-01)
Reads the WAREHOUSE_* environment variables, like the loaders.
"""

import os
import sys
import tempfile
import time
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingestion import loaders  # noqa: E402

SAMPLE_ROWS = int(os.environ.get("SAMPLE_ROWS", "50000"))
ATTEMPTS = 3


def fetch(url: str, dest: Path, validate) -> Path:
    """Download and validate, retrying: the CDN is occasionally flaky."""
    for attempt in range(1, ATTEMPTS + 1):
        try:
            path = loaders.download_file(url, dest)
            validate(path)
            return path
        except (IOError, loaders.ValidationError) as error:
            if attempt == ATTEMPTS:
                raise
            print(f"Attempt {attempt} failed ({error}); retrying in {10 * attempt}s.")
            time.sleep(10 * attempt)


def main() -> None:
    year_month = sys.argv[1] if len(sys.argv) > 1 else "2024-01"
    work = Path(tempfile.mkdtemp(prefix="nyc_taxi_ci_"))

    zone_path = fetch(loaders.ZONE_LOOKUP_URL, work / "taxi_zone_lookup.csv",
                      loaders.validate_zone_file)
    full_path = fetch(loaders.trip_file_url(year_month),
                      work / "full" / loaders.trip_file_name(year_month),
                      loaders.validate_trip_file)
    # Keep the original file name: staging derives source_month from it.
    sample_path = work / loaders.trip_file_name(year_month)
    sample = pq.read_table(full_path).slice(0, SAMPLE_ROWS)
    pq.write_table(sample, sample_path)
    expected_rows = loaders.validate_trip_file(sample_path)

    with loaders.connect() as conn:
        loaders.load_zone_file(conn, zone_path)
        loaded = loaders.load_trip_file(conn, sample_path, expected_rows)
    print(f"Loaded the zone lookup and {loaded} sample trips for {year_month}.")


if __name__ == "__main__":
    main()
