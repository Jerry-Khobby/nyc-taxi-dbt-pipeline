"""Turn CI failures into GitHub Actions annotations, shown on the run page.

Run from dbt_project/ after a failed step. Reports:
  - failed dbt models and tests, from target/run_results.json
  - the last lines of each step's output saved in $CI_LOG_DIR
"""

import json
import os
from pathlib import Path


def annotate(title: str, message: str) -> None:
    message = " ".join(message.split())[:900]
    if message:
        print(f"::error title={title}::{message}")


def main() -> None:
    results = Path("target/run_results.json")
    if results.exists():
        for result in json.loads(results.read_text())["results"]:
            if result["status"] in ("error", "fail", "runtime error"):
                annotate(result["unique_id"], f"{result['status']}: {result.get('message') or ''}")

    log_dir = Path(os.environ.get("CI_LOG_DIR", "../ci-logs"))
    for log in sorted(log_dir.glob("*.log")):
        lines = [line for line in log.read_text(errors="replace").splitlines() if line.strip()]
        for number, line in enumerate(lines[-10:], start=1):
            annotate(f"{log.stem} {number}", line)


if __name__ == "__main__":
    main()
