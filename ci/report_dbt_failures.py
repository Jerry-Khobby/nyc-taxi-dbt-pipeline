"""Turn dbt failures into GitHub Actions annotations, shown on the run page.

Run from dbt_project/ after a failed step. Reads target/run_results.json for
failed models and tests, and logs/dbt.log for errors raised before any node ran.
"""

import json
from pathlib import Path


def annotate(title: str, message: str) -> None:
    message = " ".join(message.split())[:900]
    print(f"::error title={title}::{message}")


def main() -> None:
    results = Path("target/run_results.json")
    if results.exists():
        for result in json.loads(results.read_text())["results"]:
            if result["status"] in ("error", "fail", "runtime error"):
                annotate(result["unique_id"], f"{result['status']}: {result.get('message') or ''}")

    log = Path("logs/dbt.log")
    if log.exists():
        lines = log.read_text(errors="replace").splitlines()
        # The last non-debug lines hold the error dbt stopped on.
        tail = [line for line in lines if "[debug]" not in line][-8:]
        for number, line in enumerate(tail, start=1):
            annotate(f"dbt.log {number}", line)
        print("\n".join(lines[-100:]))


if __name__ == "__main__":
    main()
