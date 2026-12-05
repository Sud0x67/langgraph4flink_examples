"""Opt-in real-model smoke tests for the four list-to-print demo entry points."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from common.config import load_environment

JOBS = ["translation", "chat", "ticket_triage", "alert_diagnosis"]


def main():
    load_environment()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--checkpointer",
        choices=["flink", "memory", "postgres"],
        default=os.getenv("CHECKPOINTER") or "flink",
    )
    parser.add_argument("--jobs", choices=JOBS, nargs="+", default=JOBS)
    args = parser.parse_args()
    if not os.getenv("OPENAI_API_KEY"):
        parser.error("Set OPENAI_API_KEY in .env before running this opt-in live test")
    for job in args.jobs:
        result = subprocess.run(
            [sys.executable, "-m", f"jobs.{job}", "--checkpointer", args.checkpointer],
            cwd=Path(__file__).resolve().parents[1],
            text=True,
            capture_output=True,
            timeout=360,
            check=False,
        )
        print(result.stdout, end="", flush=True)
        if result.returncode:
            print(result.stderr, file=sys.stderr)
            raise SystemExit(result.returncode)
        rows = []
        for line in result.stdout.splitlines():
            start = line.find("{")
            if start < 0:
                continue
            try:
                row = json.loads(line[start:])
            except ValueError:
                continue
            if isinstance(row, dict) and "status" in row:
                rows.append(row)
        if not any(row["status"] == "success" for row in rows):
            raise SystemExit(f"{job}: no successful model results")
        print(f"PASS {job}: {len(rows)} printed results", flush=True)


if __name__ == "__main__":
    main()
