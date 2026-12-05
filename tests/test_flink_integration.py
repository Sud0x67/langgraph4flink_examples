"""Run each independent list -> print job in a real PyFlink MiniCluster."""

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def printed_rows(stdout):
    rows = []
    for line in stdout.splitlines():
        # Flink print() can prefix rows with the emitting subtask, e.g. '2> '.
        start = line.find("{")
        if start < 0:
            continue
        try:
            row = json.loads(line[start:])
        except ValueError:
            continue
        if isinstance(row, dict) and "status" in row:
            rows.append(row)
    return rows


@pytest.mark.integration
@pytest.mark.parametrize(
    "backend",
    [
        "flink",
        "memory",
        pytest.param("postgres", marks=pytest.mark.postgres),
    ],
)
@pytest.mark.parametrize("job", ["translation", "chat", "ticket_triage", "alert_diagnosis"])
def test_independent_job_prints_expected_results(job, backend, openai_env, request):
    env = os.environ.copy()
    env["CHECKPOINTER"] = "flink"
    if backend == "postgres":
        env["POSTGRES_URI"] = request.getfixturevalue("postgres_uri")
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            f"jobs.{job}",
            "--checkpointer",
            backend,
            "--parallelism",
            "2",
            "--state-namespace",
            uuid.uuid4().hex,
        ],
        cwd=ROOT,
        env=env,
        text=True,
        capture_output=True,
        timeout=240,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    rows = printed_rows(result.stdout)
    statuses = [row["status"] for row in rows]
    if job == "translation":
        assert len(rows) == 4
        assert statuses.count("success") == 3
        assert statuses.count("failure") == 1
        assert next(row for row in rows if row["id"] == "t1")["translation"] == "你好，世界！"
    elif job == "chat":
        assert len(rows) == 5
        assert statuses.count("success") == 4
        by_id = {row["id"]: row for row in rows}
        assert by_id["c3"]["answer"] == "你叫小明。"
        assert by_id["c4"]["answer"] == "你叫小红。"
        assert by_id["c5"]["error"] == "invalid_input"
    elif job == "ticket_triage":
        assert len(rows) == 4
        assert statuses.count("success") == 2
        assert statuses.count("manual_review") == 1
        assert statuses.count("failure") == 1
    else:
        assert len(rows) == 4
        reports = {row["alert"]["service"]: row for row in rows if "alert" in row}
        assert set(reports) == {"payment", "search", "inventory"}
        assert reports["payment"]["status"] == reports["search"]["status"] == "success"
        assert reports["payment"]["alert"]["requests"] == 200
        assert reports["payment"]["alert"]["errors"] == 30
        assert [call["name"] for call in reports["payment"]["tool_calls"]] == [
            "query_error_logs",
            "get_recent_deployments",
            "search_runbook",
        ]
        assert len(reports["search"]["tool_calls"]) == 2
        assert reports["inventory"]["error"] == "manual_review_required"
        assert sum(row["error"] == "invalid_input" for row in rows) == 1
    assert openai_env, "The real worker must call the configured test endpoint"
