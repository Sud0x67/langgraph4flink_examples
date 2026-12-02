import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.usefixtures("openai_env")


def read_sink(path):
    return [
        json.loads(line)
        for file in path.rglob("part*.jsonl")
        for line in file.read_text().splitlines()
        if line
    ]


def wait_for_row(proc, output, event_id, log, sink="sink1"):
    deadline = time.monotonic() + 75
    while time.monotonic() < deadline:
        assert proc.poll() is None, log.read_text()
        rows = read_sink(output / sink)
        row = next((row for row in rows if row["id"] == event_id), None)
        if row:
            return row
        time.sleep(0.1)
    pytest.fail(f"Timed out waiting for {event_id}\n{log.read_text()}")


def stop_job(proc):
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)


@pytest.mark.integration
@pytest.mark.parametrize(
    "job,success,failure",
    [
        ("translation", 3, 1),
        ("chat", 4, 1),
        ("triage", 2, 2),
        ("diagnosis", 2, 2),
    ],
)
def test_real_flink_files_and_side_outputs(tmp_path, job, success, failure):
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "lg4flink.runner",
            job,
            "--output",
            str(tmp_path / "result"),
            "--parallelism",
            "2",
            "--checkpoint-dir",
            str(tmp_path / "cp"),
        ],
        cwd=ROOT,
        text=True,
        capture_output=True,
        timeout=240,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    good = read_sink(tmp_path / "result" / "sink1")
    bad = read_sink(tmp_path / "result" / "sink2")
    assert len(good) == success
    assert len(bad) == failure
    assert all(row["status"] == "success" for row in good)
    assert all(row["status"] == "failure" for row in bad)
    if job == "chat":
        by_id = {row["id"]: row for row in good}
        assert by_id["c3"]["result"]["answer"] == "你叫小明。"
        assert by_id["c4"]["result"]["answer"] == "你叫小红。"
    if job == "diagnosis":
        by_service = {row["service"]: row for row in good}
        assert set(by_service) == {"payment", "search"}
        payment = by_service["payment"]["result"]
        assert payment["alert"]["requests"] == 200
        assert payment["alert"]["errors"] == 30
        assert [call["name"] for call in payment["tool_calls"]] == [
            "query_error_logs",
            "get_recent_deployments",
            "search_runbook",
        ]
        assert len(by_service["search"]["result"]["tool_calls"]) == 2
        assert {row["error"] for row in bad} == {"invalid_input", "manual_review_required"}


@pytest.mark.integration
@pytest.mark.postgres
def test_official_postgres_in_real_flink(tmp_path):
    if not os.getenv("POSTGRES_URI"):
        pytest.skip("POSTGRES_URI is not set")
    from langgraph.checkpoint.postgres import PostgresSaver

    with PostgresSaver.from_conn_string(os.environ["POSTGRES_URI"]) as saver:
        saver.setup()
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "lg4flink.runner",
            "chat",
            "--checkpointer",
            "postgres",
            "--parallelism",
            "2",
            "--output",
            str(tmp_path / "pg"),
        ],
        cwd=ROOT,
        text=True,
        capture_output=True,
        timeout=240,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    by_id = {row["id"]: row for row in read_sink(tmp_path / "pg" / "sink1")}
    assert by_id["c3"]["result"]["answer"] == "你叫小明。"
    assert by_id["c4"]["result"]["answer"] == "你叫小红。"


@pytest.mark.integration
@pytest.mark.parametrize("backend", ["flink", pytest.param("postgres", marks=pytest.mark.postgres)])
def test_checkpoint_restore_with_rescale(tmp_path, backend):
    """Kill a real JVM job, restore its checkpoint at p=2 and verify keyed memory."""
    if os.name != "posix":
        pytest.skip("This test cleans up subprocess groups using POSIX signals")
    if backend == "postgres":
        if not os.getenv("POSTGRES_URI"):
            pytest.skip("POSTGRES_URI is not set")
        from langgraph.checkpoint.postgres import PostgresSaver

        with PostgresSaver.from_conn_string(os.environ["POSTGRES_URI"]) as saver:
            saver.setup()
    source = tmp_path / "input"
    source.mkdir()
    (source / "first.jsonl").write_text(
        json.dumps({"id": "first", "session_id": "alice", "text": "我叫小明。"}, ensure_ascii=False)
        + "\n"
    )
    output = tmp_path / "result"
    checkpoint_dir = tmp_path / "checkpoints"
    common = [
        sys.executable,
        "-m",
        "lg4flink.runner",
        "chat",
        "--checkpointer",
        backend,
        "--input",
        str(source),
        "--output",
        str(output),
        "--run-id",
        f"recovery-{tmp_path.name}-{backend}",
        "--monitor-interval-ms",
        "200",
        "--checkpoint-dir",
        str(checkpoint_dir),
    ]

    first_log = tmp_path / "first.log"
    with first_log.open("w") as log:
        proc = subprocess.Popen(
            common, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, start_new_session=True
        )
        try:
            wait_for_row(proc, output, "first", first_log)
            # A committed FileSink part proves the barrier containing this event
            # completed. Use the latest completed metadata, never an in-flight cp.
            metadata = max(checkpoint_dir.rglob("_metadata"), key=lambda path: path.stat().st_mtime)
            restore = metadata.parent.as_uri()
        finally:
            stop_job(proc)

    (source / "second.jsonl").write_text(
        json.dumps(
            {"id": "second", "session_id": "alice", "text": "我的名字是什么？"}, ensure_ascii=False
        )
        + "\n"
    )
    second_log = tmp_path / "second.log"
    with second_log.open("w") as log:
        proc = subprocess.Popen(
            common + ["--restore", restore, "--parallelism", "2"],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            row = wait_for_row(proc, output, "second", second_log)
            assert row["result"]["answer"] == "你叫小明。"
            rows = read_sink(output / "sink1")
            assert [row["id"] for row in rows].count("first") == 1
        finally:
            stop_job(proc)


@pytest.mark.integration
@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX process groups")
def test_idle_key_timer_expires_complete_context(tmp_path):
    source = tmp_path / "input"
    source.mkdir()
    (source / "first.jsonl").write_text(
        json.dumps({"id": "first", "session_id": "alice", "text": "我叫小明。"}) + "\n"
    )
    output = tmp_path / "result"
    log_path = tmp_path / "ttl.log"
    command = [
        sys.executable,
        "-m",
        "lg4flink.runner",
        "chat",
        "--input",
        str(source),
        "--output",
        str(output),
        "--monitor-interval-ms",
        "200",
        "--state-ttl-seconds",
        "3",
    ]
    with log_path.open("w") as log:
        proc = subprocess.Popen(
            command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, start_new_session=True
        )
        try:
            wait_for_row(proc, output, "first", log_path)
            time.sleep(4)
            (source / "second.jsonl").write_text(
                json.dumps({"id": "second", "session_id": "alice", "text": "我的名字是什么？"})
                + "\n"
            )
            row = wait_for_row(proc, output, "second", log_path)
            assert row["status"] == "success"
            assert "小明" not in row["result"]["answer"]
        finally:
            stop_job(proc)


@pytest.mark.integration
@pytest.mark.skipif(os.name != "posix", reason="Requires POSIX process groups")
def test_diagnosis_restores_partial_window_and_routes_late_metrics(tmp_path, openai_env):
    source = tmp_path / "input"
    source.mkdir()
    start = 1796263200000

    def metric(event_id, offset, requests, errors, service="payment"):
        return {
            "id": event_id,
            "service": service,
            "timestamp_ms": start + offset,
            "requests": requests,
            "errors": errors,
        }

    def write_batch(name, rows):
        staging = tmp_path / name
        staging.write_text("\n".join(json.dumps(row) for row in rows) + "\n")
        staging.rename(source / name)

    write_batch(
        "first.jsonl",
        [
            metric("p1", 10000, 100, 20),
            metric("p2", 40000, 100, 10),
            metric("partial", 70000, 50, 5),
        ],
    )
    output, checkpoint_dir = tmp_path / "result", tmp_path / "checkpoints"
    command = [
        sys.executable,
        "-m",
        "lg4flink.runner",
        "diagnosis",
        "--input",
        str(source),
        "--output",
        str(output),
        "--run-id",
        f"diagnosis-{tmp_path.name}",
        "--monitor-interval-ms",
        "200",
        "--checkpoint-dir",
        str(checkpoint_dir),
    ]
    first_id = f"payment:{start}:{start + 60000}"
    first_log = tmp_path / "first.log"
    with first_log.open("w") as log:
        proc = subprocess.Popen(
            command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, start_new_session=True
        )
        try:
            wait_for_row(proc, output, first_id, first_log)
            metadata = max(checkpoint_dir.rglob("_metadata"), key=lambda p: p.stat().st_mtime)
            restore = metadata.parent.as_uri()
        finally:
            stop_job(proc)

    write_batch(
        "second.jsonl",
        [
            metric("complete", 90000, 50, 10),
            metric("advance", 130000, 100, 0, service="catalog"),
        ],
    )
    second_log = tmp_path / "second.log"
    with second_log.open("w") as log:
        proc = subprocess.Popen(
            command + ["--restore", restore, "--parallelism", "2"],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            row = wait_for_row(
                proc,
                output,
                f"payment:{start + 60000}:{start + 120000}",
                second_log,
                sink="sink2",
            )
            assert row["error"] == "manual_review_required"  # No fixture logs in this window.
            assert row["result"]["alert"]["requests"] == 100
            assert row["result"]["alert"]["errors"] == 15
            assert row["result"]["alert"]["samples"] == 2
            write_batch("late.jsonl", [metric("late", 20000, 100, 50)])
            late = wait_for_row(proc, output, "late", second_log, sink="sink2")
            assert late["error"] == "late_metric" and late["attempts"] == 0
            assert [r["id"] for r in read_sink(output / "sink1")] == [first_id]
            assert len(openai_env) == 6  # Completed first-window model calls did not repeat.
        finally:
            stop_job(proc)
