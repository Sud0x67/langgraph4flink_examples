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


def wait_for_row(proc, output, event_id, log):
    deadline = time.monotonic() + 75
    while time.monotonic() < deadline:
        assert proc.poll() is None, log.read_text()
        rows = read_sink(output / "sink1")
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
