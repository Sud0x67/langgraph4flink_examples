"""Run all four real PyFlink jobs with the API credentials in the environment.

Each case uses a small input to control API usage. No credentials are written to disk.
"""

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

from lg4flink.config import load_environment


def read_rows(path):
    return [
        json.loads(line)
        for file in path.rglob("part*.jsonl")
        for line in file.read_text().splitlines()
        if line
    ]


def main():
    load_environment()
    if not os.getenv("OPENAI_API_KEY"):
        raise SystemExit("Set OPENAI_API_KEY before running this opt-in live test")
    root = Path(__file__).resolve().parents[1]
    destination = root / "output" / f"live-{uuid.uuid4().hex[:8]}"
    destination.mkdir(parents=True)
    cases = {
        "translation": [{"id": "live-t1", "text": "Hello, world!"}],
        "chat": [
            {"id": "live-c1", "session_id": "alice", "text": "你好，我叫小明。"},
            {"id": "live-c2", "session_id": "alice", "text": "我的名字是什么？"},
        ],
        "triage": [{"id": "live-s1", "text": "我的订单需要退款，订单号 A123。"}],
        "diagnosis": [
            {
                "id": "live-p1",
                "service": "payment",
                "timestamp_ms": 1796263210000,
                "requests": 200,
                "errors": 30,
            }
        ],
    }
    for job, events in cases.items():
        events.append({"id": "invalid-input", "text": ""})
        source = destination / f"{job}.jsonl"
        source.write_text("\n".join(json.dumps(e, ensure_ascii=False) for e in events) + "\n")
        subprocess.run(
            [
                sys.executable,
                "-m",
                "lg4flink.runner",
                job,
                "--input",
                str(source),
                "--output",
                str(destination / job),
            ],
            cwd=root,
            check=True,
            timeout=360,
        )
        good = read_rows(destination / job / "sink1")
        bad = read_rows(destination / job / "sink2")
        assert len(good) == len(events) - 1, (job, good, bad)
        assert len(bad) == 1 and bad[0]["error"] == "invalid_input", (job, bad)
        if job == "translation":
            assert good[0]["result"]["translation"].strip()
        if job == "chat":
            answer = next(row for row in good if row["id"] == "live-c2")["result"]["answer"]
            assert "小明" in answer, answer
        if job == "triage":
            assert good[0]["result"]["category"] == "billing", good
        if job == "diagnosis":
            assert good[0]["result"]["diagnosis"]["evidence"], good
            assert good[0]["result"]["tool_calls"], good
        print(f"PASS {job}: sink1={len(good)} sink2={len(bad)}", flush=True)
    print(f"Live results: {destination}")


if __name__ == "__main__":
    main()
