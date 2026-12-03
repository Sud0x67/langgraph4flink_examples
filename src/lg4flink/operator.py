from __future__ import annotations

import hashlib
import json
import os
from contextlib import ExitStack

from langgraph.checkpoint.base import empty_checkpoint
from lg_flink_state_saver import FlinkStateSaver
from pyflink.common import Time, Types
from pyflink.datastream import KeyedProcessFunction, OutputTag
from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig, ValueStateDescriptor

from lg4flink.graphs import build_graph, graph_input
from lg4flink.llm import ModelClient

FAILURES = OutputTag("sink2-failures", Types.STRING())
ROOT_CHECKPOINT = "00000000-0000-6000-8000-000000000000"


def parse_record(line: str, job: str) -> str:
    """Convert even invalid input to a keyed record so it can reach sink2."""
    if job == "diagnosis":
        from lg4flink.alerts import parse_metric

        return parse_metric(line)
    generated_id = hashlib.sha256(line.encode("utf-8")).hexdigest()[:24]
    try:
        if line.lstrip().startswith(("{", "[")):
            event = json.loads(line)
            if not isinstance(event, dict):
                raise ValueError
        else:
            event = {"text": line}
        event.setdefault("id", generated_id)
        if not isinstance(event["id"], str) or not event["id"].strip():
            raise ValueError
        if not isinstance(event.get("text"), str) or not event["text"].strip():
            raise ValueError
        if job == "chat" and (
            not isinstance(event.get("session_id"), str) or not event["session_id"].strip()
        ):
            raise ValueError
        if not isinstance(event.get("target_language", "Chinese"), str):
            raise TypeError
        if not event.get("target_language", "Chinese").strip():
            raise ValueError
    except (ValueError, TypeError):
        event = {"id": generated_id, "text": line, "input_error": "invalid_input"}
    return json.dumps(event, ensure_ascii=False)


def record_key(value: str, job: str) -> str:
    event = json.loads(value)
    return event.get("session_id", event["id"]) if job == "chat" else event["id"]


class LangGraphOperator(KeyedProcessFunction):
    def __init__(
        self,
        job: str,
        backend: str,
        run_id: str,
        max_attempts: int = 2,
        state_ttl_seconds: int = 86400,
    ):
        # Only public configuration is serialized and sent to the workers.
        self.job = job
        self.backend = backend
        self.run_id = run_id
        self.max_attempts = max_attempts
        self.state_ttl_seconds = state_ttl_seconds

    def open(self, runtime_context):
        self.resources = ExitStack()
        try:

            def descriptor(desc):
                if self.state_ttl_seconds:
                    ttl = (
                        StateTtlConfig.new_builder(Time.seconds(self.state_ttl_seconds))
                        .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
                        .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                        .build()
                    )
                    desc.enable_time_to_live(ttl)
                return desc

            self.completed = runtime_context.get_map_state(
                descriptor(
                    MapStateDescriptor("completed-events-v1", Types.STRING(), Types.STRING())
                )
            )
            if self.job == "diagnosis":
                from lg4flink.diagnosis import DiagnosisClient

                self.client = DiagnosisClient()
            else:
                self.client = ModelClient()
            self.resources.callback(self.client.close)
            if self.backend == "flink":
                self.expiry_state = runtime_context.get_state(
                    ValueStateDescriptor("langgraph-expiry-v2", Types.LONG())
                )
                self.saver = FlinkStateSaver.from_runtime_context(runtime_context)
                self.resources.callback(self.saver.close)
            elif self.backend == "postgres":
                from langgraph.checkpoint.postgres import PostgresSaver
                from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

                self.cursor_state = runtime_context.get_state(
                    descriptor(ValueStateDescriptor("langgraph-cursor-v2", Types.STRING()))
                )
                # Run scripts/init_postgres.py once before submission.
                self.saver = self.resources.enter_context(
                    PostgresSaver.from_conn_string(os.environ["POSTGRES_URI"])
                )
                self.saver.serde = JsonPlusSerializer(allowed_msgpack_modules=[])
            else:
                raise ValueError(f"Unknown checkpointer: {self.backend}")
            self.graph = build_graph(self.job, self.client, self.saver, self.max_attempts)
        except Exception:
            self.resources.close()
            raise

    def process_element(self, value, ctx):
        event = json.loads(value)
        output = {"id": event["id"], "job": self.job, "text": event["text"]}
        if "session_id" in event:
            output["session_id"] = event["session_id"]
        if self.job == "diagnosis" and "service" in event:
            output["service"] = event["service"]
        if event.get("input_error"):
            yield (
                FAILURES,
                json.dumps(
                    {**output, "status": "failure", "attempts": 0, "error": event["input_error"]},
                    ensure_ascii=False,
                ),
            )
            return
        expiry = None
        if self.backend == "flink" and self.state_ttl_seconds:
            expiry = self.expiry_state.value()
            if expiry is not None and expiry <= ctx.timer_service().current_processing_time():
                self._expire_key()
                expiry = None
        fingerprint = hashlib.sha256(
            json.dumps(event, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        previous = self.completed.get(event["id"])
        if previous is not None:
            if previous != fingerprint:
                yield (
                    FAILURES,
                    json.dumps(
                        {
                            **output,
                            "status": "failure",
                            "attempts": 0,
                            "error": "event_id_conflict",
                        },
                        ensure_ascii=False,
                    ),
                )
            return  # A replayed input must not append the same chat turn twice.

        thread_id = json.dumps(
            [self.run_id, self.job, record_key(value, self.job)],
            ensure_ascii=False,
            separators=(",", ":"),
        )
        base_config = {
            "configurable": {"thread_id": thread_id, "checkpoint_ns": ""},
            "recursion_limit": 4 * self.max_attempts + 16,
        }
        if self.backend == "flink":
            result = self.saver.invoke(
                self.graph, graph_input(event), thread_id=thread_id, config=base_config
            )
            if self.state_ttl_seconds:
                deadline = (
                    ctx.timer_service().current_processing_time() + self.state_ttl_seconds * 1000
                )
                self.expiry_state.update(deadline)
                if expiry is None:
                    ctx.timer_service().register_processing_time_timer(deadline)
        else:
            result = self._invoke_postgres(event, base_config)
        # Infrastructure/state failures propagate and trigger Flink recovery.
        # Only handled model/input failures are routed to the failure output.
        self.completed.put(event["id"], fingerprint)
        output.update({k: result.get(k) for k in ("status", "result", "error", "attempts")})
        encoded = json.dumps(output, ensure_ascii=False)
        if result["status"] == "success":
            yield encoded
        else:
            yield FAILURES, encoded

    def _invoke_postgres(self, event, base_config):
        # Postgres can be ahead of Flink after recovery; pin reads to its cursor.
        cursor = self.cursor_state.value() or ROOT_CHECKPOINT
        config = {
            **base_config,
            "configurable": {**base_config["configurable"], "checkpoint_id": cursor},
        }
        stored = self.saver.get_tuple(config)
        if cursor == ROOT_CHECKPOINT and stored is None:
            root = empty_checkpoint()
            root["id"] = ROOT_CHECKPOINT
            self.saver.put(base_config, root, {"source": "input", "step": -2, "parents": {}}, {})
        elif stored is None:
            raise RuntimeError("LangGraph checkpoint referenced by Flink state is missing")
        result = self.graph.invoke(graph_input(event), config, durability="sync")
        latest = self.graph.get_state(base_config).config["configurable"]["checkpoint_id"]
        self.cursor_state.update(latest)
        return result

    def _expire_key(self):
        self.saver.clear_key()
        self.completed.clear()
        self.expiry_state.clear()

    def on_timer(self, timestamp, ctx):
        if self.backend == "flink" and self.state_ttl_seconds:
            deadline = self.expiry_state.value()
            if deadline is not None:
                if timestamp >= deadline:
                    self._expire_key()
                else:
                    ctx.timer_service().register_processing_time_timer(deadline)
        return ()

    def close(self):
        self.resources.close()
