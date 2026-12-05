"""List -> service windows -> alert-keyed agent -> print."""

from __future__ import annotations

import json
import sys
from contextlib import ExitStack

from pyflink.common import Configuration, Types
from pyflink.datastream import KeyedProcessFunction, OutputTag, StreamExecutionEnvironment

from common.checkpointers import Checkpointer
from common.config import job_parser, parse_settings
from common.llm import ChatModelClient
from jobs.alert_diagnosis.agent import DiagnosisWorkflow
from jobs.alert_diagnosis.windows import aggregate_alerts, parse_metric

EXAMPLES = [
    {
        "id": "p1",
        "service": "payment",
        "timestamp_ms": 1796263210000,
        "requests": 100,
        "errors": 20,
    },
    {"id": "s1", "service": "search", "timestamp_ms": 1796263210000, "requests": 100, "errors": 15},
    {"id": "c1", "service": "catalog", "timestamp_ms": 1796263210000, "requests": 100, "errors": 0},
    {
        "id": "i1",
        "service": "inventory",
        "timestamp_ms": 1796263210000,
        "requests": 100,
        "errors": 20,
    },
    {
        "id": "p2",
        "service": "payment",
        "timestamp_ms": 1796263240000,
        "requests": 100,
        "errors": 10,
    },
    {"id": "s2", "service": "search", "timestamp_ms": 1796263240000, "requests": 100, "errors": 9},
    {"id": "c2", "service": "catalog", "timestamp_ms": 1796263240000, "requests": 100, "errors": 1},
    {
        "id": "i2",
        "service": "inventory",
        "timestamp_ms": 1796263240000,
        "requests": 100,
        "errors": 10,
    },
    {
        "id": "invalid",
        "service": "payment",
        "timestamp_ms": 1796263240000,
        "requests": 100,
        "errors": 101,
    },
]
INVALID_METRICS = OutputTag("invalid-metrics", Types.STRING())


class DiagnosisOperator(KeyedProcessFunction):
    def __init__(self, settings):
        self.settings = settings

    def open(self, runtime_context):
        self.resources = ExitStack()
        try:
            self.client = ChatModelClient(self.settings.model)
            self.resources.callback(self.client.close)
            self.checkpoint = self.resources.enter_context(
                Checkpointer(
                    self.settings.checkpointer, runtime_context, self.settings.postgres_uri
                )
            )
            self.workflow = DiagnosisWorkflow(
                self.client.model, self.checkpoint.saver, self.settings.max_attempts
            )
        except BaseException:
            self.resources.close()
            raise

    def process_element(self, value, ctx):
        alert = json.loads(value)
        result = self.checkpoint.invoke(
            self.workflow,
            alert,
            thread_id=self.settings.thread_id("alert_diagnosis", ctx.get_current_key()),
        )
        yield json.dumps(result, ensure_ascii=False)

    def close(self):
        self.resources.close()


def main(argv=None):
    parser = job_parser(__doc__)
    parser.add_argument("--window-seconds", type=int, default=60)
    parser.add_argument("--watermark-delay-ms", type=int, default=2000)
    parser.add_argument("--error-rate-threshold", type=float, default=0.1)
    parser.add_argument("--min-requests", type=int, default=100)
    settings, args = parse_settings(parser, argv)
    if (
        args.window_seconds < 1
        or args.watermark_delay_ms < 0
        or not 0 < args.error_rate_threshold <= 1
        or args.min_requests < 1
    ):
        parser.error("Invalid window, watermark delay or alert threshold")
    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(settings.parallelism)
    if settings.checkpointer == "flink":
        env.enable_checkpointing(1000)
    metrics = env.from_collection(
        [json.dumps(event, ensure_ascii=False) for event in EXAMPLES], Types.STRING()
    ).map(parse_metric, output_type=Types.STRING())
    alerts, rejected = aggregate_alerts(
        metrics,
        INVALID_METRICS,
        args.window_seconds,
        args.watermark_delay_ms,
        args.error_rate_threshold,
        args.min_requests,
    )
    investigations = (
        alerts.key_by(lambda value: json.loads(value)["id"], key_type=Types.STRING())
        .process(DiagnosisOperator(settings), output_type=Types.STRING())
        .name("alert-investigation-agent")
    )
    investigations.union(rejected).print()
    print(
        f"checkpointer={settings.checkpointer} state_namespace={settings.state_namespace}",
        flush=True,
    )
    env.execute("alert-diagnosis-demo")


if __name__ == "__main__":
    main()
