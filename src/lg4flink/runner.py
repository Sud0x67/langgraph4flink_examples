from __future__ import annotations

import argparse
import os
import sys
import uuid
from pathlib import Path

from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
from pyflink.common.serialization import Encoder
from pyflink.datastream import CheckpointingMode, RuntimeExecutionMode, StreamExecutionEnvironment
from pyflink.datastream.checkpoint_config import ExternalizedCheckpointRetention
from pyflink.datastream.connectors.file_system import (
    FileSink,
    FileSource,
    OutputFileConfig,
    RollingPolicy,
    StreamFormat,
)

from lg4flink.config import PROJECT_ROOT, load_environment
from lg4flink.operator import FAILURES, LangGraphOperator, parse_record, record_key


def main(argv=None):
    load_environment()
    parser = argparse.ArgumentParser(description="Run a real PyFlink + LangGraph/LangChain job")
    parser.add_argument("job", choices=["translation", "chat", "triage", "diagnosis"])
    parser.add_argument(
        "--input", help="Shared file/directory URI; defaults to bundled data/<job>.jsonl"
    )
    parser.add_argument(
        "--output", help="Shared output URI; defaults to a unique local output directory"
    )
    parser.add_argument("--checkpointer", choices=["flink", "postgres"], default="flink")
    parser.add_argument(
        "--run-id",
        help="Stable state namespace; required when restoring a checkpoint/savepoint",
    )
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--max-attempts", type=int, default=int(os.getenv("LLM_MAX_ATTEMPTS", "2")))
    parser.add_argument("--checkpoint-interval-ms", type=int, default=1000)
    parser.add_argument(
        "--monitor-interval-ms",
        type=int,
        default=0,
        help="Watch an input directory for new files; 0 reads a bounded snapshot",
    )
    parser.add_argument(
        "--checkpoint-dir", help="Shared filesystem URI for durable Flink checkpoints"
    )
    parser.add_argument(
        "--state-ttl-seconds",
        type=int,
        default=86400,
        help="Inactive key/event retention; 0 disables TTL",
    )
    parser.add_argument("--restore", help="Checkpoint/savepoint URI to restore")
    parser.add_argument(
        "--window-seconds", type=int, default=60, help="Diagnosis event-time window"
    )
    parser.add_argument(
        "--watermark-delay-ms", type=int, default=2000, help="Metric out-of-order bound"
    )
    parser.add_argument(
        "--error-rate-threshold", type=float, default=0.1, help="Diagnosis error rate"
    )
    parser.add_argument("--min-requests", type=int, default=100, help="Minimum requests per window")
    args = parser.parse_args(argv)
    if args.restore and not args.run_id:
        parser.error("--restore requires the original --run-id")
    args.run_id = args.run_id or uuid.uuid4().hex
    if (
        args.parallelism < 1
        or not 1 <= args.max_attempts <= 10
        or args.checkpoint_interval_ms < 1
        or args.state_ttl_seconds < 0
        or args.monitor_interval_ms < 0
        or args.window_seconds < 1
        or args.watermark_delay_ms < 0
        or not 0 < args.error_rate_threshold <= 1
        or args.min_requests < 1
    ):
        parser.error("Invalid parallelism/interval/TTL, attempts (1..10), or diagnosis thresholds")
    if not os.getenv("OPENAI_API_KEY"):
        parser.error("Set OPENAI_API_KEY in the worker environment")
    if args.checkpointer == "postgres" and not os.getenv("POSTGRES_URI"):
        parser.error("Set POSTGRES_URI and run scripts/init_postgres.py first")

    root = PROJECT_ROOT
    input_uri = args.input or str(root / "data" / f"{args.job}.jsonl")
    output_uri = args.output or (root / "output" / args.job / args.run_id).as_uri()

    def uri(value):
        return value if "://" in value else Path(value).resolve().as_uri()

    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    # A short bundle is important for synchronous external calls and checkpoint latency.
    config.set_integer("python.fn-execution.bundle.size", 1)
    if args.restore:
        config.set_string("execution.savepoint.path", args.restore)
    if args.checkpoint_dir:
        config.set_string("execution.checkpointing.dir", uri(args.checkpoint_dir))
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(args.parallelism)
    env.enable_checkpointing(args.checkpoint_interval_ms, CheckpointingMode.EXACTLY_ONCE)
    checkpoints = env.get_checkpoint_config()
    checkpoints.set_checkpoint_timeout(180000)
    checkpoints.set_externalized_checkpoint_retention(
        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION
    )
    source_builder = FileSource.for_record_stream_format(
        StreamFormat.text_line_format(), uri(input_uri)
    )
    if args.monitor_interval_ms:
        source_builder.monitor_continuously(Duration.of_millis(args.monitor_interval_ms))
    source = source_builder.build()
    lines = env.from_source(
        source, WatermarkStrategy.no_watermarks(), "file-source", type_info=Types.STRING()
    ).uid("file-source-v1")
    records = (
        lines.map(lambda line: parse_record(line, args.job), output_type=Types.STRING())
        .name("parse-input")
        .uid("parse-input-v1")
    )
    rejected_metrics = None
    if args.job == "diagnosis":
        from lg4flink.alerts import aggregate_alerts

        records, rejected_metrics = aggregate_alerts(
            records,
            FAILURES,
            args.window_seconds,
            args.watermark_delay_ms,
            args.error_rate_threshold,
            args.min_requests,
        )
    result = (
        records.key_by(lambda record: record_key(record, args.job), key_type=Types.STRING())
        .process(
            LangGraphOperator(
                args.job,
                args.checkpointer,
                args.run_id,
                args.max_attempts,
                args.state_ttl_seconds,
            ),
            output_type=Types.STRING(),
        )
        .name(f"langgraph-{args.job}")
        .uid(f"langgraph-{args.job}-v1")
    )

    def sink(stream, name):
        target = uri(output_uri).rstrip("/") + "/" + name
        writer = (
            FileSink.for_row_format(target, Encoder.simple_string_encoder("UTF-8"))
            .with_rolling_policy(RollingPolicy.on_checkpoint_rolling_policy())
            .with_output_file_config(
                OutputFileConfig.builder()
                .with_part_prefix("part")
                .with_part_suffix(".jsonl")
                .build()
            )
            .build()
        )
        stream.sink_to(writer).name(name).uid(f"{name}-v1")

    sink(result, "sink1")
    failures = result.get_side_output(FAILURES)
    if rejected_metrics is not None:
        failures = failures.union(rejected_metrics)
    sink(failures, "sink2")
    print(f"job={args.job} run_id={args.run_id} output={uri(output_uri)}", flush=True)
    env.execute(f"langgraph-{args.job}")


if __name__ == "__main__":
    main()
