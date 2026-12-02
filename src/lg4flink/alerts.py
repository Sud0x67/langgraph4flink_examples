"""Event-time metric aggregation; only anomalous windows reach the agent."""

from __future__ import annotations

import hashlib
import json

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from pyflink.common import Duration, Time, Types, WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import OutputTag
from pyflink.datastream.functions import AggregateFunction, ProcessFunction, ProcessWindowFunction
from pyflink.datastream.window import TumblingEventTimeWindows

LATE_METRICS = OutputTag("late-metrics", Types.STRING())


class Metric(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    id: str = Field(min_length=1)
    service: str = Field(min_length=1, max_length=128)
    timestamp_ms: int = Field(ge=0, le=253402300799999)
    requests: int = Field(gt=0, le=2**63 - 1)
    errors: int = Field(ge=0, le=2**63 - 1)

    @model_validator(mode="after")
    def check_counts(self):
        if self.errors > self.requests or not self.service.strip() or not self.id.strip():
            raise ValueError("Invalid metric counts or identity")
        return self


def parse_metric(line: str) -> str:
    generated_id = hashlib.sha256(line.encode("utf-8")).hexdigest()[:24]
    try:
        data = json.loads(line)
        if not isinstance(data, dict):
            raise TypeError("Expected a JSON object")
        data.setdefault("id", generated_id)
        event = Metric.model_validate(data).model_dump()
    except (TypeError, ValueError, ValidationError):
        event = {"id": generated_id, "text": line, "input_error": "invalid_input"}
    return json.dumps(event, ensure_ascii=False)


def metric_failure(record: str, error: str) -> str:
    event = json.loads(record)
    return json.dumps(
        {
            "id": event["id"],
            "job": "diagnosis",
            "text": event.get("text", record),
            "service": event.get("service", ""),
            "status": "failure",
            "result": {},
            "error": error,
            "attempts": 0,
        },
        ensure_ascii=False,
    )


class ValidMetrics(ProcessFunction):
    def __init__(self, failures):
        self.failures = failures

    def process_element(self, value, ctx):
        if json.loads(value).get("input_error"):
            yield self.failures, metric_failure(value, "invalid_input")
        else:
            yield value


class MetricTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return json.loads(value)["timestamp_ms"]


class MetricAggregate(AggregateFunction):
    def create_accumulator(self):
        return 0, 0, 0

    def add(self, value, accumulator):
        event = json.loads(value)
        requests, errors, samples = accumulator
        return requests + event["requests"], errors + event["errors"], samples + 1

    def get_result(self, accumulator):
        return accumulator

    def merge(self, a, b):
        return tuple(x + y for x, y in zip(a, b))


class AlertWindow(ProcessWindowFunction):
    def __init__(self, error_rate_threshold: float, min_requests: int):
        self.error_rate_threshold = error_rate_threshold
        self.min_requests = min_requests

    def process(self, key, context, elements):
        requests, errors, samples = next(iter(elements))
        error_rate = errors / requests
        if requests < self.min_requests or error_rate < self.error_rate_threshold:
            return
        window = context.window()
        alert = {
            "id": f"{key}:{window.start}:{window.end}",
            "service": key,
            "window_start_ms": window.start,
            "window_end_ms": window.end,
            "requests": requests,
            "errors": errors,
            "samples": samples,
            "error_rate": error_rate,
            "threshold": self.error_rate_threshold,
        }
        yield json.dumps(
            {**alert, "text": json.dumps(alert, ensure_ascii=False)}, ensure_ascii=False
        )


def aggregate_alerts(
    records, failures, window_seconds, watermark_delay_ms, threshold, min_requests
):
    valid = (
        records.process(ValidMetrics(failures), output_type=Types.STRING())
        .name("validate-metrics")
        .uid("validate-metrics-v1")
    )
    timed = valid.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_millis(watermark_delay_ms))
        .with_idleness(Duration.of_seconds(5))
        # PyFlink with_idleness() returns a new strategy; attach the Python assigner last.
        .with_timestamp_assigner(MetricTimestampAssigner())
    )
    alerts = (
        timed.key_by(lambda value: json.loads(value)["service"], key_type=Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.seconds(window_seconds)))
        .side_output_late_data(LATE_METRICS)
        .aggregate(
            MetricAggregate(), AlertWindow(threshold, min_requests), output_type=Types.STRING()
        )
        .name("metric-windows")
        .uid("metric-windows-v1")
    )
    rejected = valid.get_side_output(failures).union(
        alerts.get_side_output(LATE_METRICS).map(
            lambda value: metric_failure(value, "late_metric"), output_type=Types.STRING()
        )
    )
    return alerts, rejected
