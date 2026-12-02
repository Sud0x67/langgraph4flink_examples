import json
from types import SimpleNamespace

import httpx
import openai
import pytest
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, convert_to_openai_messages
from langchain_core.outputs import ChatGeneration, ChatResult
from pydantic import Field

from lg4flink.alerts import AlertWindow, MetricAggregate, parse_metric
from lg4flink.diagnosis import DiagnosisClient, DiagnosisWorkflow, build_diagnosis_agent
from lg4flink.graphs import graph_input
from tests.fakes import diagnosis_message
from tests.state_backend import make_saver


class DiagnosisModel(BaseChatModel):
    mode: str = "normal"
    calls: int = 0
    seen: list = Field(default_factory=list)

    @property
    def _llm_type(self):
        return "test-diagnosis"

    def bind_tools(self, tools, **kwargs):
        return self.bind(tools=tools, **kwargs)

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.calls += 1
        wire_messages = convert_to_openai_messages(messages)
        self.seen.append(wire_messages)
        if self.mode == "infrastructure":
            raise RuntimeError("infrastructure failure")
        if self.mode == "api_error" or (self.mode == "retry" and self.calls == 1):
            raise openai.RateLimitError(
                "sensitive-provider-body",
                response=httpx.Response(429, request=httpx.Request("POST", "https://test.invalid")),
                body=None,
            )
        if self.mode == "loop":
            message = AIMessage(
                content="",
                tool_calls=[{"id": str(self.calls), "name": "query_error_logs", "args": {}}],
            )
        elif self.mode == "empty":
            message = AIMessage(content="No diagnosis")
        elif self.mode == "invalid":
            message = AIMessage(
                content="", tool_calls=[{"id": "bad", "name": "Diagnosis", "args": {}}]
            )
        else:
            message = diagnosis_message(wire_messages)
            if self.mode == "invented" and message.tool_calls[0]["name"] == "Diagnosis":
                message.tool_calls[0]["args"]["evidence"] = ["invented-log"]
        return ChatResult(generations=[ChatGeneration(message=message)])


def alert(service="payment", start=1796263200000):
    return {
        "id": f"{service}:{start}:{start + 60000}",
        "service": service,
        "window_start_ms": start,
        "window_end_ms": start + 60000,
        "requests": 200,
        "errors": 30,
        "error_rate": 0.15,
    }


def invoke(workflow, saver, event):
    return saver.run(
        lambda: workflow.invoke(
            graph_input({"id": event["id"], "text": json.dumps(event)}),
            {"configurable": {"thread_id": "a"}},
            durability="sync",
        )
    )


@pytest.mark.parametrize(
    "service,names,status",
    [
        ("payment", ["query_error_logs", "get_recent_deployments", "search_runbook"], "success"),
        ("search", ["query_error_logs", "search_runbook"], "success"),
        ("inventory", ["query_error_logs"], "failure"),
    ],
)
def test_agent_selects_tools_from_observations(service, names, status):
    saver, _ = make_saver()
    try:
        model = DiagnosisModel()
        workflow = DiagnosisWorkflow(model, saver, 1)
        result = invoke(workflow, saver, alert(service))
        assert result["status"] == status
        assert [call["name"] for call in result["result"]["tool_calls"]] == names
        assert result["attempts"] == len(names) + 1
        if status == "success":
            assert all(call["status"] == "success" for call in result["result"]["tool_calls"])
            assert result["result"]["diagnosis"]["evidence"]
        else:
            assert result["error"] == "manual_review_required"
    finally:
        saver.close()


def test_agent_runs_without_flink():
    event = alert()
    result = build_diagnosis_agent(DiagnosisModel()).invoke(
        {"messages": [{"role": "user", "content": json.dumps(event)}]},
        context={"alert": event},
        config={"recursion_limit": 64},
    )
    assert result["structured_response"]["needs_human"] is False


def test_message_state_restores_and_next_window_has_fresh_context():
    saver, storage = make_saver()
    try:
        workflow = DiagnosisWorkflow(DiagnosisModel(), saver, 1)
        first = invoke(workflow, saver, alert())
        assert first["status"] == "success"
        snapshot = storage.snapshot()
    finally:
        saver.close()
    restored, _ = make_saver(snapshot=snapshot)
    try:
        state = restored.get_tuple({"configurable": {"thread_id": "a"}})
        assert isinstance(state.checkpoint["channel_values"]["messages"][1], AIMessage)
        assert isinstance(state.checkpoint["channel_values"]["structured_response"], dict)
        model = DiagnosisModel()
        result = invoke(DiagnosisWorkflow(model, restored, 1), restored, alert(start=1796263260000))
        assert result["error"] == "manual_review_required"
        assert len(model.seen[0]) == 2  # System prompt and only the new alert.
        assert result["result"]["diagnosis"]["evidence"] == []
    finally:
        restored.close()


@pytest.mark.parametrize(
    "mode,error,calls",
    [
        ("api_error", "provider_error_429", 1),
        ("loop", "agent_call_limit", 8),
        ("empty", "invalid_model_output", 1),
        ("invalid", "invalid_model_output", 1),
        ("invented", "manual_review_required", 4),
    ],
)
def test_agent_failures_are_bounded_and_safe(mode, error, calls):
    saver, _ = make_saver()
    try:
        model = DiagnosisModel(mode=mode)
        result = invoke(DiagnosisWorkflow(model, saver, 1), saver, alert())
        assert result["status"] == "failure"
        assert result["error"] == error
        assert result["attempts"] == calls
        assert "sensitive-provider-body" not in json.dumps(result)
    finally:
        saver.close()


def test_infrastructure_errors_propagate_to_flink():
    saver, _ = make_saver()
    try:
        with pytest.raises(RuntimeError, match="infrastructure failure"):
            invoke(
                DiagnosisWorkflow(DiagnosisModel(mode="infrastructure"), saver, 1), saver, alert()
            )
    finally:
        saver.close()


def test_retry_counts_each_model_attempt():
    saver, _ = make_saver()
    try:
        result = invoke(DiagnosisWorkflow(DiagnosisModel(mode="retry"), saver, 2), saver, alert())
        assert result["status"] == "success"
        assert result["attempts"] == 5  # Four model turns, with the first retried once.
    finally:
        saver.close()


def test_langchain_openai_adapter(openai_env):
    saver, _ = make_saver()
    client = DiagnosisClient()
    try:
        result = invoke(DiagnosisWorkflow(client.model, saver, 1), saver, alert())
        assert result["status"] == "success"
        assert len(openai_env) == 4
    finally:
        client.close()
        saver.close()


def test_metric_validation_and_weighted_window():
    aggregate = MetricAggregate()
    accumulator = aggregate.create_accumulator()
    for requests, errors in [(10, 5), (190, 5)]:
        record = parse_metric(
            json.dumps(
                {
                    "service": "payment",
                    "timestamp_ms": 1796263210000,
                    "requests": requests,
                    "errors": errors,
                }
            )
        )
        accumulator = aggregate.add(record, accumulator)
    context = SimpleNamespace(
        window=lambda: SimpleNamespace(start=1796263200000, end=1796263260000)
    )
    # Weighted error rate is 5%, not the 26.3% average of individual sample rates.
    assert list(AlertWindow(0.1, 100).process("payment", context, [accumulator])) == []
    rows = list(AlertWindow(0.05, 100).process("payment", context, [accumulator]))
    event = json.loads(rows[0])
    assert event["requests"] == 200 and event["samples"] == 2
    assert event["error_rate"] == 0.05
    assert list(AlertWindow(0.05, 201).process("payment", context, [accumulator])) == []
    for change in ({"errors": 201}, {"timestamp_ms": True}, {"requests": 0}, {"service": " "}):
        bad = json.loads(record) | change
        assert json.loads(parse_metric(json.dumps(bad)))["input_error"] == "invalid_input"
    for line in ("bad", "[]", "null"):
        assert json.loads(parse_metric(line))["input_error"] == "invalid_input"
