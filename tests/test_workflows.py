import json
from typing import TypedDict

import pytest
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from lg4flink.graphs import build_graph, graph_input
from lg4flink.operator import parse_record, record_key
from tests.fakes import FakeModel
from tests.state_backend import ManagedGraph, make_saver


def setup(job="translation", thread="a", snapshot=None):
    saver, storage = make_saver(thread, snapshot)
    return (
        saver,
        ManagedGraph(build_graph(job, FakeModel(), saver), saver, storage),
        {"configurable": {"thread_id": thread}},
    )


@pytest.mark.parametrize(
    "simulation,expected",
    [
        ("", "success"),
        ("api_error", "failure"),
        ("refuse", "failure"),
        ("invalid_output", "failure"),
    ],
)
def test_translation_routing_and_retry(simulation, expected):
    saver, graph, config = setup()
    result = graph.invoke(
        graph_input({"id": "t", "text": simulation or "Hello, world!"}),
        config,
        durability="sync",
    )
    assert result["status"] == expected
    assert result["attempts"] == (1 if expected == "success" else 2)
    history = list(saver.list(config))
    assert len(history) >= 4
    assert history[0].parent_config


def test_snapshot_restore_and_key_isolation():
    saver, graph, config = setup("chat")
    graph.invoke(graph_input({"id": "1", "text": "我叫小明。"}), config, durability="sync")
    first = graph.storage.snapshot()
    # Reuse the operator for a different Flink key.
    graph.storage.current_key = "b"
    saver.bind("b")
    bob = {"configurable": {"thread_id": "b"}}
    result = graph.invoke(graph_input({"id": "2", "text": "我的名字是什么？"}), bob)
    assert "小明" not in result["result"]["answer"]
    # New process, same managed keyed-state checkpoint.
    restored, graph, config = setup("chat", snapshot=first)
    result = graph.invoke(graph_input({"id": "3", "text": "我的名字是什么？"}), config)
    assert result["result"]["answer"] == "你叫小明。"
    assert len(result["history"]) == 4
    assert restored.get_tuple(config).checkpoint["channel_values"]["event_id"] == "3"
    with pytest.raises(ValueError, match="do not match"):
        restored.bind("different-key")


def test_external_cursor_forks_from_flink_consistent_checkpoint():
    _, graph, config = setup("chat")
    graph.invoke(graph_input({"id": "1", "text": "我叫小明。"}), config)
    committed_cursor = graph.get_state(config).config
    graph.invoke(graph_input({"id": "2", "text": "我叫未来的人。"}), config)
    # Emulate a Flink rollback with a database that already contains later steps.
    result = graph.invoke(graph_input({"id": "3", "text": "我的名字是什么？"}), committed_cursor)
    assert result["result"]["answer"] == "你叫小明。"


def test_forks_keep_independent_channel_values_after_restore():
    class State(TypedDict):
        value: list[str]

    builder = StateGraph(State)
    builder.add_node("echo", lambda state: {"value": state["value"]})
    builder.add_edge(START, "echo")
    builder.add_edge("echo", END)
    saver, storage = make_saver("a")
    config = {"configurable": {"thread_id": "a"}}
    graph = ManagedGraph(builder.compile(checkpointer=saver), saver)
    try:
        graph.invoke({"value": ["root"]}, config)
        root = graph.get_state(config).config
        graph.invoke({"value": ["branch-a"]}, root)
        branch_a = graph.get_state(config).config
        graph.invoke({"value": ["branch-b"]}, root)
        branch_b = graph.get_state(config).config
        restored, _ = make_saver("a", storage.snapshot())
        try:
            graph = ManagedGraph(builder.compile(checkpointer=restored), restored)
            assert graph.get_state(root).values["value"] == ["root"]
            assert graph.get_state(branch_a).values["value"] == ["branch-a"]
            assert graph.get_state(branch_b).values["value"] == ["branch-b"]
        finally:
            restored.close()
    finally:
        saver.close()


@pytest.mark.parametrize(
    "text,status,category",
    [
        ("申请退款", "success", "billing"),
        ("紧急错误 503", "success", "technical"),
        ("招聘咨询", "failure", "other"),
    ],
)
def test_triage_tool_and_manual_route(text, status, category):
    _, graph, config = setup("triage")
    result = graph.invoke(graph_input({"id": "1", "text": text}), config)
    assert result["status"] == status
    assert result["result"]["category"] == category
    if status == "success":
        assert result["result"]["answer"] == result["knowledge_base"]


def test_pending_writes_survive_failure_and_restore():
    class State(TypedDict, total=False):
        a: int
        b: int

    calls = {"a": 0, "b": 0}

    def successful(state):
        calls["a"] += 1
        return {"a": 1}

    def flaky(state):
        calls["b"] += 1
        if calls["b"] == 1:
            raise RuntimeError("transient infrastructure failure")
        return {"b": 2}

    def compile_graph(saver):
        builder = StateGraph(State)
        builder.add_node("successful", successful)
        builder.add_node("flaky", flaky)
        for node in ("successful", "flaky"):
            builder.add_edge(START, node)
            builder.add_edge(node, END)
        return ManagedGraph(builder.compile(checkpointer=saver), saver)

    saver, storage = make_saver("thread")
    config = {"configurable": {"thread_id": "thread"}}
    with pytest.raises(RuntimeError, match="transient"):
        compile_graph(saver).invoke({}, config, durability="sync")
    assert saver.get_tuple(config).pending_writes
    restored, _ = make_saver("thread", storage.snapshot())
    result = compile_graph(restored).invoke(None, config, durability="sync")
    assert result == {"a": 1, "b": 2}
    assert calls == {"a": 1, "b": 2}  # The already successful node is not rerun.


def test_interrupt_resume_namespace_and_metadata():
    class State(TypedDict):
        value: str

    builder = StateGraph(State)
    builder.add_node("approve", lambda state: {"value": interrupt("approve?")})
    builder.add_edge(START, "approve")
    builder.add_edge("approve", END)
    saver, storage = make_saver("a")
    config = {
        "configurable": {"thread_id": "a", "checkpoint_ns": ""},
        "metadata": {"tenant": "demo"},
    }
    ManagedGraph(builder.compile(checkpointer=saver), saver).invoke({"value": "initial"}, config)
    restored, _ = make_saver("a", storage.snapshot())
    result = ManagedGraph(builder.compile(checkpointer=restored), restored).invoke(
        Command(resume="approved"), config
    )
    assert result["value"] == "approved"
    checkpoints = list(restored.list(config, filter={"tenant": "demo"}))
    assert checkpoints
    assert len(list(restored.list(config, limit=1))) == 1
    assert list(restored.list(config, limit=0)) == []
    assert next(restored.list(config, before=checkpoints[0].config)).config == checkpoints[1].config
    restored.delete_thread("a")
    assert restored.get_tuple(config) is None


def test_parser_and_keys():
    assert json.loads(parse_record("hello", "translation"))["text"] == "hello"
    for line in ("{", "[]", '{"text":""}', '{"id":42,"text":"hello"}'):
        assert json.loads(parse_record(line, "translation"))["input_error"] == "invalid_input"
    assert json.loads(parse_record("hello", "chat"))["input_error"] == "invalid_input"
    assert (
        record_key(parse_record('{"id":"e","session_id":"s","text":"hi"}', "chat"), "chat") == "s"
    )
