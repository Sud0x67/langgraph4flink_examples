"""Business behavior against all three saver integrations, without a JVM."""

import uuid

import pytest

from common.checkpointers import Checkpointer
from jobs import chat, ticket_triage, translation
from tests.fakes import FakeModel
from tests.state_backend import MemoryState


@pytest.fixture(params=["flink", "memory", pytest.param("postgres", marks=pytest.mark.postgres)])
def checkpoint(request):
    storage = MemoryState() if request.param == "flink" else None
    uri = request.getfixturevalue("postgres_uri") if request.param == "postgres" else ""
    with Checkpointer(request.param, storage, uri) as cp:
        yield cp, storage, uuid.uuid4().hex


def invoke(checkpoint, graph, value, key="a"):
    cp, storage, namespace = checkpoint
    if storage is not None:
        storage.current_key = key
    return cp.invoke(graph, value, thread_id=f"{namespace}:{key}")


@pytest.mark.parametrize(
    "text,status,attempts",
    [
        ("Hello, world!", "success", 1),
        ("api_error", "failure", 2),
        ("refuse", "failure", 2),
        ("invalid_output", "failure", 2),
        ("", "failure", 0),
    ],
)
def test_translation_validation_and_retry(checkpoint, text, status, attempts):
    graph = translation.build_graph(FakeModel(), checkpoint[0].saver)
    result = invoke(checkpoint, graph, translation.graph_input({"id": "t", "text": text}))
    assert result["status"] == status
    assert result["attempts"] == attempts
    if status == "success":
        assert result["translation"] == "你好，世界！"
    assert (
        checkpoint[0]
        .saver.get_tuple({"configurable": {"thread_id": f"{checkpoint[2]}:a"}})
        .checkpoint["channel_values"]["status"]
        == status
    )


def test_chat_isolates_sessions_and_retains_history(checkpoint):
    graph = chat.build_graph(FakeModel(), checkpoint[0].saver)
    for key, name in [("alice", "小明"), ("bob", "小红")]:
        invoke(
            checkpoint,
            graph,
            chat.graph_input({"id": "1", "session_id": key, "text": f"我叫{name}。"}),
            key,
        )
    for key, name in [("alice", "小明"), ("bob", "小红")]:
        result = invoke(
            checkpoint,
            graph,
            chat.graph_input({"id": "2", "session_id": key, "text": "我的名字是什么？"}),
            key,
        )
        assert result["answer"] == f"你叫{name}。"
        assert len(result["history"]) == 4


def test_failed_chat_turn_does_not_append_history(checkpoint):
    graph = chat.build_graph(FakeModel(), checkpoint[0].saver)
    base = {"id": "1", "session_id": "alice", "text": "我叫小明。"}
    invoke(checkpoint, graph, chat.graph_input(base))
    for text in ("api_error", ""):
        failed = invoke(checkpoint, graph, chat.graph_input({**base, "id": "2", "text": text}))
        assert failed["status"] == "failure"
        assert failed["answer"] == ""
        assert len(failed["history"]) == 2
    result = invoke(
        checkpoint, graph, chat.graph_input({**base, "id": "3", "text": "我的名字是什么？"})
    )
    assert result["answer"] == "你叫小明。"


def test_chat_history_is_bounded(checkpoint):
    graph = chat.build_graph(FakeModel(), checkpoint[0].saver, history_turns=2)
    for i in range(4):
        result = invoke(
            checkpoint,
            graph,
            chat.graph_input({"id": str(i), "session_id": "alice", "text": f"message {i}"}),
        )
    assert len(result["history"]) == 4
    assert result["history"][0]["content"] == "message 2"


@pytest.mark.parametrize(
    "text,status,category",
    [
        ("申请退款", "success", "billing"),
        ("紧急错误 503", "success", "technical"),
        ("招聘咨询", "manual_review", "other"),
        ("", "failure", None),
    ],
)
def test_ticket_routes_and_local_knowledge(checkpoint, text, status, category):
    graph = ticket_triage.build_graph(FakeModel(), checkpoint[0].saver)
    result = invoke(checkpoint, graph, ticket_triage.graph_input({"id": "s", "text": text}))
    assert result["status"] == status
    if category:
        assert result["classification"]["category"] == category
    if status == "success":
        assert result["answer"] == ticket_triage.KNOWLEDGE_BASE[category]
    else:
        assert result["reply_attempts"] == 0


def test_ticket_retries_each_model_stage_independently(checkpoint):
    class FlakyModel(FakeModel):
        def __init__(self):
            self.seen = []

        def generate(self, instruction, data, schema):
            task = instruction.split()[0]
            self.seen.append(task)
            if self.seen.count(task) == 1:
                from common.llm import LLMFailure

                raise LLMFailure("transient")
            return super().generate(instruction, data, schema)

    graph = ticket_triage.build_graph(FlakyModel(), checkpoint[0].saver)
    result = invoke(checkpoint, graph, ticket_triage.graph_input({"id": "s", "text": "退款"}))
    assert result["status"] == "success"
    assert result["classification_attempts"] == result["reply_attempts"] == 2


def test_chat_restores_flink_keyed_snapshot():
    storage = MemoryState()
    with Checkpointer("flink", storage) as cp:
        graph = chat.build_graph(FakeModel(), cp.saver)
        cp.invoke(
            graph,
            chat.graph_input({"id": "1", "session_id": "a", "text": "我叫小明。"}),
            thread_id="a",
        )
        snapshot = storage.snapshot()
    with Checkpointer("flink", MemoryState(snapshot)) as cp:
        result = cp.invoke(
            chat.build_graph(FakeModel(), cp.saver),
            chat.graph_input({"id": "2", "session_id": "a", "text": "我的名字是什么？"}),
            thread_id="a",
        )
        assert result["answer"] == "你叫小明。"


@pytest.mark.postgres
def test_chat_persists_across_postgres_connections(postgres_uri):
    thread = uuid.uuid4().hex
    with Checkpointer("postgres", postgres_uri=postgres_uri) as cp:
        cp.invoke(
            chat.build_graph(FakeModel(), cp.saver),
            chat.graph_input({"id": "1", "session_id": "a", "text": "我叫小明。"}),
            thread_id=thread,
        )
    with Checkpointer("postgres", postgres_uri=postgres_uri) as cp:
        result = cp.invoke(
            chat.build_graph(FakeModel(), cp.saver),
            chat.graph_input({"id": "2", "session_id": "a", "text": "我的名字是什么？"}),
            thread_id=thread,
        )
        assert result["answer"] == "你叫小明。"
