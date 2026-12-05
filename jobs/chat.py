"""List -> session-keyed conversation graph -> print. Run: python -m jobs.chat."""

from __future__ import annotations

import json
import sys
from contextlib import ExitStack
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, ConfigDict, Field
from pyflink.common import Configuration, Types
from pyflink.datastream import KeyedProcessFunction, StreamExecutionEnvironment

from common.checkpointers import Checkpointer
from common.config import job_parser, parse_settings
from common.llm import LLMFailure, ModelClient

EXAMPLES = [
    {"id": "c1", "session_id": "alice", "text": "你好，我叫小明。"},
    {"id": "c2", "session_id": "bob", "text": "你好，我叫小红。"},
    {"id": "c3", "session_id": "alice", "text": "我的名字是什么？"},
    {"id": "c4", "session_id": "bob", "text": "我的名字是什么？"},
    {"id": "c5", "session_id": "alice", "text": ""},
]
PROMPT = "Answer the latest user message in Chinese, using the conversation history."


class Answer(BaseModel):
    model_config = ConfigDict(extra="forbid")
    answer: str = Field(min_length=1)


class ChatState(TypedDict, total=False):
    id: str
    session_id: str
    text: str
    history: list[dict[str, str]]
    answer: str
    attempts: int
    status: str
    error: str


def graph_input(event):
    # Leave history absent so that the saver supplies the previous conversation.
    return {**event, "answer": "", "attempts": 0, "status": "processing", "error": ""}


def build_graph(client, saver, max_attempts=2, history_turns=10):
    def respond(state):
        if any(
            not isinstance(state.get(key), str) or not state[key].strip()
            for key in ("text", "session_id")
        ):
            return {"status": "failure", "error": "invalid_input"}
        attempts = state["attempts"] + 1
        history = state.get("history", [])[-2 * history_turns :]
        try:
            answer = client.generate(PROMPT, {"text": state["text"], "history": history}, Answer)
            history = history + [
                {"role": "user", "content": state["text"]},
                {"role": "assistant", "content": answer.answer},
            ]
            return {
                "answer": answer.answer,
                "history": history[-2 * history_turns :],
                "attempts": attempts,
                "status": "success",
                "error": "",
            }
        except LLMFailure as exc:
            return {"attempts": attempts, "status": "failure", "error": str(exc)}

    graph = StateGraph(ChatState)
    graph.add_node("respond", respond)
    graph.add_edge(START, "respond")
    graph.add_conditional_edges(
        "respond",
        lambda state: (
            "retry"
            if state["error"]
            and state["error"] != "invalid_input"
            and state["attempts"] < max_attempts
            else "done"
        ),
        {"retry": "respond", "done": END},
    )
    return graph.compile(checkpointer=saver)


class ChatOperator(KeyedProcessFunction):
    def __init__(self, settings):
        self.settings = settings

    def open(self, runtime_context):
        self.resources = ExitStack()
        try:
            self.client = ModelClient(self.settings.model)
            self.resources.callback(self.client.close)
            self.checkpoint = self.resources.enter_context(
                Checkpointer(
                    self.settings.checkpointer, runtime_context, self.settings.postgres_uri
                )
            )
            self.graph = build_graph(self.client, self.checkpoint.saver, self.settings.max_attempts)
        except BaseException:
            self.resources.close()
            raise

    def process_element(self, value, ctx):
        state = self.checkpoint.invoke(
            self.graph,
            graph_input(json.loads(value)),
            thread_id=self.settings.thread_id("chat", ctx.get_current_key()),
            config={"recursion_limit": 4 * self.settings.max_attempts + 8},
        )
        yield json.dumps(
            {key: value for key, value in state.items() if key != "history"}, ensure_ascii=False
        )

    def close(self):
        self.resources.close()


def main(argv=None):
    settings, _ = parse_settings(job_parser(__doc__), argv)
    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(settings.parallelism)
    if settings.checkpointer == "flink":
        env.enable_checkpointing(1000)
    # A single collection source preserves each session's input order before key_by.
    conversations = (
        env.from_collection(
            [json.dumps(event, ensure_ascii=False) for event in EXAMPLES], Types.STRING()
        )
        .key_by(lambda value: json.loads(value)["session_id"], key_type=Types.STRING())
        .process(ChatOperator(settings), output_type=Types.STRING())
        .name("conversation-graph")
    )
    conversations.print()
    print(
        f"checkpointer={settings.checkpointer} state_namespace={settings.state_namespace}",
        flush=True,
    )
    env.execute("chat-demo")


if __name__ == "__main__":
    main()
