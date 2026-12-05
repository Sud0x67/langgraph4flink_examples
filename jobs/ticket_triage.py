"""List -> ticket classification/routing/reply graph -> print."""

from __future__ import annotations

import json
import sys
from contextlib import ExitStack
from typing import Literal, TypedDict

from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, ConfigDict, Field
from pyflink.common import Configuration, Types
from pyflink.datastream import KeyedProcessFunction, StreamExecutionEnvironment

from common.checkpointers import Checkpointer
from common.config import job_parser, parse_settings
from common.llm import LLMFailure, ModelClient

EXAMPLES = [
    {"id": "s1", "text": "我的订单需要退款，订单号 A123。"},
    {"id": "s2", "text": "紧急：客户端出现错误 503，无法登录。"},
    {"id": "s3", "text": "我想咨询贵公司的招聘机会。"},
    {"id": "s4", "text": ""},
]
KNOWLEDGE_BASE = {
    "billing": "退款申请请提供订单号，客服核实后处理；发票问题请提供抬头与税号。",
    "technical": "请提供错误码、发生时间和版本号，尝试重启客户端；仍失败则转技术支持。",
}
CLASSIFY_PROMPT = (
    "Classify this customer support ticket as billing, technical or other. "
    "Choose its priority and summarize it in Chinese."
)
REPLY_PROMPT = (
    "Draft a concise Chinese support response using only the supplied knowledge_base text. "
    "Do not invent company policy."
)


class Classification(BaseModel):
    model_config = ConfigDict(extra="forbid")
    category: Literal["billing", "technical", "other"]
    priority: Literal["low", "normal", "high"]
    summary: str = Field(min_length=1)


class Reply(BaseModel):
    model_config = ConfigDict(extra="forbid")
    answer: str = Field(min_length=1)


class TicketState(TypedDict, total=False):
    id: str
    text: str
    classification: dict
    knowledge_base: str
    answer: str
    classification_attempts: int
    reply_attempts: int
    status: str
    error: str


def graph_input(event):
    return {
        **event,
        "classification": {},
        "knowledge_base": "",
        "answer": "",
        "classification_attempts": 0,
        "reply_attempts": 0,
        "status": "processing",
        "error": "",
    }


def build_graph(client, saver, max_attempts=2):
    def classify(state):
        if not isinstance(state.get("text"), str) or not state["text"].strip():
            return {"status": "failure", "error": "invalid_input"}
        attempts = state["classification_attempts"] + 1
        try:
            result = client.generate(CLASSIFY_PROMPT, {"text": state["text"]}, Classification)
            return {
                "classification": result.model_dump(),
                "classification_attempts": attempts,
                "error": "",
            }
        except LLMFailure as exc:
            return {"classification_attempts": attempts, "error": str(exc), "status": "failure"}

    def route(state):
        if state["error"]:
            if (
                state["error"] != "invalid_input"
                and state["classification_attempts"] < max_attempts
            ):
                return "classify"
            return END
        return "manual_review" if state["classification"]["category"] == "other" else "lookup"

    def lookup(state):
        return {"knowledge_base": KNOWLEDGE_BASE[state["classification"]["category"]]}

    def reply(state):
        attempts = state["reply_attempts"] + 1
        try:
            result = client.generate(
                REPLY_PROMPT,
                {"text": state["text"], "knowledge_base": state["knowledge_base"]},
                Reply,
            )
            return {
                "answer": result.answer,
                "reply_attempts": attempts,
                "status": "success",
                "error": "",
            }
        except LLMFailure as exc:
            return {"reply_attempts": attempts, "status": "failure", "error": str(exc)}

    graph = StateGraph(TicketState)
    graph.add_node("classify", classify)
    graph.add_node("lookup", lookup)
    graph.add_node("reply", reply)
    graph.add_node(
        "manual_review",
        lambda state: {
            "status": "manual_review",
            "error": "manual_review_required",
        },
    )
    graph.add_edge(START, "classify")
    graph.add_conditional_edges("classify", route, ["classify", "lookup", "manual_review", END])
    graph.add_edge("lookup", "reply")
    graph.add_conditional_edges(
        "reply",
        lambda state: "reply" if state["error"] and state["reply_attempts"] < max_attempts else END,
        ["reply", END],
    )
    graph.add_edge("manual_review", END)
    return graph.compile(checkpointer=saver)


class TicketOperator(KeyedProcessFunction):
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
            thread_id=self.settings.thread_id("ticket_triage", ctx.get_current_key()),
            config={"recursion_limit": 4 * self.settings.max_attempts + 8},
        )
        yield json.dumps(state, ensure_ascii=False)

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
    tickets = (
        env.from_collection(
            [json.dumps(event, ensure_ascii=False) for event in EXAMPLES], Types.STRING()
        )
        .key_by(lambda value: json.loads(value)["id"], key_type=Types.STRING())
        .process(TicketOperator(settings), output_type=Types.STRING())
        .name("ticket-triage-graph")
    )
    tickets.print()
    print(
        f"checkpointer={settings.checkpointer} state_namespace={settings.state_namespace}",
        flush=True,
    )
    env.execute("ticket-triage-demo")


if __name__ == "__main__":
    main()
