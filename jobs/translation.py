"""List -> keyed translation graph -> print. Run: python -m jobs.translation."""

from __future__ import annotations

import json
import sys
from contextlib import ExitStack
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, ConfigDict
from pyflink.common import Configuration, Types
from pyflink.datastream import KeyedProcessFunction, StreamExecutionEnvironment

from common.checkpointers import Checkpointer
from common.config import job_parser, parse_settings
from common.llm import LLMFailure, ModelClient

EXAMPLES = [
    {"id": "t1", "text": "Hello, world!", "target_language": "Chinese"},
    {"id": "t2", "text": "Good morning.", "target_language": "Chinese"},
    {"id": "t3", "text": "Flink processes streaming data.", "target_language": "Chinese"},
    {"id": "t4", "text": "", "target_language": "Chinese"},
]
PROMPT = (
    "Translate text to target_language. If impossible, set success=false and explain in reason. "
    "Do not claim success on empty or untranslated text."
)


class Translation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    success: bool
    translation: str
    reason: str = ""


class TranslationState(TypedDict, total=False):
    id: str
    text: str
    target_language: str
    translation: str
    attempts: int
    status: str
    error: str


def graph_input(event):
    return {
        **event,
        "target_language": event.get("target_language", "Chinese"),
        "translation": "",
        "attempts": 0,
        "status": "processing",
        "error": "",
    }


def build_graph(client, saver, max_attempts=2):
    def translate(state):
        if any(
            not isinstance(state.get(key), str) or not state[key].strip()
            for key in ("text", "target_language")
        ):
            return {"status": "failure", "error": "invalid_input"}
        attempts = state["attempts"] + 1
        try:
            answer = client.generate(
                PROMPT,
                {"text": state["text"], "target_language": state["target_language"]},
                Translation,
            )
            if not answer.success or not answer.translation.strip():
                raise LLMFailure("translation_rejected_or_empty")
            return {
                "translation": answer.translation,
                "attempts": attempts,
                "status": "success",
                "error": "",
            }
        except LLMFailure as exc:
            return {"attempts": attempts, "status": "failure", "error": str(exc)}

    def route(state):
        return (
            "retry"
            if state["error"]
            and state["error"] != "invalid_input"
            and state["attempts"] < max_attempts
            else "done"
        )

    graph = StateGraph(TranslationState)
    graph.add_node("translate", translate)
    graph.add_edge(START, "translate")
    graph.add_conditional_edges("translate", route, {"retry": "translate", "done": END})
    return graph.compile(checkpointer=saver)


class TranslationOperator(KeyedProcessFunction):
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
            thread_id=self.settings.thread_id("translation", ctx.get_current_key()),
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
    translations = (
        env.from_collection(
            [json.dumps(event, ensure_ascii=False) for event in EXAMPLES], Types.STRING()
        )
        .key_by(lambda value: json.loads(value)["id"], key_type=Types.STRING())
        .process(TranslationOperator(settings), output_type=Types.STRING())
        .name("translation-graph")
    )
    translations.print()
    print(
        f"checkpointer={settings.checkpointer} state_namespace={settings.state_namespace}",
        flush=True,
    )
    env.execute("translation-demo")


if __name__ == "__main__":
    main()
