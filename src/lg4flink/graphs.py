"""LangGraph workflows and a LangChain agent, built inside a PyFlink operator."""

from __future__ import annotations

from typing import TypedDict

from langgraph.graph import END, START, StateGraph

from lg4flink.llm import Answer, Classification, LLMFailure, ModelClient, Translation


class WorkflowState(TypedDict, total=False):
    event_id: str
    text: str
    target_language: str
    attempts: int
    error: str
    status: str
    result: dict
    history: list[dict[str, str]]
    classification: dict
    knowledge_base: str


KNOWLEDGE_BASE = {
    "billing": "退款申请请提供订单号，客服核实后处理；发票问题请提供抬头与税号。",
    "technical": "请提供错误码、发生时间和版本号，尝试重启客户端；仍失败则转技术支持。",
}


def graph_input(event: dict) -> WorkflowState:
    # Explicitly reset per-event fields; only chat history persists across events.
    return {
        "event_id": event["id"],
        "text": event["text"],
        "target_language": event.get("target_language", "Chinese"),
        "attempts": 0,
        "error": "",
        "status": "processing",
        "result": {},
        "classification": {},
        "knowledge_base": "",
    }


def build_graph(
    job: str, client: ModelClient, saver, max_attempts: int = 2, history_turns: int = 10
):
    if job == "diagnosis":
        from lg4flink.diagnosis import DiagnosisWorkflow

        return DiagnosisWorkflow(client.model, saver, max_attempts)
    builder = StateGraph(WorkflowState)

    def failed(state):
        return {"status": "failure", "result": {"reason": state["error"] or "model_refused"}}

    def retry_or_fail(state):
        if not state["error"]:
            return "success"
        return "retry" if state["attempts"] < max_attempts else "failure"

    def translate(state):
        attempts = state["attempts"] + 1
        try:
            output = client.generate(
                "translate",
                {"text": state["text"], "target_language": state["target_language"]},
                Translation,
            )
            if not output.success or not output.translation.strip():
                raise LLMFailure("translation_rejected_or_empty")
            return {"attempts": attempts, "error": "", "result": output.model_dump()}
        except LLMFailure as exc:
            return {"attempts": attempts, "error": str(exc)}

    def chat(state):
        attempts = state["attempts"] + 1
        history = state.get("history", [])[-2 * history_turns :]
        try:
            output = client.generate(
                "chat",
                {"text": state["text"], "history": history},
                Answer,
            )
            history = history + [
                {"role": "user", "content": state["text"]},
                {"role": "assistant", "content": output.answer},
            ]
            return {
                "attempts": attempts,
                "error": "",
                "result": output.model_dump(),
                "history": history[-2 * history_turns :],
            }
        except LLMFailure as exc:
            return {"attempts": attempts, "error": str(exc)}

    def classify(state):
        attempts = state["attempts"] + 1
        try:
            output = client.generate("classify", {"text": state["text"]}, Classification)
            return {"attempts": attempts, "error": "", "classification": output.model_dump()}
        except LLMFailure as exc:
            return {"attempts": attempts, "error": str(exc)}

    def lookup(state):
        category = state["classification"]["category"]
        return {"knowledge_base": KNOWLEDGE_BASE[category], "attempts": 0}

    def resolve(state):
        attempts = state["attempts"] + 1
        try:
            output = client.generate(
                "resolve",
                {"text": state["text"], "knowledge_base": state["knowledge_base"]},
                Answer,
            )
            return {
                "attempts": attempts,
                "error": "",
                "result": {**state["classification"], **output.model_dump()},
            }
        except LLMFailure as exc:
            return {"attempts": attempts, "error": str(exc)}

    builder.add_node("failure", failed)
    builder.add_node("success", lambda state: {"status": "success"})
    if job in ("translation", "chat"):
        node = translate if job == "translation" else chat
        builder.add_node("call_model", node)
        builder.add_edge(START, "call_model")
        builder.add_conditional_edges(
            "call_model",
            retry_or_fail,
            {"success": "success", "retry": "call_model", "failure": "failure"},
        )
    elif job == "triage":
        builder.add_node("classify", classify)
        builder.add_node("lookup_tool", lookup)
        builder.add_node("resolve", resolve)
        builder.add_node(
            "manual_review",
            lambda state: {
                "status": "failure",
                "error": "manual_review_required",
                "result": {**state["classification"], "reason": "manual_review_required"},
            },
        )
        builder.add_edge(START, "classify")
        builder.add_conditional_edges(
            "classify",
            retry_or_fail,
            {"success": "route", "retry": "classify", "failure": "failure"},
        )
        builder.add_node("route", lambda state: {})
        builder.add_conditional_edges(
            "route",
            lambda state: (
                "manual_review" if state["classification"]["category"] == "other" else "lookup_tool"
            ),
        )
        builder.add_edge("lookup_tool", "resolve")
        builder.add_conditional_edges(
            "resolve",
            retry_or_fail,
            {"success": "success", "retry": "resolve", "failure": "failure"},
        )
        builder.add_edge("manual_review", END)
    else:
        raise ValueError(f"Unknown job: {job}")
    builder.add_edge("success", END)
    builder.add_edge("failure", END)
    return builder.compile(checkpointer=saver)
