"""Deterministic model responses used only by offline tests."""

from common.llm import LLMFailure


class FakeModel:
    def generate(self, instruction, data, schema):
        task = {
            "Translate": "translate",
            "Answer": "chat",
            "Classify": "classify",
            "Draft": "resolve",
        }[instruction.split()[0]]
        text = data["text"]
        if text == "api_error":
            raise LLMFailure("simulated_api_error")
        if text == "invalid_output":
            raise LLMFailure("invalid_model_output")
        if task == "translate":
            known = {
                "Hello, world!": "你好，世界！",
                "Good morning.": "早上好。",
                "Flink processes streaming data.": "Flink 处理流式数据。",
            }
            output = {
                "success": text != "refuse",
                "translation": known.get(text, "译文"),
                "reason": "simulated_refusal" if text == "refuse" else "",
            }
        elif task == "chat":
            name = next(
                (
                    m["content"].split("我叫", 1)[1].strip("。！ ")
                    for m in data["history"]
                    if m["role"] == "user" and "我叫" in m["content"]
                ),
                None,
            )
            output = {
                "answer": f"你叫{name}。" if "名字" in text and name else "你好，我会记住本次对话。"
            }
        elif task == "classify":
            category = (
                "billing"
                if any(w in text for w in ("退款", "发票", "refund"))
                else "technical"
                if any(w in text for w in ("错误", "故障", "error"))
                else "other"
            )
            output = {
                "category": category,
                "priority": "high" if "紧急" in text else "normal",
                "summary": text[:80],
            }
        else:
            output = {"answer": data["knowledge_base"]}
        return schema.model_validate(output)


def diagnosis_message(messages):
    """Choose the next tool from actual observations, using the OpenAI message format."""
    import json

    from langchain_core.messages import AIMessage

    alert = json.loads(next(m["content"] for m in reversed(messages) if m["role"] == "user"))
    call_names = {
        call["id"]: call["function"]["name"]
        for message in messages
        for call in message.get("tool_calls", [])
    }
    observations = {
        call_names[message["tool_call_id"]]: next(iter(json.loads(message["content"]).values()))
        for message in messages
        if message["role"] == "tool" and message["tool_call_id"] in call_names
    }

    def call(name, args):
        return AIMessage(
            content="",
            tool_calls=[{"id": f"call-{len(messages)}", "name": name, "args": args}],
        )

    if "query_error_logs" not in observations:
        return call("query_error_logs", {})
    logs = observations["query_error_logs"]
    if logs:
        pool_error = "ConnectionPoolTimeout" in logs[0]["message"]
        if pool_error and "get_recent_deployments" not in observations:
            return call("get_recent_deployments", {})
        if "search_runbook" not in observations:
            return call("search_runbook", {"query": "database pool" if pool_error else "upstream"})
    evidence = [row["id"] for rows in observations.values() for row in rows]
    return call(
        "Diagnosis",
        {
            "summary": f"{alert['service']} 错误率 {alert['error_rate']:.0%}",
            "probable_cause": logs[0]["message"] if logs else "缺少日志，无法确定原因",
            "evidence": evidence,
            "recommendations": ["核对日志和配置后由人工执行修复" if logs else "补充错误日志"],
            "needs_human": not bool(logs),
        },
    )
