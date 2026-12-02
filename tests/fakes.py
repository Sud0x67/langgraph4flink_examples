"""Deterministic model responses used only by offline tests."""

from lg4flink.llm import LLMFailure


class FakeModel:
    def generate(self, task, data, schema):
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
