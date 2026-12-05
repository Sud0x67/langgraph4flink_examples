"""Exercise the real SDK through a local HTTP transport, without external credentials."""

import json

import httpx
import openai
import pytest

from common.config import DEFAULT_BASE_URL
from common.llm import LLMFailure, ModelClient
from jobs.translation import PROMPT, Translation


def completion(
    content='{"success":true,"translation":"你好","reason":""}', finish_reason="stop", refusal=None
):
    return {
        "id": "test-completion",
        "object": "chat.completion",
        "created": 0,
        "model": "glm-5.3",
        "choices": [
            {
                "index": 0,
                "finish_reason": finish_reason,
                "message": {"role": "assistant", "content": content, "refusal": refusal},
            }
        ],
    }


def make_client(monkeypatch, handler):
    monkeypatch.setenv("OPENAI_API_KEY", "test-api-key")
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)
    monkeypatch.delenv("OPENAI_MODEL", raising=False)
    constructor = openai.OpenAI
    monkeypatch.setattr(
        openai,
        "OpenAI",
        lambda **kwargs: constructor(
            http_client=httpx.Client(transport=httpx.MockTransport(handler)), **kwargs
        ),
    )
    return ModelClient()


def test_openai_protocol_endpoint_auth_and_structured_result(monkeypatch):
    def handle(request):
        assert str(request.url) == DEFAULT_BASE_URL + "/chat/completions"
        assert request.method == "POST"
        assert request.headers["authorization"] == "Bearer test-api-key"
        body = json.loads(request.content)
        assert body["model"] == "glm-5.3"
        assert [message["role"] for message in body["messages"]] == ["system", "user"]
        assert json.loads(body["messages"][1]["content"])["text"] == "Hello"
        assert "success" in body["messages"][0]["content"]
        return httpx.Response(200, json=completion())

    client = make_client(monkeypatch, handle)
    try:
        result = client.generate(
            PROMPT, {"text": "Hello", "target_language": "Chinese"}, Translation
        )
        assert result.success and result.translation == "你好"
    finally:
        client.close()


@pytest.mark.parametrize(
    "body,error",
    [
        (completion(content="invalid JSON"), "invalid_model_output"),
        (completion(content=None), "invalid_model_output"),
        (completion(finish_reason="length"), "incomplete_model_response"),
        (completion(refusal="cannot comply"), "model_refused"),
        ({**completion(), "choices": []}, "invalid_model_output"),
    ],
)
def test_invalid_or_incomplete_responses_reach_failure_contract(monkeypatch, body, error):
    client = make_client(monkeypatch, lambda request: httpx.Response(200, json=body))
    try:
        with pytest.raises(LLMFailure, match=f"^{error}$"):
            client.generate(PROMPT, {"text": "Hello"}, Translation)
    finally:
        client.close()


def test_provider_error_is_sanitized_and_sdk_does_not_retry(monkeypatch):
    attempts = []

    def handle(request):
        attempts.append(request)
        return httpx.Response(429, json={"error": {"message": "secret-provider-body"}})

    client = make_client(monkeypatch, handle)
    try:
        with pytest.raises(LLMFailure, match="^provider_error_429$"):
            client.generate(PROMPT, {"text": "Hello"}, Translation)
        assert len(attempts) == 1
    finally:
        client.close()


def test_missing_key_is_rejected_before_constructing_client(monkeypatch):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(ValueError, match="OPENAI_API_KEY"):
        ModelClient()
