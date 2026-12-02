import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from lg4flink.llm import Answer, Classification, Translation
from tests.fakes import FakeModel


@pytest.fixture
def openai_env(monkeypatch):
    """Let real Flink workers use the real OpenAI SDK against a test-only HTTP server."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            instruction = request["messages"][0]["content"].split()[0]
            task, schema = {
                "Translate": ("translate", Translation),
                "Answer": ("chat", Answer),
                "Classify": ("classify", Classification),
                "Draft": ("resolve", Answer),
            }[instruction]
            data = json.loads(request["messages"][1]["content"])
            output = FakeModel().generate(task, data, schema)
            body = json.dumps(
                {
                    "id": "test-completion",
                    "object": "chat.completion",
                    "created": 0,
                    "model": "glm-5.3",
                    "choices": [
                        {
                            "index": 0,
                            "finish_reason": "stop",
                            "message": {"role": "assistant", "content": output.model_dump_json()},
                        }
                    ],
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        monkeypatch.setenv("OPENAI_API_KEY", "test-api-key")
        monkeypatch.setenv("OPENAI_BASE_URL", f"http://127.0.0.1:{server.server_port}/v1")
        monkeypatch.setenv("OPENAI_MODEL", "glm-5.3")
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield
        finally:
            server.shutdown()
            thread.join(timeout=5)
