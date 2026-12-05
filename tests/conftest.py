import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from jobs.chat import Answer
from jobs.ticket_triage import Classification
from jobs.translation import Translation
from tests.fakes import FakeModel, diagnosis_message


@pytest.fixture(scope="session")
def postgres_uri():
    uri = os.getenv("TEST_POSTGRES_URI")
    if not uri:
        pytest.skip("Set TEST_POSTGRES_URI to a disposable PostgreSQL test database")
    from langgraph.checkpoint.postgres import PostgresSaver

    with PostgresSaver.from_conn_string(uri) as saver:
        saver.setup()
    return uri


@pytest.fixture
def openai_env(monkeypatch):
    """Let real Flink workers use the real OpenAI SDK against a test-only HTTP server."""
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append(request)
            if any(t["function"]["name"] == "Diagnosis" for t in request.get("tools", [])):
                from langchain_core.messages import convert_to_openai_messages

                message = convert_to_openai_messages(diagnosis_message(request["messages"]))
                finish_reason = "tool_calls"
            else:
                instruction = request["messages"][0]["content"].split()[0]
                schema = {
                    "Translate": Translation,
                    "Answer": Answer,
                    "Classify": Classification,
                    "Draft": Answer,
                }[instruction]
                data = json.loads(request["messages"][1]["content"])
                output = FakeModel().generate(request["messages"][0]["content"], data, schema)
                message = {"role": "assistant", "content": output.model_dump_json()}
                finish_reason = "stop"
            body = json.dumps(
                {
                    "id": "test-completion",
                    "object": "chat.completion",
                    "created": 0,
                    "model": "glm-5.3",
                    "choices": [
                        {
                            "index": 0,
                            "finish_reason": finish_reason,
                            "message": message,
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
            yield requests
        finally:
            server.shutdown()
            thread.join(timeout=5)
