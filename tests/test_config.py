"""Configuration precedence and explicit settings transported to workers."""

import pytest

from common import config
from common.checkpointers import Checkpointer


def test_dotenv_loaded_from_project_root_and_cli_overrides_env(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "PROJECT_ROOT", tmp_path)
    for key in (
        "OPENAI_API_KEY",
        "OPENAI_MODEL",
        "OPENAI_BASE_URL",
        "CHECKPOINTER",
        "PARALLELISM",
        "LLM_MAX_ATTEMPTS",
        "STATE_NAMESPACE",
        "LLM_TIMEOUT_SECONDS",
        "LLM_MAX_TOKENS",
    ):
        monkeypatch.delenv(key, raising=False)
    (tmp_path / ".env").write_text(
        "OPENAI_API_KEY=dotenv-key\nOPENAI_MODEL=dotenv-model\n"
        "OPENAI_BASE_URL=http://localhost:9000/v1\nCHECKPOINTER=memory\n"
        "PARALLELISM=2\nLLM_MAX_ATTEMPTS=3\nSTATE_NAMESPACE=dotenv-demo\n"
    )
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    monkeypatch.setenv("OPENAI_MODEL", "environment-model")
    settings, _ = config.parse_settings(config.job_parser("test"), ["--checkpointer", "flink"])
    assert settings.checkpointer == "flink"
    assert settings.parallelism == 2 and settings.max_attempts == 3
    assert settings.state_namespace == "dotenv-demo"
    assert settings.model.model == "environment-model"
    assert settings.model.api_key == "dotenv-key"
    assert settings.model.base_url == "http://localhost:9000/v1"
    assert "dotenv-key" not in repr(settings)


def test_default_is_flink_and_namespace_is_fresh(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "PROJECT_ROOT", tmp_path)
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.delenv("CHECKPOINTER", raising=False)
    monkeypatch.delenv("STATE_NAMESPACE", raising=False)
    first, _ = config.parse_settings(config.job_parser("test"), [])
    second, _ = config.parse_settings(config.job_parser("test"), [])
    assert first.checkpointer == "flink"
    assert first.state_namespace != second.state_namespace
    assert first.thread_id("chat", "alice") != first.thread_id("translation", "alice")


@pytest.mark.parametrize(
    "variable,value,message",
    [
        ("OPENAI_API_KEY", "", "OPENAI_API_KEY"),
        ("CHECKPOINTER", "unknown", "CHECKPOINTER"),
        ("PARALLELISM", "0", "parallelism"),
        ("LLM_MAX_ATTEMPTS", "11", "max-attempts"),
        ("LLM_TIMEOUT_SECONDS", "nan", "LLM_TIMEOUT_SECONDS"),
        ("LLM_MAX_TOKENS", "0", "LLM_MAX_TOKENS"),
    ],
)
def test_invalid_settings_fail_before_starting_flink(
    tmp_path, monkeypatch, capsys, variable, value, message
):
    monkeypatch.setattr(config, "PROJECT_ROOT", tmp_path)
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.setenv(variable, value)
    with pytest.raises(SystemExit, match="2"):
        config.parse_settings(config.job_parser("test"), [])
    assert message in capsys.readouterr().err


def test_postgres_requires_uri(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(config, "PROJECT_ROOT", tmp_path)
    monkeypatch.setenv("OPENAI_API_KEY", "test-key")
    monkeypatch.delenv("POSTGRES_URI", raising=False)
    with pytest.raises(SystemExit):
        config.parse_settings(config.job_parser("test"), ["--checkpointer", "postgres"])
    assert "POSTGRES_URI" in capsys.readouterr().err


def test_memory_saver_is_local_to_its_lifecycle():
    with Checkpointer("memory") as first, Checkpointer("memory") as second:
        assert first.saver is not second.saver
