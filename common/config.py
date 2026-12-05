"""Read .env once on submission and pass explicit settings to Python workers."""

from __future__ import annotations

import argparse
import json
import math
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BASE_URL = "https://token-plan.cn-beijing.maas.aliyuncs.com/compatible-mode/v1"


def load_environment() -> None:
    load_dotenv(PROJECT_ROOT / ".env", override=False)


@dataclass(frozen=True)
class ModelSettings:
    api_key: str = field(repr=False)
    base_url: str = DEFAULT_BASE_URL
    model: str = "glm-5.3"
    timeout_seconds: float = 60
    max_tokens: int = 4096

    @classmethod
    def from_environment(cls):
        settings = cls(
            api_key=os.getenv("OPENAI_API_KEY", ""),
            base_url=os.getenv("OPENAI_BASE_URL") or DEFAULT_BASE_URL,
            model=os.getenv("OPENAI_MODEL") or "glm-5.3",
            timeout_seconds=float(os.getenv("LLM_TIMEOUT_SECONDS", "60")),
            max_tokens=int(os.getenv("LLM_MAX_TOKENS", "4096")),
        )
        if not settings.api_key.strip():
            raise ValueError("Set OPENAI_API_KEY in the project .env or environment")
        if not math.isfinite(settings.timeout_seconds) or settings.timeout_seconds <= 0:
            raise ValueError("LLM_TIMEOUT_SECONDS must be a positive finite number")
        if settings.max_tokens < 1:
            raise ValueError("LLM_MAX_TOKENS must be positive")
        return settings


@dataclass(frozen=True)
class DemoSettings:
    model: ModelSettings
    checkpointer: str = "flink"
    parallelism: int = 1
    max_attempts: int = 2
    state_namespace: str = field(default_factory=lambda: uuid.uuid4().hex)
    postgres_uri: str = field(default="", repr=False)

    def thread_id(self, job: str, key: str) -> str:
        return json.dumps(
            [self.state_namespace, job, key], ensure_ascii=False, separators=(",", ":")
        )


def job_parser(description: str) -> argparse.ArgumentParser:
    load_environment()
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--checkpointer",
        choices=["flink", "memory", "postgres"],
        default=os.getenv("CHECKPOINTER") or "flink",
    )
    parser.add_argument("--parallelism", type=int, default=os.getenv("PARALLELISM", "1"))
    parser.add_argument("--max-attempts", type=int, default=os.getenv("LLM_MAX_ATTEMPTS", "2"))
    parser.add_argument(
        "--state-namespace",
        default=os.getenv("STATE_NAMESPACE") or uuid.uuid4().hex,
        help="Reuse this namespace to read existing PostgreSQL threads; default: a fresh run",
    )
    return parser


def parse_settings(parser: argparse.ArgumentParser, argv=None):
    args = parser.parse_args(argv)
    try:
        if args.checkpointer not in ("flink", "memory", "postgres"):
            raise ValueError("CHECKPOINTER must be flink, memory or postgres")
        if args.parallelism < 1 or not 1 <= args.max_attempts <= 10:
            raise ValueError("parallelism must be positive; max-attempts must be 1..10")
        if not args.state_namespace.strip():
            raise ValueError("state-namespace must not be empty")
        postgres_uri = os.getenv("POSTGRES_URI", "")
        if args.checkpointer == "postgres":
            if not postgres_uri.strip():
                raise ValueError("Set POSTGRES_URI and run python -m scripts.init_postgres first")
            try:
                import langgraph.checkpoint.postgres  # noqa: F401
            except ImportError:
                raise ValueError(
                    "Install PostgreSQL support with uv sync --extra postgres"
                ) from None
        settings = DemoSettings(
            model=ModelSettings.from_environment(),
            checkpointer=args.checkpointer,
            parallelism=args.parallelism,
            max_attempts=args.max_attempts,
            state_namespace=args.state_namespace,
            postgres_uri=postgres_uri,
        )
    except ValueError as exc:
        parser.error(str(exc))
    return settings, args
