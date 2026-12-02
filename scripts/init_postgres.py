"""Initialize official PostgresSaver tables once, before parallel worker startup."""

import os

from langgraph.checkpoint.postgres import PostgresSaver

from lg4flink.config import load_environment

if __name__ == "__main__":
    load_environment()
    with PostgresSaver.from_conn_string(os.environ["POSTGRES_URI"]) as saver:
        saver.setup()
    print("LangGraph PostgreSQL schema is ready.")
