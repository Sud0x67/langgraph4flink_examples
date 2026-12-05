"""Only saver lifecycle and invocation differ between the three backends."""

from contextlib import ExitStack

from langgraph.checkpoint.memory import InMemorySaver
from lg_flink_state_saver import FlinkStateSaver


class Checkpointer:
    """Open inside a worker's open(); pass saver directly to graph.compile/create_agent."""

    def __init__(self, backend="flink", runtime_context=None, postgres_uri=""):
        self.backend = backend
        self.resources = ExitStack()
        try:
            if backend == "flink":
                if runtime_context is None:
                    raise ValueError("FlinkStateSaver requires a keyed runtime_context")
                self.saver = FlinkStateSaver.from_runtime_context(runtime_context)
                self.resources.callback(self.saver.close)
            elif backend == "memory":
                self.saver = InMemorySaver()
            elif backend == "postgres":
                from langgraph.checkpoint.postgres import PostgresSaver

                if not postgres_uri:
                    raise ValueError("PostgresSaver requires POSTGRES_URI")
                # setup() is a separate submission-time step, never a parallel-worker migration.
                self.saver = self.resources.enter_context(
                    PostgresSaver.from_conn_string(postgres_uri)
                )
            else:
                raise ValueError(f"Unknown checkpointer: {backend}")
        except BaseException:
            self.resources.close()
            raise

    def invoke(self, graph, value, *, thread_id, config=None, **kwargs):
        config = {**(config or {})}
        config["configurable"] = {**config.get("configurable", {}), "thread_id": thread_id}
        if self.backend == "flink":
            # The saver services Flink state access on the operator thread.
            return self.saver.invoke(graph, value, thread_id=thread_id, config=config, **kwargs)
        return graph.invoke(value, config, durability="sync", **kwargs)

    def close(self):
        self.resources.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
