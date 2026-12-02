"""Marshal lazy state reads onto the operator thread; stage writes until record completion."""

from concurrent.futures import Future, ThreadPoolExecutor
from contextvars import copy_context
from queue import Queue
from threading import get_ident


class StateIO:
    """Run synchronous LangGraph while the operator thread services state requests.

    Nodes/subgraphs and persistence workers may request historical rows. Only the
    operator thread touches PyFlink state, including consuming its iterators.
    """

    def __init__(self):
        self.owner = get_ident()
        self.requests = Queue()
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="langgraph")

    def assert_owner(self):
        if get_ident() != self.owner:
            raise RuntimeError("Flink state access must run on the operator thread")

    def call(self, operation):
        if get_ident() == self.owner:
            return operation()
        response = Future()
        self.requests.put((operation, response))
        return response.result()

    def run(self, operation):
        self.assert_owner()
        result = self.executor.submit(copy_context().run, operation)
        result.add_done_callback(lambda _: self.requests.put(None))
        while True:
            request = self.requests.get()
            if request is None:
                return result.result()
            operation, response = request
            try:
                response.set_result(operation())
            except BaseException as exc:  # noqa: BLE001 - propagate every RPC failure to its caller
                response.set_exception(exc)

    def close(self):
        self.executor.shutdown(wait=True)


class StateTable:
    """A record-local read cache and write set over one managed MapState."""

    def __init__(self, state, io: StateIO):
        self.state = state
        self.io = io
        self.reset()

    def reset(self):
        self.cache = {}
        self.dirty = {}
        self.cleared = False

    def get(self, key):
        if key not in self.cache:
            raw = None if self.cleared else self.io.call(lambda: self.state.get(key))
            self.cache[key] = bytes(raw) if raw is not None else None
        return self.cache[key]

    def put(self, key, value):
        self.cache[key] = value
        self.dirty[key] = value

    def keys(self):
        keys = set() if self.cleared else set(self.io.call(lambda: list(self.state.keys())))
        keys.update(self.dirty)
        return keys

    def clear(self):
        self.reset()
        self.cleared = True

    def flush(self):
        self.io.assert_owner()
        if self.cleared:
            self.state.clear()
        # Individual puts use PyFlink's internal write cache. Its 2.2.1 process
        # worker put_all implementation expects pairs despite the public dict API.
        for key, value in self.dirty.items():
            self.state.put(key, value)
        self.reset()
