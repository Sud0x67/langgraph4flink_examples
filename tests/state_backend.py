"""Checkpointable keyed state doubles that reject every off-thread access."""

from copy import deepcopy
from threading import get_ident

from lg_flink_state_saver import FlinkStateSaver


class MemoryState:
    def __init__(self, snapshot=None):
        self.data = deepcopy(snapshot) if snapshot is not None else {"maps": {}, "values": {}}
        self.owner = get_ident()
        self.current_key = "a"

    def check(self):
        assert get_ident() == self.owner, "off-thread state access"

    def snapshot(self):
        self.check()
        return deepcopy(self.data)

    def get_map_state(self, descriptor):
        return MemoryMap(self, descriptor.get_name())

    def get_state(self, descriptor):
        return MemoryValue(self, descriptor.get_name())


class MemoryMap:
    def __init__(self, backend, name):
        self.backend, self.name = backend, name

    @property
    def data(self):
        self.backend.check()
        return (
            self.backend.data["maps"]
            .setdefault(self.backend.current_key, {})
            .setdefault(self.name, {})
        )

    def get(self, key):
        return self.data.get(key)

    def put(self, key, value):
        self.data[key] = value

    def keys(self):
        for key in list(self.data):
            self.backend.check()
            yield key

    def remove(self, key):
        self.data.pop(key, None)

    def clear(self):
        self.data.clear()


class MemoryValue:
    def __init__(self, backend, name):
        self.backend, self.name = backend, name

    @property
    def values(self):
        self.backend.check()
        return self.backend.data["values"].setdefault(self.backend.current_key, {})

    def value(self):
        return self.values.get(self.name)

    def update(self, value):
        self.values[self.name] = value

    def clear(self):
        self.values.pop(self.name, None)


def make_saver(thread="a", snapshot=None):
    storage = MemoryState(snapshot)
    storage.current_key = thread
    saver = FlinkStateSaver.from_runtime_context(storage)
    saver.bind(thread)
    return saver, storage


class ManagedGraph:
    def __init__(self, graph, saver, storage=None):
        self.graph, self.saver, self.storage = graph, saver, storage

    def invoke(self, value, config, **kwargs):
        return self.saver.invoke(
            self.graph,
            value,
            thread_id=config["configurable"]["thread_id"],
            config=config,
            **kwargs,
        )

    def __getattr__(self, name):
        return getattr(self.graph, name)
