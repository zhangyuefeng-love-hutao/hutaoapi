"""Resource admission backed by HutaoAPI's native dependency gate."""

import asyncio
from contextlib import asynccontextmanager
from weakref import WeakKeyDictionary

from . import _native


class DependencyLimiter:
    """Share a FIFO resource budget across dependency declarations in a worker."""

    def __init__(self, capacity: int):
        if type(capacity) is not int or capacity < 1:
            raise ValueError("dependency capacity must be a positive integer")
        self.capacity = capacity
        self._gates = WeakKeyDictionary()

    @asynccontextmanager
    async def _lease(self):
        loop = asyncio.get_running_loop()
        gate = self._gates.get(loop)
        if gate is None:
            gate = self._gates[loop] = _native.DependencyGate(self.capacity)
        waiting = loop.create_future()
        gate.acquire(waiting)
        try:
            await waiting
            yield
        finally:
            if waiting.cancelled():
                gate.discard(waiting)
            else:
                gate.release()
