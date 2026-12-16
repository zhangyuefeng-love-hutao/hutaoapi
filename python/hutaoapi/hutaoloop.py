"""Selector & Rust-accelerated event loop (`hutaoloop`: NativeEpoll + NativeLoopCore + NativeWaiter)."""

import asyncio
from collections.abc import Mapping
from functools import partial
import selectors
import sys

from .rust import _native

__all__ = [
    "DoneAwaitable",
    "NativeEpollSelector",
    "NativeLoopCore",
    "NativeWaiter",
    "new_event_loop",
    "run",
]

DoneAwaitable = getattr(_native, "DoneAwaitable", None)
NativeWaiter = getattr(_native, "NativeWaiter", None)
NativeLoopCore = getattr(_native, "NativeLoopCore", None)


def _fileobj_to_fd(fileobj) -> int:
    if isinstance(fileobj, int):
        fd = fileobj
    else:
        try:
            fd = int(fileobj.fileno())
        except (AttributeError, TypeError, ValueError) as exc:
            raise ValueError(f"Invalid file object: {fileobj!r}") from exc
    if fd < 0:
        raise ValueError(f"Invalid file descriptor: {fd}")
    return fd


class _NativeSelectorMapping(Mapping):
    __slots__ = ("_selector",)

    def __init__(self, selector: "NativeEpollSelector"):
        self._selector = selector

    def __len__(self) -> int:
        return self._selector._epoll.len()

    def __getitem__(self, fileobj):
        try:
            fd = _fileobj_to_fd(fileobj)
        except ValueError:
            raise KeyError(f"{fileobj!r} is not registered") from None
        key = self._selector._epoll.get_key(fd)
        if key is None:
            raise KeyError(f"{fileobj!r} is not registered")
        return key

    def __iter__(self):
        for fd, _ in self._selector._epoll.keys():
            yield fd


class NativeEpollSelector(selectors.BaseSelector):
    """O(1) fd-indexed Rust epoll selector for Linux `asyncio.SelectorEventLoop`."""

    def __init__(self):
        epoll_cls = getattr(_native, "NativeEpoll", None)
        if epoll_cls is None:
            raise RuntimeError("NativeEpoll is only available on Linux")
        self._epoll = epoll_cls()
        self._map = _NativeSelectorMapping(self)
        self.select = self._epoll.select

    def fileno(self) -> int:
        return self._epoll.fileno()

    def register(self, fileobj, events, data=None):
        if (not events) or (events & ~(selectors.EVENT_READ | selectors.EVENT_WRITE)):
            raise ValueError(f"Invalid events: {events!r}")
        fd = _fileobj_to_fd(fileobj)
        key = selectors.SelectorKey(fileobj, fd, events, data)
        self._epoll.register(fd, events, key)
        return key

    def unregister(self, fileobj):
        try:
            fd = _fileobj_to_fd(fileobj)
        except ValueError:
            raise KeyError(f"{fileobj!r} is not registered") from None
        return self._epoll.unregister(fd)

    def modify(self, fileobj, events, data=None):
        if (not events) or (events & ~(selectors.EVENT_READ | selectors.EVENT_WRITE)):
            raise ValueError(f"Invalid events: {events!r}")
        fd = _fileobj_to_fd(fileobj)
        key = selectors.SelectorKey(fileobj, fd, events, data)
        self._epoll.modify(fd, events, key)
        return key

    def select(self, timeout=None):
        return self._epoll.select(timeout)

    def get_key(self, fileobj):
        try:
            fd = _fileobj_to_fd(fileobj)
        except ValueError:
            raise KeyError(f"{fileobj!r} is not registered") from None
        key = self._epoll.get_key(fd)
        if key is None:
            raise KeyError(f"{fileobj!r} is not registered")
        return key

    def get_map(self):
        return self._map

    def close(self):
        self._epoll.close()


def new_event_loop(*, batch_size: int = 8, native_epoll: bool = True) -> asyncio.SelectorEventLoop:
    """Create an asyncio loop backed by Rust NativeEpoll (on Linux) and bounded HutaoAPI batching."""
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")
    selector = None
    if native_epoll and hasattr(_native, "NativeEpoll"):
        selector = NativeEpollSelector()
    loop = asyncio.SelectorEventLoop(selector)
    loop.hutaoapi_batch_size = batch_size
    return loop


def run(coro, *, batch_size: int = 8, native_epoll: bool = True):
    """Run an application with the bounded-batch asyncio selector event loop."""
    factory = partial(new_event_loop, batch_size=batch_size, native_epoll=native_epoll)
    if sys.version_info >= (3, 11):
        with asyncio.Runner(loop_factory=factory) as runner:
            return runner.run(coro)
    loop = factory()
    try:
        return loop.run_until_complete(coro)
    finally:
        pending = asyncio.all_tasks(loop)
        for task in pending:
            task.cancel()
        if pending:
            loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        loop.run_until_complete(loop.shutdown_asyncgens())
        loop.run_until_complete(loop.shutdown_default_executor())
        loop.close()
