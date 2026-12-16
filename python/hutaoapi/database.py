"""Database-agnostic bounded read/write execution, singleflight JSON byte caching, and sync/async driver pooling (MySQL, PostgreSQL, MongoDB, SQLite, Redis, etc.)."""

import asyncio
import json
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

from .rust import _native
from .rust.schema import json_default as _json_default

_JSON_ENCODE = json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(",", ":"), default=_json_default).encode
_RUST_JSON_DUMPS = getattr(_native, "json_dumps_bytes", None)
_monotonic = time.monotonic
_RESPONSE_CLASS = None


def _response_cls():
    global _RESPONSE_CLASS
    if _RESPONSE_CLASS is None:
        from .rust.native import Response
        _RESPONSE_CLASS = Response
    return _RESPONSE_CLASS


def _to_json_bytes(value) -> bytes:
    if isinstance(value, bytes):
        return value
    if isinstance(value, str):
        return value.encode("utf-8")
    if _RUST_JSON_DUMPS is not None:
        return _RUST_JSON_DUMPS(value, _json_default)
    return _JSON_ENCODE(value).encode("utf-8")


def _call_with_kwargs(fn, args, kwargs):
    return fn(*args, **kwargs)


def _call_json_bytes(fn, args, kwargs) -> bytes:
    return _to_json_bytes(fn(*args, **kwargs))


def _call_json_bytes_args(fn, *args) -> bytes:
    return _to_json_bytes(fn(*args))


class ReaderBusy(RuntimeError):
    """All read slots are occupied."""


class RowLimitExceeded(RuntimeError):
    """A result exceeded the caller's row limit."""


class ReadCache:
    """TTL micro-cache with singleflight request coalescing for hot read queries."""

    def __init__(self, *, ttl: float = 1.0, max_entries: int = 1024):
        if ttl <= 0 or type(max_entries) is not int or max_entries < 1:
            raise ValueError("Require ttl > 0 and max_entries >= 1")
        self._ttl = float(ttl)
        self._max_entries = max_entries
        self._entries: dict[object, tuple[float, object]] = {}
        self._inflight: dict[object, asyncio.Future] = {}

    def invalidate(self, key=None):
        """Drop one key or clear the entire cache after a write."""
        if key is None:
            self._entries.clear()
        else:
            self._entries.pop(key, None)

    def invalidate_prefix(self, prefix):
        """Drop all cached keys whose tuple/string starts with prefix."""
        if isinstance(prefix, tuple):
            n = len(prefix)
            drop = [k for k in self._entries if isinstance(k, tuple) and k[:n] == prefix]
        else:
            p = str(prefix)
            drop = [k for k in self._entries if isinstance(k, str) and k.startswith(p)]
        for k in drop:
            self._entries.pop(k, None)

    async def get_or_load_json(self, key, loader) -> bytes:
        """Cache pre-encoded UTF-8 JSON bytes with singleflight coalescing (works with any DB)."""
        cached = self._entries.get(key)
        if cached is not None and cached[0] > _monotonic():
            return cached[1]

        async def _load_bytes():
            return _to_json_bytes(await loader())

        return await self.get_or_load(key, _load_bytes)

    async def json_response(self, key, loader, *, status_code: int = 200):
        """Return a ready-to-send JSON Response backed by pre-encoded singleflight byte cache."""
        cached = self._entries.get(key)
        if cached is not None and cached[0] > _monotonic():
            return _response_cls()(content=cached[1], status_code=status_code, media_type="application/json")
        raw = await self.get_or_load_json(key, loader)
        return _response_cls()(content=raw, status_code=status_code, media_type="application/json")

    async def get_or_load(self, key, loader):
        """Return cached value or coalesce concurrent misses into a single load."""
        now = _monotonic()
        cached = self._entries.get(key)
        if cached is not None and cached[0] > now:
            return cached[1]
        flight = self._inflight.get(key)
        if flight is not None:
            return await asyncio.shield(flight)
        loop = asyncio.get_running_loop()
        flight = loop.create_future()
        self._inflight[key] = flight
        try:
            value = await loader()
        except BaseException as error:
            if not flight.done():
                flight.set_exception(error)
            raise
        else:
            if len(self._entries) >= self._max_entries:
                expired = [k for k, (exp, _) in self._entries.items() if exp <= now]
                for k in expired:
                    self._entries.pop(k, None)
                if len(self._entries) >= self._max_entries:
                    self._entries.pop(next(iter(self._entries)))
            self._entries[key] = (time.monotonic() + self._ttl, value)
            if not flight.done():
                flight.set_result(value)
            return value
        finally:
            self._inflight.pop(key, None)


def _validate_capacity(workers, max_pending):
    if type(workers) is not int or type(max_pending) is not int or not 1 <= workers <= max_pending:
        raise ValueError("Require 1 <= workers <= max_pending")


class AsyncReadGate:
    """Bound a native async driver's running and queued reads."""

    def __init__(self, *, concurrency: int = 8, max_pending: int = 32):
        _validate_capacity(concurrency, max_pending)
        self._semaphore = asyncio.Semaphore(concurrency)
        self._max_pending = max_pending
        self._pending = 0
        self._loop = None

    async def run(self, read, *args, **kwargs):
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        if self._loop is not loop:
            raise RuntimeError("AsyncReadGate belongs to one event loop")
        if self._pending >= self._max_pending:
            raise ReaderBusy("Database read gate has no free slots")
        self._pending += 1
        try:
            async with self._semaphore:
                return await read(*args, **kwargs)
        finally:
            self._pending -= 1

    async def json_response(self, read, *args, status_code: int = 200, **kwargs):
        """Run an async DB query (Motor/asyncpg/aiomysql) under the gate and return a JSON Response."""
        raw = _to_json_bytes(await self.run(read, *args, **kwargs))
        return _response_cls()(content=raw, status_code=status_code, media_type="application/json")

    async def cached_json_response(self, cache: ReadCache, key, read, *args, status_code: int = 200, **kwargs):
        """Combine singleflight byte caching + bounded async DB gate in one call (Mongo/MySQL/PG)."""
        cached = cache._entries.get(key)
        if cached is not None and cached[0] > _monotonic():
            return _response_cls()(content=cached[1], status_code=status_code, media_type="application/json")
        return await cache.json_response(key, lambda: self.run(read, *args, **kwargs), status_code=status_code)


def _rollback(connection):
    connection.rollback()


class _Worker:
    def __init__(self, connect, reset):
        self.connect, self.reset = connect, reset
        self.connection = None
        self.executor = ThreadPoolExecutor(1, thread_name_prefix="hutao-db")

    def close(self):
        connection, self.connection = self.connection, None
        if connection is not None:
            connection.close()

    def read(self, sql, params, max_rows, mode="dict"):
        if self.connection is None:
            self.connection = self.connect()
        try:
            with closing(self.connection.cursor()) as cursor:
                cursor.execute(sql, params)
                if cursor.description is None:
                    raise ValueError("Database reads must return rows")
                if mode == "scalar":
                    row = cursor.fetchone()
                    return None if row is None else row[0]
                if mode == "one":
                    row = cursor.fetchone()
                    if row is None:
                        return None
                    columns = tuple(item[0] for item in cursor.description)
                    return dict(row) if isinstance(row, Mapping) else dict(zip(columns, row))
                if mode == "json":
                    row = cursor.fetchone()
                    if row is None or row[0] is None:
                        return b"[]"
                    raw = row[0]
                    return raw if isinstance(raw, bytes) else str(raw).encode("utf-8")
                rows = cursor.fetchmany(max_rows + 1)
                if len(rows) > max_rows:
                    raise RowLimitExceeded(f"Query returned more than {max_rows} rows")
                if mode == "tuples":
                    return [tuple(row) for row in rows]
                columns = tuple(item[0] for item in cursor.description)
                result = [dict(row) if isinstance(row, Mapping) else dict(zip(columns, row)) for row in rows]
                if mode == "json_rows":
                    return _JSON_ENCODE(result).encode("utf-8")
                return result
        finally:
            if self.reset is not None:
                try:
                    self.reset(self.connection)
                except Exception:
                    self.close()
                    raise


class ReadPool:
    """Execute reads on dedicated worker threads with thread-affine connections."""

    def __init__(self, connect, *, workers: int = 2, max_pending: int = 32, reset=_rollback):
        _validate_capacity(workers, max_pending)
        if not callable(connect) or (reset is not None and not callable(reset)):
            raise TypeError("connect and reset must be callables")
        self._connect, self._reset = connect, reset
        self._capacity, self._max_pending = workers, max_pending
        self._loop = self._close_task = None
        self._pending = 0

    async def __aenter__(self):
        if self._loop is not None:
            raise RuntimeError("ReadPool instances can only be entered once")
        self._loop = asyncio.get_running_loop()
        self._workers = [_Worker(self._connect, self._reset) for _ in range(self._capacity)]
        self._available = asyncio.Queue()
        for worker in self._workers:
            self._available.put_nowait(worker)
        self._drained = asyncio.Event()
        self._drained.set()
        return self

    async def __aexit__(self, *error):
        if self._close_task is None:
            self._close_task = self._loop.create_task(self._close())
        try:
            await asyncio.shield(self._close_task)
        except asyncio.CancelledError:
            await asyncio.shield(self._close_task)
            raise

    async def _close(self):
        await self._drained.wait()
        operations = [self._loop.run_in_executor(worker.executor, worker.close) for worker in self._workers]
        results = await asyncio.gather(*operations, return_exceptions=True)
        for worker in self._workers:
            worker.executor.shutdown(wait=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result

    def _release(self):
        self._pending -= 1
        if self._pending == 0:
            self._drained.set()

    def _complete(self, worker, result):
        self._available.put_nowait(worker)
        self._release()
        if not result.cancelled():
            result.exception()

    async def _dispatch(self, sql: str, params, max_rows: int, mode: str):
        if self._loop is not asyncio.get_running_loop() or self._close_task is not None:
            raise RuntimeError("Use ReadPool inside its async context")
        if type(max_rows) is not int or not 1 <= max_rows <= 100_000:
            raise ValueError("max_rows must be between 1 and 100000")
        if self._pending >= self._max_pending:
            raise ReaderBusy("Database read pool has no free slots")
        bound = dict(params) if isinstance(params, Mapping) else tuple(params)
        self._pending += 1
        self._drained.clear()
        worker = None
        try:
            worker = await self._available.get()
            operation = self._loop.run_in_executor(worker.executor, worker.read, sql, bound, max_rows, mode)
        except BaseException:
            if worker is not None:
                self._available.put_nowait(worker)
            self._release()
            raise
        operation.add_done_callback(lambda result: self._complete(worker, result))
        return await asyncio.shield(operation)

    async def fetch_all(self, sql: str, params=(), *, max_rows: int = 1000) -> list[dict]:
        """Execute trusted, parameterized read SQL and return a bounded list of dicts."""
        return await self._dispatch(sql, params, max_rows, "dict")

    async def fetch_tuples(self, sql: str, params=(), *, max_rows: int = 1000) -> list[tuple]:
        """Execute read SQL and return raw tuples, avoiding per-row dict allocation."""
        return await self._dispatch(sql, params, max_rows, "tuples")

    async def fetch_one(self, sql: str, params=()) -> dict | None:
        """Execute read SQL and return the first row as a dict, or None."""
        return await self._dispatch(sql, params, 1, "one")

    async def fetch_scalar(self, sql: str, params=()):
        """Execute read SQL and return the first column of the first row, or None."""
        return await self._dispatch(sql, params, 1, "scalar")

    async def fetch_json(self, sql: str, params=()) -> bytes:
        """Execute SQL that returns a single pre-encoded JSON column (e.g. json_group_array) as UTF-8 bytes."""
        return await self._dispatch(sql, params, 1, "json")

    async def fetch_json_bytes(self, sql: str, params=(), *, max_rows: int = 1000) -> bytes:
        """Execute read SQL on ANY DB-API driver (MySQL/PG/SQLite) and JSON-encode inside the worker thread."""
        return await self._dispatch(sql, params, max_rows, "json_rows")

    async def json_response(self, sql: str, params=(), *, max_rows: int = 1000, status_code: int = 200):
        """Execute read SQL on ANY DB-API driver and return a ready-to-send JSON Response."""
        raw = await self.fetch_json_bytes(sql, params, max_rows=max_rows)
        return _response_cls()(content=raw, status_code=status_code, media_type="application/json")


class SyncCallPool:
    """Bounded worker pool for ANY sync DB client (PyMongo, PyMySQL, psycopg2, Redis) with off-loop JSON encoding."""

    def __init__(self, *, workers: int = 4, max_pending: int = 64):
        _validate_capacity(workers, max_pending)
        self._workers = workers
        self._max_pending = max_pending
        self._executor = None
        self._loop = None
        self._pending = 0
        self._closing = False

    async def __aenter__(self):
        if self._loop is not None:
            raise RuntimeError("SyncCallPool can only be entered once")
        self._loop = asyncio.get_running_loop()
        self._executor = ThreadPoolExecutor(self._workers, thread_name_prefix="hutao-sync-db")
        return self

    async def __aexit__(self, *error):
        self._closing = True
        if self._executor is not None:
            self._executor.shutdown(wait=True)
            self._executor = None

    async def call(self, fn, *args, **kwargs):
        if self._loop is not asyncio.get_running_loop() or self._closing or self._executor is None:
            raise RuntimeError("Use SyncCallPool inside its async context")
        if self._pending >= self._max_pending:
            raise ReaderBusy("SyncCallPool queue is full")
        self._pending += 1
        try:
            if kwargs:
                fut = self._loop.run_in_executor(self._executor, _call_with_kwargs, fn, args, kwargs)
            else:
                fut = self._loop.run_in_executor(self._executor, fn, *args)
            return await asyncio.shield(fut)
        finally:
            self._pending -= 1

    async def json_response(self, fn, *args, status_code: int = 200, **kwargs):
        """Execute sync DB call + JSON encoding off the event loop and return a JSON Response."""
        if self._loop is not asyncio.get_running_loop() or self._closing or self._executor is None:
            raise RuntimeError("Use SyncCallPool inside its async context")
        if self._pending >= self._max_pending:
            raise ReaderBusy("SyncCallPool queue is full")
        self._pending += 1
        try:
            if kwargs:
                fut = self._loop.run_in_executor(self._executor, _call_json_bytes, fn, args, kwargs)
            else:
                fut = self._loop.run_in_executor(self._executor, _call_json_bytes_args, fn, *args)
            raw = await asyncio.shield(fut)
        finally:
            self._pending -= 1
        return _response_cls()(content=raw, status_code=status_code, media_type="application/json")
