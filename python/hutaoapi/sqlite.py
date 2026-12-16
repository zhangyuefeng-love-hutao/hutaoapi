"""Tuned read-only SQLite pool and serialized single-writer WAL queue."""

import asyncio
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from functools import lru_cache
from pathlib import Path
import re
import sqlite3

from .database import ReadCache, ReadPool, ReaderBusy, RowLimitExceeded, _response_cls

__all__ = ["SQLiteReader", "SQLiteWriter", "ReadCache", "ReaderBusy", "RowLimitExceeded"]

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ORDER_TERM = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)(?:\s+(ASC|DESC))?$", re.IGNORECASE)


def _check_ident(name: str, label: str) -> str:
    if not isinstance(name, str) or not _IDENT.fullmatch(name):
        raise ValueError(f"Invalid SQL {label}: {name!r}")
    return name


@lru_cache(maxsize=256)
def _compile_select_json(table: str, columns: tuple[str, ...], where: str, order_by: str, has_offset: bool) -> str:
    tbl = _check_ident(table, "table")
    if not columns:
        raise ValueError("columns must be non-empty")
    cols = tuple(_check_ident(col, "column") for col in columns)
    col_list = ", ".join(cols)
    json_pairs = ", ".join(f"'{col}', {col}" for col in cols)
    clauses = [f"SELECT {col_list} FROM {tbl}"]
    if where:
        clauses.append(f"WHERE {where}")
    if order_by:
        terms = []
        for part in order_by.split(","):
            match = _ORDER_TERM.fullmatch(part.strip())
            if not match:
                raise ValueError(f"Invalid ORDER BY clause: {order_by!r}")
            direction = f" {match.group(2).upper()}" if match.group(2) else ""
            terms.append(f"{match.group(1)}{direction}")
        clauses.append("ORDER BY " + ", ".join(terms))
    clauses.append("LIMIT ? OFFSET ?" if has_offset else "LIMIT ?")
    inner = " ".join(clauses)
    return f"SELECT COALESCE(json_group_array(json_object({json_pairs})), '[]') FROM ({inner})"

_READ_ACTIONS = frozenset({
    sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE,
})


def _read_authorizer(action, first, second, database, trigger):
    if action in _READ_ACTIONS and not (action == sqlite3.SQLITE_FUNCTION and second == "load_extension"):
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


class SQLiteReader(ReadPool):
    """Reuse tuned read-only SQLite connections, prepared statements, and C-side JSON output."""

    def __init__(self, path, *, workers: int = 1, max_pending: int = 32, busy_timeout: float = 1.0,
                 cache_size_kb: int = 16384, mmap_size_bytes: int = 64 * 1024 * 1024,
                 cached_statements: int = 256):
        if not 0 <= busy_timeout <= 60:
            raise ValueError("busy_timeout must be between 0 and 60 seconds")
        if type(cache_size_kb) is not int or cache_size_kb < 0:
            raise ValueError("cache_size_kb must be a non-negative integer")
        if type(mmap_size_bytes) is not int or mmap_size_bytes < 0:
            raise ValueError("mmap_size_bytes must be a non-negative integer")
        uri = Path(path).resolve().as_uri() + "?mode=ro"

        def connect():
            connection = sqlite3.connect(
                uri, uri=True, timeout=busy_timeout, isolation_level=None,
                cached_statements=cached_statements,
            )
            try:
                connection.execute("PRAGMA query_only=ON")
                connection.execute("PRAGMA temp_store=MEMORY")
                if cache_size_kb > 0:
                    connection.execute(f"PRAGMA cache_size=-{cache_size_kb}")
                if mmap_size_bytes > 0:
                    connection.execute(f"PRAGMA mmap_size={mmap_size_bytes}")
                connection.set_authorizer(_read_authorizer)
            except BaseException:
                connection.close()
                raise
            return connection

        super().__init__(connect, workers=workers, max_pending=max_pending, reset=None)

    async def select_json(self, table: str, columns: tuple[str, ...] | list[str], *,
                          where: str = "", params=(), order_by: str = "",
                          limit: int = 50, offset: int | None = None) -> bytes:
        """Build and execute a C-side SQLite JSON array query, returning UTF-8 bytes."""
        if type(limit) is not int or not 1 <= limit <= 100_000:
            raise ValueError("limit must be between 1 and 100000")
        if offset is not None and (type(offset) is not int or offset < 0):
            raise ValueError("offset must be a non-negative integer")
        sql = _compile_select_json(table, tuple(columns), where, order_by, offset is not None)
        bound = (*tuple(params), limit, offset) if offset is not None else (*tuple(params), limit)
        return await self.fetch_json(sql, bound)

    async def json_response(self, table: str, columns: tuple[str, ...] | list[str], *,
                            where: str = "", params=(), order_by: str = "",
                            limit: int = 50, offset: int | None = None, status_code: int = 200):
        """Execute select_json() and wrap the UTF-8 JSON bytes in a ready-to-send Response."""
        raw = await self.select_json(
            table, columns, where=where, params=params, order_by=order_by, limit=limit, offset=offset,
        )
        return _response_cls()(content=raw, status_code=status_code, media_type="application/json")


class SQLiteWriter:
    """Single-writer serialized SQLite WAL queue that avoids SQLITE_BUSY under concurrent writes."""

    def __init__(self, path, *, max_pending: int = 64, busy_timeout: float = 5.0,
                 synchronous: str = "NORMAL", cache_size_kb: int = 16384):
        if type(max_pending) is not int or max_pending < 1:
            raise ValueError("max_pending must be a positive integer")
        if not 0 <= busy_timeout <= 60:
            raise ValueError("busy_timeout must be between 0 and 60 seconds")
        if synchronous not in ("OFF", "NORMAL", "FULL", "EXTRA"):
            raise ValueError("synchronous must be OFF, NORMAL, FULL, or EXTRA")
        self._path = str(Path(path).resolve())
        self._max_pending = max_pending
        self._busy_timeout = busy_timeout
        self._synchronous = synchronous
        self._cache_size_kb = cache_size_kb
        self._executor = None
        self._connection = None
        self._loop = None
        self._pending = 0
        self._closing = False

    def _open(self):
        if self._connection is None:
            conn = sqlite3.connect(
                self._path, timeout=self._busy_timeout, isolation_level=None, cached_statements=256,
            )
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute(f"PRAGMA synchronous={self._synchronous}")
                conn.execute("PRAGMA temp_store=MEMORY")
                conn.execute("PRAGMA foreign_keys=ON")
                if self._cache_size_kb > 0:
                    conn.execute(f"PRAGMA cache_size=-{self._cache_size_kb}")
            except BaseException:
                conn.close()
                raise
            self._connection = conn
        return self._connection

    def _close_sync(self):
        conn, self._connection = self._connection, None
        if conn is not None:
            conn.close()

    def _run_write(self, sql, params, many):
        conn = self._open()
        conn.execute("BEGIN IMMEDIATE")
        try:
            with closing(conn.cursor()) as cursor:
                if many:
                    cursor.executemany(sql, params)
                else:
                    cursor.execute(sql, params)
                result = {"rowcount": cursor.rowcount, "lastrowid": cursor.lastrowid}
            conn.execute("COMMIT")
            return result
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def _run_tx(self, callback):
        conn = self._open()
        conn.execute("BEGIN IMMEDIATE")
        try:
            result = callback(conn)
            conn.execute("COMMIT")
            return result
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    async def __aenter__(self):
        if self._loop is not None:
            raise RuntimeError("SQLiteWriter can only be entered once")
        self._loop = asyncio.get_running_loop()
        self._executor = ThreadPoolExecutor(1, thread_name_prefix="hutao-db-writer")
        await self._loop.run_in_executor(self._executor, self._open)
        return self

    async def __aexit__(self, *error):
        self._closing = True
        if self._executor is not None:
            try:
                await self._loop.run_in_executor(self._executor, self._close_sync)
            finally:
                self._executor.shutdown(wait=True)
                self._executor = None

    async def _submit(self, fn, *args):
        if self._loop is not asyncio.get_running_loop() or self._closing or self._executor is None:
            raise RuntimeError("Use SQLiteWriter inside its async context")
        if self._pending >= self._max_pending:
            raise ReaderBusy("SQLiteWriter queue is full")
        self._pending += 1
        try:
            return await asyncio.shield(self._loop.run_in_executor(self._executor, fn, *args))
        finally:
            self._pending -= 1

    async def execute(self, sql: str, params=()) -> dict:
        """Execute one write statement inside BEGIN IMMEDIATE ... COMMIT."""
        bound = dict(params) if isinstance(params, Mapping) else tuple(params)
        return await self._submit(self._run_write, sql, bound, False)

    async def executemany(self, sql: str, seq_of_params) -> dict:
        """Execute a batch of write statements inside a single transaction."""
        batch = [dict(p) if isinstance(p, Mapping) else tuple(p) for p in seq_of_params]
        return await self._submit(self._run_write, sql, batch, True)

    async def transaction(self, callback):
        """Run a synchronous callback(connection) inside BEGIN IMMEDIATE ... COMMIT."""
        if not callable(callback):
            raise TypeError("transaction callback must be callable")
        return await self._submit(self._run_tx, callback)
