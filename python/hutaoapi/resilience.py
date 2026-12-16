"""HutaoAPI native data, caching & resilience primitives (`hutaoapi.resilience`).

All hot counters, locks, and storage bounds execute in Rust (`native_eco.rs`):
- `NativeCache` + `@app.cached(ttl=..., tags=...)` (16-shard LRU/TTL + max_bytes + Tag invalidation + Singleflight)
- `CircuitBreaker` (atomic closed/open/half-open state machine)
- `Bulkhead` (bounded concurrency isolation per tenant/subsystem)
- `IdempotencyGuard` (bounded TTL request deduplication for payments/orders)
- `KeysetPage` (zero-OFFSET cursor pagination encoder/decoder)
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Callable
from functools import wraps
import inspect
import json

from .rust import _native
from .rust._responses import HTTPException, Response, _encode_json_bytes, _decode_json_bytes

__all__ = [
    "Bulkhead",
    "CircuitBreaker",
    "IdempotencyGuard",
    "KeysetPage",
    "NativeCache",
    "cached_route",
]


class NativeCache:
    """Bounded 16-shard Rust cache with TTL, hard byte cap, Tag invalidation, and async Singleflight."""

    def __init__(self, *, max_entries: int = 8192, max_bytes: int = 33554432):
        self._native = _native.NativeCache(max_entries, max_bytes)
        self._inflight: dict[str, asyncio.Future] = {}

    def set_bytes(self, key: str, value: bytes, *, ttl: float = 60.0, tags: list[str] | None = None) -> bool:
        return bool(self._native.set(key, value, ttl, list(tags) if tags else None))

    def get_bytes(self, key: str) -> bytes | None:
        return self._native.get(key)

    def set_json(self, key: str, value, *, ttl: float = 60.0, tags: list[str] | None = None) -> bool:
        return self.set_bytes(key, _encode_json_bytes(value), ttl=ttl, tags=tags)

    def get_json(self, key: str):
        raw = self._native.get(key)
        return None if raw is None else _decode_json_bytes(raw)

    def delete(self, key: str) -> bool:
        return bool(self._native.delete(key))

    def invalidate_tag(self, tag: str) -> int:
        return int(self._native.invalidate_tag(tag))

    def clear(self) -> None:
        self._native.clear()

    def stats(self) -> dict:
        return dict(self._native.stats())

    async def get_or_load_bytes(
        self,
        key: str,
        loader: Callable,
        *,
        ttl: float = 60.0,
        tags: list[str] | None = None,
    ) -> bytes:
        cached = self._native.get(key)
        if cached is not None:
            return cached
        existing = self._inflight.get(key)
        if existing is not None:
            return await asyncio.shield(existing)
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        self._inflight[key] = fut
        try:
            res = loader()
            if inspect.isawaitable(res):
                res = await res
            raw = res if isinstance(res, bytes) else _encode_json_bytes(res)
            self._native.set(key, raw, ttl, list(tags) if tags else None)
            if not fut.done():
                fut.set_result(raw)
            return raw
        except BaseException as exc:
            if not fut.done():
                fut.set_exception(exc)
            raise
        finally:
            self._inflight.pop(key, None)


def cached_route(cache: NativeCache, *, ttl: float = 60.0, tags: list[str] | tuple[str, ...] | None = None):
    """Decorator caching route output as JSON bytes in `NativeCache` with Singleflight & Tag invalidation."""
    tag_list = list(tags) if tags else None

    def decorator(fn):
        is_async = inspect.iscoroutinefunction(fn)
        prefix = f"route:{fn.__module__}.{fn.__qualname__}"

        @wraps(fn)
        async def wrapper(*args, **kwargs):
            key = prefix + ":" + repr((args, sorted(kwargs.items())))
            raw = await cache.get_or_load_bytes(
                key,
                lambda: fn(*args, **kwargs) if is_async else asyncio.to_thread(fn, *args, **kwargs),
                ttl=ttl,
                tags=tag_list,
            )
            return Response(content=raw, media_type="application/json")

        wrapper.__signature__ = inspect.signature(fn)
        return wrapper

    return decorator


class CircuitBreaker:
    """Lock-free Rust circuit breaker protecting downstream calls."""

    def __init__(self, *, failure_threshold: int = 5, recovery_timeout: float = 30.0, half_open_max: int = 1):
        self._native = _native.NativeCircuitBreaker(failure_threshold, recovery_timeout, half_open_max)

    @property
    def state(self) -> str:
        return self._native.state()

    def stats(self) -> dict:
        return dict(self._native.stats())

    def allow(self) -> bool:
        return bool(self._native.allow())

    def record_success(self) -> None:
        self._native.record_success()

    def record_failure(self) -> None:
        self._native.record_failure()

    def call(self, fn: Callable, *args, **kwargs):
        if not self._native.allow():
            raise HTTPException(503, "Service temporarily unavailable (circuit open)")
        try:
            res = fn(*args, **kwargs)
        except Exception:
            self._native.record_failure()
            raise
        self._native.record_success()
        return res

    async def acall(self, fn: Callable, *args, **kwargs):
        if not self._native.allow():
            raise HTTPException(503, "Service temporarily unavailable (circuit open)")
        try:
            res = fn(*args, **kwargs)
            if inspect.isawaitable(res):
                res = await res
        except Exception:
            self._native.record_failure()
            raise
        self._native.record_success()
        return res


class Bulkhead:
    """Bounded concurrency bulkhead isolating slow subsystems or per-tenant traffic."""

    def __init__(self, *, max_concurrent: int = 16, max_waiting: int = 64):
        self._max_concurrent = max(1, int(max_concurrent))
        self._max_waiting = max(0, int(max_waiting))
        self._sem = asyncio.Semaphore(self._max_concurrent)
        self._waiting = 0
        self._active = 0

    async def __aenter__(self):
        if self._sem.locked() and self._waiting >= self._max_waiting:
            raise HTTPException(503, "Bulkhead capacity exceeded")
        self._waiting += 1
        try:
            await self._sem.acquire()
        finally:
            self._waiting -= 1
        self._active += 1
        return self

    async def __aexit__(self, *args):
        self._active -= 1
        self._sem.release()

    def stats(self) -> dict:
        return {
            "max_concurrent": self._max_concurrent,
            "active": self._active,
            "waiting": self._waiting,
        }


class IdempotencyGuard:
    """Bounded Rust TTL deduplication guard for `Idempotency-Key` endpoints."""

    def __init__(self, *, max_entries: int = 16384, lock_ttl: float = 30.0, result_ttl: float = 300.0):
        self._native = _native.NativeIdempotencyGuard(max_entries)
        self._lock_ttl = float(lock_ttl)
        self._result_ttl = float(result_ttl)

    async def execute(self, key: str, fn: Callable, *args, **kwargs) -> Response:
        state = self._native.acquire(key, self._lock_ttl)
        if state == 1:
            raise HTTPException(409, "Request with this Idempotency-Key is already in progress")
        if state == 2:
            cached = self._native.get_cached(key)
            if cached is not None:
                status, media_type, body = cached
                return Response(content=body, status_code=status, media_type=media_type, headers={"X-Idempotent-Replay": "true"})
        try:
            res = fn(*args, **kwargs)
            if inspect.isawaitable(res):
                res = await res
            if isinstance(res, Response):
                raw = res.content.encode("utf-8") if isinstance(res.content, str) else (res.content or b"")
                status, mtype = res.status_code or 200, res.media_type
            else:
                raw = _encode_json_bytes(res)
                status, mtype = 200, "application/json"
            self._native.complete(key, status, mtype, raw, self._result_ttl)
            return Response(content=raw, status_code=status, media_type=mtype)
        except BaseException:
            self._native.abort(key)
            raise


class KeysetPage:
    """Zero-OFFSET opaque cursor pagination helper."""

    @staticmethod
    def encode_cursor(values: dict | list | int | str) -> str:
        raw = json.dumps(values, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    @staticmethod
    def decode_cursor(cursor: str | None):
        if not cursor:
            return None
        pad = "=" * (-len(cursor) % 4)
        try:
            raw = base64.urlsafe_b64decode((cursor + pad).encode("ascii"))
            return json.loads(raw)
        except Exception as exc:
            raise HTTPException(400, "Invalid pagination cursor") from exc

    @staticmethod
    def build(items: list, *, limit: int, cursor_key: Callable) -> dict:
        has_more = len(items) > limit
        page_items = items[:limit]
        next_cursor = KeysetPage.encode_cursor(cursor_key(page_items[-1])) if has_more and page_items else None
        return {
            "items": page_items,
            "has_more": has_more,
            "next_cursor": next_cursor,
        }
