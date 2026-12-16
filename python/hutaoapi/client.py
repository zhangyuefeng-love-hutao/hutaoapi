"""Off-GIL native Rust HTTP/1.1 + HTTPS (TLS 1.2/1.3) Keep-Alive, Streaming & Service Client."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator, Mapping
from contextlib import asynccontextmanager, contextmanager
import json as _json
import os
import random
import time
from urllib.parse import urlencode
import uuid

from .rust import _native

__all__ = [
    "AsyncClient",
    "AsyncStreamResponse",
    "Client",
    "ClientResponse",
    "ServiceClient",
    "StreamResponse",
]


class ClientResponse:
    """Thin wrapper over Rust `NativeClientResponse` with httpx-compatible ergonomics."""

    __slots__ = ("_raw", "_headers_dict")

    def __init__(self, raw: _native.NativeClientResponse):
        self._raw = raw
        self._headers_dict: dict[str, str] | None = None

    @property
    def status_code(self) -> int:
        return self._raw.status_code

    @property
    def url(self) -> str:
        return self._raw.url

    @property
    def is_success(self) -> bool:
        return 200 <= self._raw.status_code < 300

    @property
    def headers(self) -> dict[str, str]:
        cached = self._headers_dict
        if cached is None:
            cached = dict(self._raw.headers)
            self._headers_dict = cached
        return cached

    def header(self, name: str, default: str | None = None) -> str | None:
        val = self._raw.header(name)
        return default if val is None else val

    @property
    def content(self) -> bytes:
        return self._raw.content

    @property
    def text(self) -> str:
        return self._raw.text

    def json(self):
        return self._raw.json()

    def raise_for_status(self) -> ClientResponse:
        if self._raw.status_code >= 400:
            raise RuntimeError(f"HTTP {self._raw.status_code}")
        return self


class StreamResponse:
    """Synchronous off-GIL streaming response supporting `iter_bytes`, `iter_lines`, and `iter_sse`."""

    __slots__ = ("_raw", "_headers_dict")

    def __init__(self, raw: _native.NativeStreamResponse):
        self._raw = raw
        self._headers_dict: dict[str, str] | None = None

    @property
    def status_code(self) -> int:
        return self._raw.status_code

    @property
    def url(self) -> str:
        return self._raw.url

    @property
    def headers(self) -> dict[str, str]:
        cached = self._headers_dict
        if cached is None:
            cached = dict(self._raw.headers)
            self._headers_dict = cached
        return cached

    def header(self, name: str, default: str | None = None) -> str | None:
        val = self._raw.header(name)
        return default if val is None else val

    def iter_bytes(self, chunk_size: int = 8192) -> Iterator[bytes]:
        while True:
            chunk = self._raw.read_chunk(chunk_size)
            if chunk is None:
                break
            yield chunk

    def iter_lines(self, chunk_size: int = 8192) -> Iterator[str]:
        buf = b""
        for chunk in self.iter_bytes(chunk_size):
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                yield line.rstrip(b"\r").decode("utf-8", errors="replace")
        if buf:
            yield buf.rstrip(b"\r").decode("utf-8", errors="replace")

    def iter_sse(self) -> Iterator[dict[str, str]]:
        """Parse Server-Sent Events into dicts with `event`, `data`, `id` keys."""
        event_type = "message"
        event_id = ""
        data_lines: list[str] = []
        for line in self.iter_lines():
            if not line:
                if data_lines:
                    yield {"event": event_type, "data": "\n".join(data_lines), "id": event_id}
                    event_type = "message"
                    data_lines = []
                continue
            if line.startswith(":"):
                continue
            field, _, value = line.partition(":")
            if value.startswith(" "):
                value = value[1:]
            if field == "data":
                data_lines.append(value)
            elif field == "event":
                event_type = value or "message"
            elif field == "id":
                event_id = value
        if data_lines:
            yield {"event": event_type, "data": "\n".join(data_lines), "id": event_id}

    def read(self) -> bytes:
        return b"".join(self.iter_bytes())

    def close(self) -> None:
        self._raw.close()

    def __enter__(self) -> StreamResponse:
        return self

    def __exit__(self, *args) -> None:
        self.close()


class AsyncStreamResponse:
    """Async streaming response backed by off-GIL Rust `NativeStreamResponse`."""

    __slots__ = ("_sync",)

    def __init__(self, sync_resp: StreamResponse):
        self._sync = sync_resp

    @property
    def status_code(self) -> int:
        return self._sync.status_code

    @property
    def url(self) -> str:
        return self._sync.url

    @property
    def headers(self) -> dict[str, str]:
        return self._sync.headers

    def header(self, name: str, default: str | None = None) -> str | None:
        return self._sync.header(name, default)

    async def aiter_bytes(self, chunk_size: int = 8192):
        while True:
            chunk = await asyncio.to_thread(self._sync._raw.read_chunk, chunk_size)
            if chunk is None:
                break
            yield chunk

    async def aiter_lines(self, chunk_size: int = 8192):
        buf = b""
        async for chunk in self.aiter_bytes(chunk_size):
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                yield line.rstrip(b"\r").decode("utf-8", errors="replace")
        if buf:
            yield buf.rstrip(b"\r").decode("utf-8", errors="replace")

    async def aiter_sse(self):
        event_type = "message"
        event_id = ""
        data_lines: list[str] = []
        async for line in self.aiter_lines():
            if not line:
                if data_lines:
                    yield {"event": event_type, "data": "\n".join(data_lines), "id": event_id}
                    event_type = "message"
                    data_lines = []
                continue
            if line.startswith(":"):
                continue
            field, _, value = line.partition(":")
            if value.startswith(" "):
                value = value[1:]
            if field == "data":
                data_lines.append(value)
            elif field == "event":
                event_type = value or "message"
            elif field == "id":
                event_id = value
        if data_lines:
            yield {"event": event_type, "data": "\n".join(data_lines), "id": event_id}

    async def aread(self) -> bytes:
        chunks = [c async for c in self.aiter_bytes()]
        return b"".join(chunks)

    async def aclose(self) -> None:
        self._sync.close()


def _build_url(base_url: str, url: str, params: Mapping | None) -> str:
    if url.startswith(("http://", "https://")):
        full = url
    elif base_url:
        full = base_url.rstrip("/") + "/" + url.lstrip("/")
    else:
        full = url
    if params:
        qs = urlencode(params, doseq=True)
        if qs:
            full = f"{full}&{qs}" if "?" in full else f"{full}?{qs}"
    return full


def _encode_multipart(data: Mapping | None, files: Mapping) -> tuple[bytes, str]:
    boundary = "hutao-" + uuid.uuid4().hex
    parts: list[bytes] = []
    if data:
        for k, v in data.items():
            parts.append(
                f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode("utf-8")
            )
    for field, spec in files.items():
        if isinstance(spec, tuple):
            filename = spec[0]
            content = spec[1]
            ctype = spec[2] if len(spec) > 2 else "application/octet-stream"
        else:
            filename = field
            content = spec
            ctype = "application/octet-stream"
        if hasattr(content, "read"):
            content = content.read()
        if isinstance(content, str):
            content = content.encode("utf-8")
        hdr = (
            f'--{boundary}\r\nContent-Disposition: form-data; name="{field}"; filename="{filename}"\r\n'
            f"Content-Type: {ctype}\r\n\r\n"
        ).encode("utf-8")
        parts.append(hdr + content + b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode("ascii"))
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def _merge_headers(
    defaults: list[tuple[str, str]] | None,
    override: Mapping[str, str] | list[tuple[str, str]] | None,
    cookies: dict[str, str] | None = None,
    extra_ct: str | None = None,
) -> list[tuple[str, str]] | None:
    if not defaults and not override and not cookies and not extra_ct:
        return None
    merged: dict[str, tuple[str, str]] = {}
    if defaults:
        for k, v in defaults:
            merged[k.lower()] = (k, v)
    if override:
        items = list(override.items()) if isinstance(override, Mapping) else list(override)
        for k, v in items:
            merged[str(k).lower()] = (str(k), str(v))
    if extra_ct and "content-type" not in merged:
        merged["content-type"] = ("Content-Type", extra_ct)
    if cookies and "cookie" not in merged:
        cookie_str = "; ".join(f"{k}={v}" for k, v in cookies.items())
        merged["cookie"] = ("Cookie", cookie_str)
    return list(merged.values())


class Client:
    """Thread-safe, off-GIL Rust HTTP/1.1 + HTTPS (TLS 1.2/1.3) Keep-Alive & Streaming client."""

    __slots__ = (
        "_native",
        "_base_url",
        "_headers",
        "_timeout_ms",
        "_follow_redirects",
        "_max_redirects",
        "cookies",
    )

    def __init__(
        self,
        *,
        base_url: str = "",
        headers: Mapping[str, str] | None = None,
        cookies: Mapping[str, str] | None = None,
        timeout: float = 30.0,
        max_idle_per_host: int = 64,
        max_response_bytes: int = 33554432,
        verify: bool = True,
        ca_bundle: str | None = None,
        proxy: str | None = None,
        follow_redirects: bool = False,
        max_redirects: int = 10,
        trust_env: bool = True,
    ):
        eff_proxy = proxy
        if eff_proxy is None and trust_env:
            eff_proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("HTTP_PROXY")
        self._native = _native.NativeHttpClient(
            max_idle_per_host, max_response_bytes, bool(verify), ca_bundle, eff_proxy
        )
        self._base_url = base_url.rstrip("/") if base_url else ""
        self._headers = [(str(k), str(v)) for k, v in headers.items()] if headers else None
        self._timeout_ms = max(1, int(timeout * 1000))
        self._follow_redirects = bool(follow_redirects)
        self._max_redirects = int(max_redirects)
        self.cookies: dict[str, str] = dict(cookies) if cookies else {}

    def _prepare_body(self, content, data, files, json_obj):
        extra_ct = None
        if files is not None:
            body, extra_ct = _encode_multipart(data, files)
            return body, None, extra_ct
        if data is not None and content is None and json_obj is None:
            if isinstance(data, Mapping):
                return urlencode(data, doseq=True).encode("utf-8"), None, "application/x-www-form-urlencoded"
            if isinstance(data, str):
                return data.encode("utf-8"), None, None
            return data, None, None
        body = content.encode("utf-8") if isinstance(content, str) else content
        return body, json_obj, extra_ct

    def _capture_set_cookies(self, raw_headers: list[tuple[str, str]]) -> None:
        for name, val in raw_headers:
            if name == "set-cookie":
                pair = val.split(";", 1)[0]
                if "=" in pair:
                    ck, cv = pair.split("=", 1)
                    ck = ck.strip()
                    if ck:
                        self.cookies[ck] = cv.strip()

    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping | None = None,
        headers: Mapping[str, str] | list[tuple[str, str]] | None = None,
        content: bytes | str | None = None,
        data: Mapping | bytes | str | None = None,
        files: Mapping | None = None,
        json=None,
        timeout: float | None = None,
        follow_redirects: bool | None = None,
    ) -> ClientResponse:
        full_url = _build_url(self._base_url, url, params)
        body, json_obj, extra_ct = self._prepare_body(content, data, files, json)
        merged_headers = _merge_headers(self._headers, headers, self.cookies or None, extra_ct)
        timeout_ms = self._timeout_ms if timeout is None else max(1, int(timeout * 1000))
        follow = self._follow_redirects if follow_redirects is None else bool(follow_redirects)
        raw = self._native.request(
            method, full_url, merged_headers, body, json_obj, timeout_ms, follow, self._max_redirects
        )
        if self.cookies is not None:
            self._capture_set_cookies(raw.headers)
        return ClientResponse(raw)

    @contextmanager
    def stream(
        self,
        method: str,
        url: str,
        *,
        params: Mapping | None = None,
        headers: Mapping[str, str] | list[tuple[str, str]] | None = None,
        content: bytes | str | None = None,
        data: Mapping | bytes | str | None = None,
        files: Mapping | None = None,
        json=None,
        timeout: float | None = None,
    ) -> Iterator[StreamResponse]:
        full_url = _build_url(self._base_url, url, params)
        body, json_obj, extra_ct = self._prepare_body(content, data, files, json)
        merged_headers = _merge_headers(self._headers, headers, self.cookies or None, extra_ct)
        timeout_ms = self._timeout_ms if timeout is None else max(1, int(timeout * 1000))
        raw = self._native.stream(method, full_url, merged_headers, body, json_obj, timeout_ms)
        resp = StreamResponse(raw)
        try:
            yield resp
        finally:
            resp.close()

    def get(self, url: str, **kwargs) -> ClientResponse:
        return self.request("GET", url, **kwargs)

    def post(self, url: str, **kwargs) -> ClientResponse:
        return self.request("POST", url, **kwargs)

    def put(self, url: str, **kwargs) -> ClientResponse:
        return self.request("PUT", url, **kwargs)

    def patch(self, url: str, **kwargs) -> ClientResponse:
        return self.request("PATCH", url, **kwargs)

    def delete(self, url: str, **kwargs) -> ClientResponse:
        return self.request("DELETE", url, **kwargs)

    def head(self, url: str, **kwargs) -> ClientResponse:
        return self.request("HEAD", url, **kwargs)

    def close(self) -> None:
        self._native.close()

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *args) -> None:
        self.close()


class AsyncClient:
    """Async facade over off-GIL Rust `Client` with async streaming & SSE support."""

    __slots__ = ("_sync",)

    def __init__(self, **kwargs):
        self._sync = Client(**kwargs)

    @property
    def cookies(self) -> dict[str, str]:
        return self._sync.cookies

    async def request(self, method: str, url: str, **kwargs) -> ClientResponse:
        return await asyncio.to_thread(self._sync.request, method, url, **kwargs)

    @asynccontextmanager
    async def stream(self, method: str, url: str, **kwargs):
        full_url = _build_url(self._sync._base_url, url, kwargs.pop("params", None))
        body, json_obj, extra_ct = self._sync._prepare_body(
            kwargs.pop("content", None),
            kwargs.pop("data", None),
            kwargs.pop("files", None),
            kwargs.pop("json", None),
        )
        merged_headers = _merge_headers(
            self._sync._headers, kwargs.pop("headers", None), self._sync.cookies or None, extra_ct
        )
        timeout = kwargs.pop("timeout", None)
        timeout_ms = self._sync._timeout_ms if timeout is None else max(1, int(timeout * 1000))
        raw = await asyncio.to_thread(
            self._sync._native.stream, method, full_url, merged_headers, body, json_obj, timeout_ms
        )
        resp = AsyncStreamResponse(StreamResponse(raw))
        try:
            yield resp
        finally:
            await resp.aclose()

    async def get(self, url: str, **kwargs) -> ClientResponse:
        return await self.request("GET", url, **kwargs)

    async def post(self, url: str, **kwargs) -> ClientResponse:
        return await self.request("POST", url, **kwargs)

    async def put(self, url: str, **kwargs) -> ClientResponse:
        return await self.request("PUT", url, **kwargs)

    async def patch(self, url: str, **kwargs) -> ClientResponse:
        return await self.request("PATCH", url, **kwargs)

    async def delete(self, url: str, **kwargs) -> ClientResponse:
        return await self.request("DELETE", url, **kwargs)

    async def head(self, url: str, **kwargs) -> ClientResponse:
        return await self.request("HEAD", url, **kwargs)

    async def aclose(self) -> None:
        self._sync.close()

    async def __aenter__(self) -> AsyncClient:
        return self

    async def __aexit__(self, *args) -> None:
        await self.aclose()


class ServiceClient:
    """Resilient microservice HTTP/HTTPS client with failover, exponential backoff & Rust CircuitBreaker."""

    def __init__(
        self,
        upstreams: list[str] | tuple[str, ...],
        *,
        retries: int = 2,
        backoff_base: float = 0.05,
        retry_statuses: tuple[int, ...] = (502, 503, 504),
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        **client_kwargs,
    ):
        if not upstreams:
            raise ValueError("ServiceClient requires at least one upstream URL")
        self._upstreams = [u.rstrip("/") for u in upstreams]
        self._breakers = [
            _native.NativeCircuitBreaker(failure_threshold, recovery_timeout, 1)
            for _ in self._upstreams
        ]
        self._client = Client(**client_kwargs)
        self._retries = max(0, int(retries))
        self._backoff_base = max(0.001, float(backoff_base))
        self._retry_statuses = set(retry_statuses)
        self._cursor = 0

    def request(self, method: str, path: str, **kwargs) -> ClientResponse:
        last_err: Exception | None = None
        last_resp: ClientResponse | None = None
        total = len(self._upstreams)
        for attempt in range(self._retries + 1):
            start_idx = self._cursor % total
            self._cursor += 1
            for offset in range(total):
                idx = (start_idx + offset) % total
                breaker = self._breakers[idx]
                if not breaker.allow():
                    continue
                target = self._upstreams[idx] + "/" + path.lstrip("/")
                try:
                    resp = self._client.request(method, target, **kwargs)
                    if resp.status_code in self._retry_statuses:
                        breaker.record_failure()
                        last_resp = resp
                        continue
                    breaker.record_success()
                    return resp
                except Exception as exc:
                    breaker.record_failure()
                    last_err = exc
            if attempt < self._retries:
                delay = self._backoff_base * (2**attempt) * (0.8 + 0.4 * random.random())
                time.sleep(delay)
        if last_resp is not None:
            return last_resp
        raise RuntimeError(f"All upstreams failed for {method} {path}: {last_err}")

    def get(self, path: str, **kwargs) -> ClientResponse:
        return self.request("GET", path, **kwargs)

    def post(self, path: str, **kwargs) -> ClientResponse:
        return self.request("POST", path, **kwargs)

    async def arequest(self, method: str, path: str, **kwargs) -> ClientResponse:
        return await asyncio.to_thread(self.request, method, path, **kwargs)

    def breaker_states(self) -> dict[str, str]:
        return {u: b.state() for u, b in zip(self._upstreams, self._breakers)}

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> ServiceClient:
        return self

    def __exit__(self, *args) -> None:
        self.close()
