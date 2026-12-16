"""HTTP response types, JSON codec helpers, SSE, and BackgroundTasks."""

import inspect
import json
import os
from dataclasses import dataclass
from http import HTTPStatus
from urllib.parse import quote

from . import _native
from .schema import json_default

__all__ = [
    "BackgroundTasks",
    "EventSourceResponse",
    "FileResponse",
    "HTMLResponse",
    "HTTPException",
    "JSONResponse",
    "ORJSONResponse",
    "PlainTextResponse",
    "RedirectResponse",
    "Response",
    "ServerSentEvent",
    "StreamingResponse",
    "_Document",
    "_JSON_ENCODE",
    "_RUST_JSON_DUMPS",
    "_RUST_JSON_LOADS",
    "_decode_json_bytes",
    "_encode_json_bytes",
    "_json_body_error",
    "_json_response",
]

_JSON_ENCODE = json.JSONEncoder(
    ensure_ascii=False, allow_nan=False, separators=(",", ":"), default=json_default
).encode
_RUST_JSON_DUMPS = getattr(_native, "json_dumps_bytes", None)
_RUST_JSON_LOADS = getattr(_native, "json_loads", None)


def _encode_json_bytes(value) -> bytes:
    if _RUST_JSON_DUMPS is not None:
        return _RUST_JSON_DUMPS(value, json_default)
    return _JSON_ENCODE(value).encode("utf-8")


def _decode_json_bytes(raw: bytes | str):
    if _RUST_JSON_LOADS is not None:
        return _RUST_JSON_LOADS(raw)
    return json.loads(raw)


def _json_response(status, value):
    return status, "application/json", _encode_json_bytes(value)


def _json_body_error(raw):
    try:
        json.loads(raw)
    except json.JSONDecodeError as error:
        return HTTPException(
            422,
            [{
                "type": "json_invalid",
                "loc": ["body", error.pos],
                "msg": "JSON decode error",
                "input": {},
                "ctx": {"error": error.msg},
            }],
        )
    except UnicodeDecodeError:
        return HTTPException(400, "There was an error parsing the body")
    return HTTPException(422, "Invalid JSON body")


class HTTPException(Exception):
    """Return a JSON error with a 4xx or 5xx status."""

    def __init__(self, status_code: int, detail: object = None, headers: dict[str, str] | None = None):
        if not isinstance(status_code, int) or not 400 <= status_code <= 599:
            raise ValueError("HTTPException requires a 4xx or 5xx status")
        if detail is None:
            try:
                detail = HTTPStatus(status_code).phrase
            except ValueError:
                detail = str(status_code)
        self.status_code = status_code
        self.detail = detail
        self.headers = headers
        super().__init__(f"{status_code}: {detail}")


class _MutableHeaders(dict):
    """Case-insensitive mutable header dict compatible with Starlette Response.headers."""

    def __init__(self, initial=None):
        super().__init__()
        self._keys: dict[str, str] = {}
        if initial:
            items = initial.items() if hasattr(initial, "items") else initial
            for k, v in items:
                self[k] = v

    def __setitem__(self, key: str, value: str):
        low = key.lower()
        prev = self._keys.get(low)
        if prev is not None and prev != key:
            super().__delitem__(prev)
        self._keys[low] = key
        super().__setitem__(key, value)

    def __getitem__(self, key: str):
        actual = self._keys.get(key.lower(), key)
        return super().__getitem__(actual)

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and key.lower() in self._keys

    def get(self, key: str, default=None):
        actual = self._keys.get(key.lower())
        return super().__getitem__(actual) if actual is not None else default

    def pop(self, key: str, *args):
        low = key.lower()
        actual = self._keys.pop(low, None)
        if actual is not None:
            return super().pop(actual)
        if args:
            return args[0]
        raise KeyError(key)

    def __delitem__(self, key: str):
        low = key.lower()
        actual = self._keys.pop(low, key)
        super().__delitem__(actual)

    def setdefault(self, key: str, default=None):
        if key in self:
            return self[key]
        self[key] = default
        return default

    def update(self, other=(), **kwargs):
        items = other.items() if hasattr(other, "items") else other
        for k, v in items:
            self[k] = v
        for k, v in kwargs.items():
            self[k] = v


class Response:
    """Set status and headers for an endpoint's response, or return raw content."""

    _openapi_media_type = "text/plain"

    def __init__(self, content: bytes | str | None = None, status_code: int | None = None,
                 headers: dict[str, str] | None = None, media_type: str | None = None, background=None):
        self.content = content
        self.status_code = status_code
        self.headers = _MutableHeaders(headers)
        self.media_type = "text/plain; charset=utf-8" if media_type is None else media_type
        self.background = background

    @property
    def body(self) -> bytes:
        data = self.content
        if data is None:
            return b""
        return data.encode("utf-8") if isinstance(data, str) else bytes(data)


class JSONResponse(Response):
    _openapi_media_type = "application/json"

    def __init__(self, content, status_code=200, headers=None, media_type=None, background=None):
        super().__init__(
            content=self.render(content),
            status_code=status_code,
            headers=headers,
            media_type=media_type or self._openapi_media_type,
            background=background,
        )

    def render(self, content):
        return _encode_json_bytes(content)


class ORJSONResponse(JSONResponse):
    """High-speed JSON response backed by HutaoAPI's native Rust JSON serializer."""


class HTMLResponse(Response):
    _openapi_media_type = "text/html"

    def __init__(self, content, status_code=200, headers=None, media_type=None, background=None):
        super().__init__(
            content=content,
            status_code=status_code,
            headers=headers,
            media_type=media_type or "text/html; charset=utf-8",
            background=background,
        )


class PlainTextResponse(Response):
    _openapi_media_type = "text/plain"

    def __init__(self, content="", status_code=200, headers=None, media_type=None, background=None):
        super().__init__(
            content=content,
            status_code=status_code,
            headers=headers,
            media_type=media_type or "text/plain; charset=utf-8",
            background=background,
        )


class BackgroundTasks:
    """Queue sync or async tasks to execute after the HTTP response is sent."""

    def __init__(self):
        self.tasks = []

    def add_task(self, func, *args, **kwargs):
        if not callable(func):
            raise TypeError("Background task must be callable")
        self.tasks.append((func, args, kwargs))

    async def __call__(self):
        from ._execution import _run_sync

        for func, args, kwargs in self.tasks:
            if inspect.iscoroutinefunction(func) or inspect.iscoroutinefunction(getattr(func, "__call__", None)):
                await func(*args, **kwargs)
            else:
                await _run_sync(None, func, *args, **kwargs)


@dataclass
class FileResponse:
    path: str | os.PathLike
    status_code: int = 200
    headers: dict[str, str] | None = None
    media_type: str | None = None
    filename: str | None = None
    content_disposition_type: str = "attachment"
    _openapi_media_type = "application/octet-stream"

    def __post_init__(self):
        if self.content_disposition_type not in ("inline", "attachment"):
            raise ValueError("content_disposition_type must be inline or attachment")


class RedirectResponse:
    def __init__(self, url, status_code=307, headers=None):
        if status_code not in (301, 302, 303, 307, 308):
            raise ValueError("Unsupported redirect status")
        self.status_code = status_code
        self.headers = {key: value for key, value in (headers or {}).items() if key.lower() != "location"}
        self.headers["Location"] = quote(str(url), safe=":/%?#[]@!$&'()*+,;=~")


@dataclass
class StreamingResponse:
    _openapi_media_type = "application/octet-stream"
    content: object
    status_code: int = 200
    headers: dict[str, str] | None = None
    media_type: str = "application/octet-stream"

    def __post_init__(self):
        self.headers = _MutableHeaders(self.headers)

    @property
    def body_iterator(self):
        if hasattr(self.content, "__aiter__"):
            return self.content

        async def _iterate():
            for chunk in self.content:
                yield chunk

        return _iterate()


@dataclass(frozen=True)
class ServerSentEvent:
    data: object
    event: str | None = None
    id: str | None = None
    retry: int | None = None

    def encode(self) -> str:
        lines = []
        for field, value in (("event", self.event), ("id", self.id)):
            if value is not None:
                if any(mark in value for mark in ("\r", "\n", "\0")):
                    raise ValueError(f"Invalid SSE {field}")
                lines.append(f"{field}: {value}")
        if self.retry is not None:
            if type(self.retry) is not int or self.retry < 0:
                raise ValueError("SSE retry must be a nonnegative integer")
            lines.append(f"retry: {self.retry}")
        data = self.data if isinstance(self.data, str) else _JSON_ENCODE(self.data)
        lines.extend(f"data: {line}" for line in data.replace("\r\n", "\n").replace("\r", "\n").split("\n"))
        return "\n".join(lines) + "\n\n"


def _event_text(value):
    return (value if isinstance(value, ServerSentEvent) else ServerSentEvent(value)).encode()


def _sync_events(content):
    iterator = iter(content)
    try:
        for value in iterator:
            yield _event_text(value)
    finally:
        close = getattr(iterator, "close", None)
        if close is not None:
            close()


async def _async_events(content):
    iterator = aiter(content)
    try:
        async for value in iterator:
            yield _event_text(value)
    finally:
        close = getattr(iterator, "aclose", None)
        if close is not None:
            await close()


class EventSourceResponse(StreamingResponse):
    _openapi_media_type = "text/event-stream"

    def __init__(self, content, status_code=200, headers=None):
        events = _async_events(content) if hasattr(content, "__aiter__") else _sync_events(content)
        super().__init__(
            events,
            status_code,
            {"Cache-Control": "no-cache", **(headers or {})},
            self._openapi_media_type,
        )


@dataclass
class _Document:
    content: bytes
    media_type: str
