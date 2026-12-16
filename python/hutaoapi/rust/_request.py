"""HTTP Request, Headers, and WebSocket wrappers backed by Rust Job."""

import asyncio
from collections import namedtuple
from collections.abc import Mapping
from dataclasses import dataclass
from functools import cached_property
from urllib.parse import SplitResult, parse_qsl, unquote, urlencode, urlunsplit

from . import _native
from ._responses import (
    HTTPException,
    _JSON_ENCODE,
    _decode_json_bytes,
    _json_response,
)
from .params import FormData, UploadFile

_DONE_AWAITABLE = _native.DoneAwaitable() if hasattr(_native, "DoneAwaitable") else None
_NATIVE_WAITER_CLS = getattr(_native, "NativeWaiter", None)

__all__ = [
    "Address",
    "MutableHeaders",
    "QueryParams",
    "Request",
    "URL",
    "WebSocket",
    "WebSocketDisconnect",
    "_Headers",
    "_RequestState",
    "_parse_form_fallback",
]


class URL:
    """Starlette-compatible URL object supporting `.components`, `.replace()`, `.include_query_params()`."""

    __slots__ = ("_components",)

    def __init__(self, scheme: str = "", netloc: str = "", path: str = "", query: str = "", fragment: str = ""):
        self._components = SplitResult(scheme, netloc, path, query, fragment)

    @property
    def components(self) -> SplitResult:
        return self._components

    @property
    def scheme(self) -> str:
        return self._components.scheme

    @property
    def netloc(self) -> str:
        return self._components.netloc

    @property
    def path(self) -> str:
        return self._components.path

    @property
    def query(self) -> str:
        return self._components.query

    @property
    def fragment(self) -> str:
        return self._components.fragment

    @property
    def hostname(self) -> str | None:
        return self._components.hostname

    @property
    def port(self) -> int | None:
        return self._components.port

    def replace(self, **kwargs) -> "URL":
        c = self._components
        return URL(
            kwargs.get("scheme", c.scheme),
            kwargs.get("netloc", c.netloc),
            kwargs.get("path", c.path),
            kwargs.get("query", c.query),
            kwargs.get("fragment", c.fragment),
        )

    def include_query_params(self, **params) -> "URL":
        existing = dict(parse_qsl(self._components.query, keep_blank_values=True))
        for k, v in params.items():
            existing[str(k)] = str(v)
        return self.replace(query=urlencode(existing))

    def remove_query_params(self, keys) -> "URL":
        if isinstance(keys, str):
            keys = (keys,)
        drop = set(keys)
        pairs = [(k, v) for k, v in parse_qsl(self._components.query, keep_blank_values=True) if k not in drop]
        return self.replace(query=urlencode(pairs))

    def __str__(self) -> str:
        return urlunsplit(self._components)

    def __repr__(self) -> str:
        return f"URL({str(self)!r})"

    def __eq__(self, other) -> bool:
        return str(self) == str(other)


class QueryParams(Mapping):
    """Starlette-compatible immutable multi-value query params mapping."""

    __slots__ = ("_list", "_dict")

    def __init__(self, query: str | Mapping | list[tuple[str, str]] = ""):
        if isinstance(query, str):
            self._list = parse_qsl(query, keep_blank_values=True)
        elif isinstance(query, Mapping):
            self._list = [(str(k), str(v)) for k, v in query.items()]
        else:
            self._list = [(str(k), str(v)) for k, v in query]
        self._dict = {k: v for k, v in self._list}

    def getlist(self, key: str) -> list[str]:
        return [v for k, v in self._list if k == key]

    def multi_items(self) -> list[tuple[str, str]]:
        return list(self._list)

    def __getitem__(self, key: str) -> str:
        return self._dict[key]

    def __iter__(self):
        return iter(self._dict)

    def __len__(self) -> int:
        return len(self._dict)

    def __str__(self) -> str:
        return urlencode(self._list)


class MutableHeaders(Mapping):
    """Starlette-compatible mutable case-insensitive headers."""

    def __init__(self, headers=None):
        self._list: list[tuple[str, str]] = []
        if isinstance(headers, Mapping):
            for k, v in headers.items():
                self._list.append((k.lower(), str(v)))
        elif headers:
            for k, v in headers:
                ks = k.decode("latin-1") if isinstance(k, bytes) else str(k)
                vs = v.decode("latin-1") if isinstance(v, bytes) else str(v)
                self._list.append((ks.lower(), vs))

    def __getitem__(self, key: str) -> str:
        lk = key.lower()
        for k, v in self._list:
            if k == lk:
                return v
        raise KeyError(key)

    def __setitem__(self, key: str, value: str) -> None:
        lk = key.lower()
        self._list = [(k, v) for k, v in self._list if k != lk]
        self._list.append((lk, str(value)))

    def __delitem__(self, key: str) -> None:
        lk = key.lower()
        self._list = [(k, v) for k, v in self._list if k != lk]

    def append(self, key: str, value: str) -> None:
        self._list.append((key.lower(), str(value)))

    def setdefault(self, key: str, value: str) -> str:
        lk = key.lower()
        for k, v in self._list:
            if k == lk:
                return v
        self._list.append((lk, str(value)))
        return str(value)

    def getlist(self, key: str) -> list[str]:
        lk = key.lower()
        return [v for k, v in self._list if k == lk]

    def __iter__(self):
        return iter(dict.fromkeys(k for k, _ in self._list))

    def __len__(self) -> int:
        return len({k for k, _ in self._list})

    @property
    def raw(self) -> list[tuple[bytes, bytes]]:
        return [(k.encode("latin-1"), v.encode("latin-1")) for k, v in self._list]

Address = namedtuple("Address", ["host", "port"])


def _parse_form_fallback(content_type: str, raw_body: bytes):
    """Pure-Python fallback for Request.form() when running against an older _native binary without form_items()."""
    import io
    mime = content_type.partition(";")[0].strip().lower()
    if mime == "application/x-www-form-urlencoded":
        return list(parse_qsl(raw_body.decode("utf-8", errors="replace"), keep_blank_values=True))
    if mime != "multipart/form-data":
        return []
    from email.parser import BytesParser

    class _FallbackUpload:
        def __init__(self, filename, ctype, headers, data):
            self.filename = filename
            self.content_type = ctype
            self.headers = headers
            self._buf = io.BytesIO(data)
            self.size = len(data)
            self.rolled = False

        def read(self, size=-1):
            return self._buf.read(size)

        def write(self, data):
            n = self._buf.write(data)
            self.size = max(self.size, self._buf.tell())
            return n

        def seek(self, offset, whence=0):
            return self._buf.seek(offset, whence)

        def tell(self):
            return self._buf.tell()

        def close(self):
            self._buf.close()

    msg = BytesParser().parsebytes(
        b"Content-Type: " + content_type.encode("latin-1") + b"\r\nMIME-Version: 1.0\r\n\r\n" + raw_body
    )
    if not msg.is_multipart():
        return []
    items = []
    for part in msg.get_payload():
        name = part.get_param("name", header="content-disposition")
        if name is None:
            continue
        filename = part.get_param("filename", header="content-disposition")
        payload = part.get_payload(decode=True) or b""
        if filename is not None:
            hdrs = [(k.lower(), str(v)) for k, v in part.items()]
            items.append((name, _FallbackUpload(filename, part.get_content_type(), hdrs, payload)))
        else:
            items.append((name, payload.decode("utf-8", errors="replace")))
    return items


class _RequestState:
    __slots__ = ("_data",)

    def __init__(self, data):
        object.__setattr__(self, "_data", data)

    def __getattr__(self, name):
        try:
            return self._data[name]
        except KeyError:
            raise AttributeError(name) from None

    def __setattr__(self, name, value):
        self._data[name] = value

    def __delattr__(self, name):
        try:
            del self._data[name]
        except KeyError:
            raise AttributeError(name) from None


class _Headers(Mapping):
    """Case-insensitive header mapping using Rust O(1) HeaderMap lookup when backed by a Job."""

    __slots__ = ("_raw", "_job")

    def __init__(self, raw, job=None):
        self._raw = raw
        self._job = job

    def _raw_items(self):
        raw = self._raw
        if raw is None and self._job is not None:
            raw = self._job.headers()
            self._raw = raw
        return raw or ()

    def __getitem__(self, key):
        if self._job is not None and self._raw is None:
            getter = getattr(self._job, "header_get", None)
            if getter is not None:
                val = getter(key.lower())
                if val is None:
                    raise KeyError(key)
                return val
        lower = key.lower()
        for name, value in self._raw_items():
            if name == lower:
                return value.decode("latin-1")
        raise KeyError(key)

    def get(self, key, default=None):
        if self._job is not None and self._raw is None:
            getter = getattr(self._job, "header_get", None)
            if getter is not None:
                val = getter(key.lower())
                return default if val is None else val
        lower = key.lower()
        for name, value in self._raw_items():
            if name == lower:
                return value.decode("latin-1")
        return default

    def __contains__(self, key):
        if not isinstance(key, str):
            return False
        if self._job is not None and self._raw is None:
            getter = getattr(self._job, "header_get", None)
            if getter is not None:
                return getter(key.lower()) is not None
        lower = key.lower()
        return any(name == lower for name, _ in self._raw_items())

    def __iter__(self):
        return iter(dict.fromkeys(name for name, _ in self._raw_items()))

    def __len__(self):
        return len({name for name, _ in self._raw_items()})

    def getlist(self, key):
        if self._job is not None and self._raw is None:
            getter = getattr(self._job, "header_get_all", None)
            if getter is not None:
                return getter(key.lower())
        lower = key.lower()
        return [value.decode("latin-1") for name, value in self._raw_items() if name == lower]

    def mutablecopy(self) -> MutableHeaders:
        return MutableHeaders(self._raw_items())


@dataclass(frozen=True)
class Request:
    method: str
    path: str
    query: str
    path_params: dict[str, str]
    _job: object
    _uploads: list | None = None
    _app: object = None

    @property
    def app(self):
        if self._app is not None:
            return self._app
        return getattr(self._job, "scope", {}).get("app")

    @property
    def root_path(self):
        return getattr(self._job, "root_path", "")

    @cached_property
    def scope(self) -> dict:
        existing = getattr(self._job, "scope", None)
        if isinstance(existing, dict):
            return existing
        http_ver = getattr(self._job, "http_version", None)
        raw_headers = [(k.encode("latin-1"), v) for k, v in self._job.headers()]
        client = self.client
        return {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": http_ver() if callable(http_ver) else "1.1",
            "method": self.method,
            "scheme": "http",
            "path": unquote(self.path),
            "raw_path": self.path.encode("latin-1", errors="ignore"),
            "query_string": self.query.encode("latin-1", errors="ignore"),
            "root_path": self.root_path,
            "headers": raw_headers,
            "client": (client.host, client.port) if client is not None else None,
            "server": None,
            "state": self.state._data,
            "path_params": dict(self.path_params),
            "app": self._app,
        }

    async def _receive(self):
        return {"type": "http.request", "body": self._body, "more_body": False}

    @property
    def receive(self):
        return self._receive

    def url_for(self, name: str, **path_params) -> str:
        app = self.app
        if app is None or not hasattr(app, "url_path_for"):
            raise LookupError(f"No route named {name!r} (application reference unavailable)")
        path = app.url_path_for(name, **path_params)
        return self.base_url.rstrip("/") + path

    @cached_property
    def url(self):
        scheme = getattr(self._job, "scope", {}).get("scheme", "http")
        host = self.headers.get("host", "")
        return URL(scheme, host, unquote(self.path), self.query, "")

    @cached_property
    def state(self):
        existing = getattr(self._job, "scope", None)
        if isinstance(existing, dict):
            return _RequestState(existing.setdefault("state", {}))
        return _RequestState({})

    @cached_property
    def headers(self):
        if hasattr(self._job, "header_get"):
            return _Headers(None, self._job)
        return _Headers(self._job.headers())

    @cached_property
    def cookies(self) -> dict[str, str]:
        native_cookies = getattr(self._job, "cookies", None)
        if native_cookies is not None:
            return native_cookies()
        result: dict[str, str] = {}
        for header in self.headers.getlist("cookie"):
            for part in header.split(";"):
                if "=" in part:
                    key, val = part.split("=", 1)
                    k = key.strip()
                    if k:
                        result[k] = val.strip().strip('"')
        return result

    @cached_property
    def client(self):
        getter = getattr(self._job, "client", None)
        addr = getter() if getter is not None else None
        if addr is None:
            addr = getattr(self._job, "scope", {}).get("client")
        if addr is None:
            return None
        return Address(addr[0], addr[1])

    @cached_property
    def base_url(self) -> str:
        scheme = getattr(self._job, "scope", {}).get("scheme", "http")
        host = self.headers.get("host", "localhost")
        root = self.root_path.rstrip("/")
        return f"{scheme}://{host}{root}/"

    @property
    def query_params(self):
        return dict(parse_qsl(self.query, keep_blank_values=True))

    @cached_property
    def _body(self):
        return self._job.body()

    async def body(self):
        return self._body

    async def stream(self):
        raw = self._body
        if not raw:
            yield b""
            return
        for offset in range(0, len(raw), 65536):
            yield raw[offset:offset + 65536]

    async def is_disconnected(self) -> bool:
        checker = getattr(self._job, "cancelled", None)
        return bool(checker()) if checker is not None else False

    @cached_property
    def auth(self) -> dict | None:
        """Return off-GIL Rust verified auth claims (`scheme`, `sub`, `claims`) if NativeAuthMiddleware ran."""
        getter = getattr(self._job, "verified_auth", None)
        return getter() if getter is not None else None

    @property
    def session(self) -> dict:
        scope = getattr(self._job, "scope", None)
        if not isinstance(scope, dict) or "session" not in scope:
            raise AssertionError("SessionMiddleware must be installed to access request.session")
        return scope["session"]

    async def json(self):
        """Decode the request body as JSON (Rust-accelerated)."""
        try:
            if type(self._job) is _native.Job and "_body" not in self.__dict__:
                return self._job.decode_json()
            return _decode_json_bytes(self._body)
        except ValueError as error:
            raise HTTPException(400, "Invalid JSON body") from error

    async def form(self, *, max_files: int = 1024, max_fields: int = 1024) -> FormData:
        """Parse multipart/form-data or application/x-www-form-urlencoded request body."""
        cached = self.__dict__.get("_parsed_form")
        if cached is not None:
            return cached
        getter = getattr(self._job, "form_items", None)
        raw_items = getter() if getter is not None else None
        if raw_items is None:
            content_type = self.headers.get("content-type", "")
            mime = content_type.partition(";")[0].strip().lower()
            if mime in ("multipart/form-data", "application/x-www-form-urlencoded"):
                raw_body = self._body
                limit = max(len(raw_body) + 1024, 64 * 1024 * 1024)
                parser = _native.begin_form(content_type, limit, 1024 * 1024)
                try:
                    if raw_body:
                        await asyncio.to_thread(parser.send, raw_body)
                    temp_job = _native.local_request(self.method, self.path, self.query, [], [], b"")
                    err = await asyncio.to_thread(parser.finish, temp_job)
                finally:
                    parser.close()
                if err:
                    raise HTTPException(err, "Invalid form data")
                if hasattr(temp_job, "form_items"):
                    raw_items = temp_job.form_items() or []
                else:
                    raw_items = _parse_form_fallback(content_type, raw_body)
            else:
                raw_items = []
        items = []
        uploads = self._uploads
        for name, value in raw_items:
            if isinstance(value, str):
                items.append((name, value))
            else:
                wrapped = UploadFile(value)
                if uploads is not None:
                    uploads.append(wrapped)
                items.append((name, wrapped))
        parsed = FormData(items)
        self.__dict__["_parsed_form"] = parsed
        return parsed


class WebSocketDisconnect(Exception):
    def __init__(self, code=1006, reason=""):
        self.code, self.reason = code, reason or ""
        super().__init__(code, self.reason)


class WebSocket:
    def __init__(self, job, request):
        self._job = job
        self._channel = None
        self._direct = False
        self._has_filters = False
        self._fd = -1
        self._reader_active = False
        self._writer_active = False
        self._on_readable = None
        self._on_writable = None
        self._write_waiter = None
        self._closed = False
        self._read_lock = None
        self._reading = False
        self._waiter = None
        self.path_params = request.path_params
        self.query_params = request.query_params
        self.headers = request.headers

    async def accept(self, subprotocol=None):
        if self._channel is not None or self._closed:
            raise RuntimeError("WebSocket cannot be accepted again")
        external = getattr(self._job, "async_websocket", None)
        if external is not None:
            self._channel = await external.accept(subprotocol)
            return
        loop = asyncio.get_running_loop()
        from threading import get_ident
        owner = get_ident()
        self._loop = loop
        create_future = loop.create_future
        self._create_future = create_future

        supports_direct = getattr(self._job, "supports_direct_ws", None)
        if supports_direct is not None and supports_direct() and hasattr(loop, "add_reader"):
            ready_fut = create_future()

            def handover_ready():
                if not ready_fut.done():
                    ready_fut.set_result(None)

            def wake_handover(
                _get_ident=get_ident,
                _owner=owner,
                _ready=handover_ready,
                _sched=loop.call_soon_threadsafe,
            ):
                if _get_ident() == _owner:
                    _ready()
                else:
                    _sched(_ready)

            direct = self._job.upgrade_direct(subprotocol, wake_handover)
            if direct is None:
                raise WebSocketDisconnect()
            status = direct.try_attach()
            if status == 0:
                await ready_fut
                status = direct.try_attach()
            if status != 1:
                direct.drop_fd()
                raise WebSocketDisconnect()
            fd = direct.fileno()
            if fd < 0:
                direct.drop_fd()
                raise WebSocketDisconnect()
            self._channel = direct
            self._direct = True
            self._fd = fd
            self._reusable_waiter = _NATIVE_WAITER_CLS(loop) if _NATIVE_WAITER_CLS is not None else None

            recv_frame = direct.recv_frame

            def on_readable():
                waiter = self._waiter
                if waiter is not None and not waiter.done():
                    if self._has_filters:
                        frame = recv_frame()
                        if frame is not None:
                            waiter.set_result(frame)
                    else:
                        waiter.set_result(None)
                elif self._reader_active:
                    self._reader_active = False
                    try:
                        loop.remove_reader(fd)
                    except Exception:
                        pass

            def on_writable():
                res = direct.flush_write()
                if res != 0:
                    if self._writer_active:
                        self._writer_active = False
                        try:
                            loop.remove_writer(fd)
                        except Exception:
                            pass
                    waiter = self._write_waiter
                    if waiter is not None and not waiter.done():
                        waiter.set_result(res)

            self._on_readable = on_readable
            self._on_writable = on_writable
            return

        def ready():
            waiter = self._waiter
            if waiter is not None and not waiter.done():
                waiter.set_result(None)

        def wake(_get_ident=get_ident, _owner=owner, _ready=ready, _sched=loop.call_soon_threadsafe):
            if _get_ident() == _owner:
                _ready()
            else:
                _sched(_ready)

        self._channel = self._job.upgrade(subprotocol, wake)
        if self._channel is None:
            raise WebSocketDisconnect()

    def configure_filters(self, *, heartbeat_ping=None, heartbeat_pong=None, silence_rms_threshold=None):
        """Enable off-Python Rust WebSocket filters (JSON heartbeat auto-reply / PCM16 silence gate)."""
        channel = self._connected()
        configure = getattr(channel, "configure_filters", None)
        if configure is not None:
            configure(heartbeat_ping, heartbeat_pong, silence_rms_threshold)
            self._has_filters = bool(
                heartbeat_ping is not None
                or (silence_rms_threshold is not None and silence_rms_threshold > 0)
            )

    def _cleanup(self):
        if not self._direct:
            return
        fd = self._fd
        loop = getattr(self, "_loop", None)
        if loop is not None and fd >= 0:
            if self._reader_active:
                self._reader_active = False
                try:
                    loop.remove_reader(fd)
                except Exception:
                    pass
            if self._writer_active:
                self._writer_active = False
                try:
                    loop.remove_writer(fd)
                except Exception:
                    pass
        self._fd = -1
        if self._channel is not None:
            self._channel.drop_fd()

    def _connected(self):
        if self._channel is None or self._closed:
            raise RuntimeError("WebSocket must be accepted and open")
        return self._channel

    async def _finish_direct_write(self, status):
        if status < 0:
            self._closed = True
            self._cleanup()
            raise WebSocketDisconnect()
        while status == 0:
            if not self._writer_active:
                self._loop.add_writer(self._fd, self._on_writable)
                self._writer_active = True
            waiter = self._create_future()
            self._write_waiter = waiter
            try:
                status = await waiter
            finally:
                self._write_waiter = None
        if status < 0:
            self._closed = True
            self._cleanup()
            raise WebSocketDisconnect()

    async def _send(self, method, value):
        channel = self._connected()
        external = getattr(channel, "send_message", None)
        if external is not None:
            await external(method, value)
            return
        status = getattr(channel, "try_" + method)(value)
        if status < 0 or (status == 0 and not await asyncio.to_thread(getattr(channel, method), value)):
            raise WebSocketDisconnect()

    def send_text(self, content):
        if self._direct and not self._closed:
            res = self._channel.send_text(content)
            if res == 1 and _DONE_AWAITABLE is not None:
                return _DONE_AWAITABLE
            return self._finish_direct_write(res)
        return self._send("send_text", content)

    def send_bytes(self, content):
        if self._direct and not self._closed:
            res = self._channel.send_bytes(content)
            if res == 1 and _DONE_AWAITABLE is not None:
                return _DONE_AWAITABLE
            return self._finish_direct_write(res)
        return self._send("send_bytes", content)

    def send_json(self, content):
        return self.send_text(_JSON_ENCODE(content))

    async def _receive(self, expected=None):
        if self._reading or self._read_lock is not None:
            if self._read_lock is None:
                self._read_lock = asyncio.Lock()
            async with self._read_lock:
                return await self._receive_unlocked(expected)
        self._reading = True
        try:
            return await self._receive_unlocked(expected)
        finally:
            self._reading = False

    async def _receive_direct(self, expected):
        channel = self._channel
        frame = channel.try_buffered_frame()
        if frame is None:
            if not self._reader_active:
                self._loop.add_reader(self._fd, self._on_readable)
                self._reader_active = True
            reusable = getattr(self, "_reusable_waiter", None)
            if self._has_filters:
                if reusable is not None:
                    reusable.reset()
                    waiter = reusable
                else:
                    waiter = self._create_future()
                self._waiter = waiter
                try:
                    frame = await waiter
                finally:
                    self._waiter = None
            else:
                recv_frame = channel.recv_frame
                while True:
                    if reusable is not None:
                        reusable.reset()
                        waiter = reusable
                    else:
                        waiter = self._create_future()
                    self._waiter = waiter
                    try:
                        await waiter
                    finally:
                        self._waiter = None
                    frame = recv_frame()
                    if frame is not None:
                        break
        kind, value, code = frame
        if kind == 0:
            self._closed = True
            self._cleanup()
            raise WebSocketDisconnect(code, value)
        if expected is None:
            return kind, value
        if kind != expected:
            raise RuntimeError("Unexpected WebSocket frame type")
        return value

    async def receive_batch(self, max_frames: int = 32) -> list[tuple[int, object]]:
        """L3 burst frame batching: return up to `max_frames` ready `(kind, value)` frames at once."""
        channel = self._connected()
        if not self._direct:
            kind, value = await self._receive(None)
            return [(kind, value)]
        frames = channel.recv_batch(max_frames)
        if not frames:
            if not self._reader_active:
                self._loop.add_reader(self._fd, self._on_readable)
                self._reader_active = True
            reusable = getattr(self, "_reusable_waiter", None)
            while not frames:
                if reusable is not None:
                    reusable.reset()
                    waiter = reusable
                else:
                    waiter = self._create_future()
                self._waiter = waiter
                try:
                    await waiter
                finally:
                    self._waiter = None
                frames = channel.recv_batch(max_frames)
        out = []
        for kind, value, code in frames:
            if kind == 0:
                self._closed = True
                self._cleanup()
                if out:
                    return out
                raise WebSocketDisconnect(code, value)
            out.append((kind, value))
        return out

    async def _receive_unlocked(self, expected=None):
        channel = self._connected()
        if self._direct:
            return await self._receive_direct(expected)
        external = getattr(channel, "next_message", None)
        if external is not None:
            frame = await external()
        else:
            poll = channel.poll_receive
            create_future = getattr(self, "_create_future", None) or self._loop.create_future
            while True:
                frame = poll()
                if frame is not None:
                    break
                waiter = create_future()
                self._waiter = waiter
                try:
                    await waiter
                finally:
                    self._waiter = None
        kind, value, code = frame
        if kind == 0:
            self._closed = True
            self._cleanup()
            raise WebSocketDisconnect(code, value)
        if expected is None:
            return kind, value
        if kind != expected:
            raise RuntimeError("Unexpected WebSocket frame type")
        return value

    async def receive_text(self):
        if self._direct and not self._closed and not self._reading and self._read_lock is None:
            self._reading = True
            try:
                return await self._receive_direct(1)
            finally:
                self._reading = False
        return await self._receive(1)

    async def receive_bytes(self):
        if self._direct and not self._closed and not self._reading and self._read_lock is None:
            self._reading = True
            try:
                return await self._receive_direct(2)
            finally:
                self._reading = False
        return await self._receive(2)

    async def receive_json(self):
        return _decode_json_bytes(await self.receive_text())

    async def iter_text(self):
        try:
            while True:
                yield await self.receive_text()
        except WebSocketDisconnect:
            return

    async def close(self, code=1000, reason=""):
        if self._closed:
            self._cleanup()
            return
        if self._channel is None:
            self._job.respond(*_json_response(403, {"detail": "WebSocket denied"}))
        elif self._direct:
            self._channel.close(code, reason)
            self._cleanup()
        elif hasattr(self._channel, "close_message"):
            await self._channel.close_message(code, reason)
        else:
            await asyncio.to_thread(self._channel.close, code, reason)
        self._closed = True
