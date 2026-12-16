"""Dependency-free TestClient using in-memory messages on an asyncio loop."""

import asyncio
import json
import mimetypes
import threading
from contextlib import contextmanager
from http.cookies import SimpleCookie
from urllib.parse import unquote, urlencode, urlsplit
from uuid import uuid4

from .native import WebSocketDisconnect, _Headers


def _part_name(name):
    if any(character in name for character in "\r\n"):
        raise ValueError("Invalid multipart field name")
    return name.replace("\\", "\\\\").replace('"', '\\"')


def _multipart(data, files):
    boundary = uuid4().hex

    def chunks():
        for name, field in (data or {}).items():
            for value in field if isinstance(field, (list, tuple)) else (field,):
                yield (f'--{boundary}\r\nContent-Disposition: form-data; name="{_part_name(name)}"'
                       f'\r\n\r\n{value}\r\n').encode()
        for name, file in files.items() if hasattr(files, "items") else files:
            if isinstance(file, tuple):
                filename, content, *types = file
                media_type = types[0] if types else mimetypes.guess_type(filename)[0]
            else:
                filename, content, media_type = getattr(file, "name", "upload"), file, None
            media_type = media_type or "application/octet-stream"
            if any(character in media_type for character in "\r\n"):
                raise ValueError("Invalid multipart media type")
            yield (f'--{boundary}\r\nContent-Disposition: form-data; name="{_part_name(name)}"; '
                   f'filename="{_part_name(filename)}"\r\nContent-Type: {media_type}\r\n\r\n').encode()
            if hasattr(content, "read"):
                while chunk := content.read(65536):
                    yield chunk.encode() if isinstance(chunk, str) else chunk
            else:
                for offset in range(0, len(content), 65536):
                    chunk = content[offset:offset + 65536]
                    yield chunk.encode() if isinstance(chunk, str) else chunk
            yield b"\r\n"
        yield f"--{boundary}--\r\n".encode()
    return chunks(), f"multipart/form-data; boundary={boundary}"


class _Connection:
    def __init__(self, run, task, incoming, outgoing):
        self.run, self.task, self.incoming, self.outgoing = run, task, incoming, outgoing

    async def next(self):
        if not self.outgoing.empty():
            return self.outgoing.get_nowait()
        pending = asyncio.create_task(self.outgoing.get())
        try:
            done, _ = await asyncio.wait((pending, self.task), return_when=asyncio.FIRST_COMPLETED)
            if pending in done:
                return pending.result()
            self.task.result()
            raise RuntimeError("Application finished without another message")
        finally:
            if not pending.done():
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)

    async def close(self, message):
        if not self.task.done():
            self.incoming.put_nowait(message)
            self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)

    async def finish(self):
        await self.task


class TestResponse:
    def __init__(self, connection, status, headers):
        self._connection, self.status_code = connection, status
        self.headers = _Headers([(name.decode("ascii"), value) for name, value in headers])
        self._body = None
        self._finished = False

    def iter_bytes(self):
        if self._body is not None:
            if self._body:
                yield self._body
            return
        while not self._finished:
            message = self._connection.run(self._connection.next())
            if message["type"] != "http.response.body":
                raise RuntimeError("Unexpected HTTP response message")
            self._finished = not message.get("more_body", False)
            if message.get("body"):
                yield message["body"]

    def iter_lines(self):
        import codecs
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        tail = ""
        for chunk in self.iter_bytes():
            pieces = (tail + decoder.decode(chunk)).split("\n")
            tail = pieces.pop()
            yield from (line.rstrip("\r") for line in pieces)
        tail += decoder.decode(b"", final=True)
        if tail:
            yield tail.rstrip("\r")

    @property
    def content(self):
        if self._body is None:
            self._body = b"".join(self.iter_bytes())
        return self._body

    @property
    def text(self):
        return self.content.decode("utf-8", errors="replace")

    def json(self):
        return json.loads(self.content)


class WebSocketSession:
    def __init__(self, connection, accepted_subprotocol):
        self._connection = connection
        self.accepted_subprotocol = accepted_subprotocol

    def send_text(self, text):
        self._send("text", text)

    def send_bytes(self, data):
        self._send("bytes", data)

    def send_json(self, data):
        self.send_text(json.dumps(data))

    def _send(self, key, value):
        async def deliver():
            self._connection.incoming.put_nowait({"type": "websocket.receive", key: value})
        self._connection.run(deliver())

    def receive(self):
        message = self._connection.run(self._connection.next())
        if message["type"] == "websocket.close":
            raise WebSocketDisconnect(message.get("code", 1000), message.get("reason"))
        return message

    def receive_text(self):
        return self.receive()["text"]

    def receive_bytes(self):
        return self.receive()["bytes"]

    def receive_json(self):
        return json.loads(self.receive_text())


class TestClient:
    __test__ = False

    def __init__(self, app, base_url="http://testserver", *, headers=None, cookies=None, timeout=10,
                 raise_server_exceptions=True):
        self.app, self.base_url = app, urlsplit(base_url)
        self.headers, self.cookies = dict(headers or {}), dict(cookies or {})
        self.timeout = timeout
        self.raise_server_exceptions = raise_server_exceptions
        self._loop = None
        self._thread = None
        self._state = {}
        self._lifespan = None
        self._in_context = False

    def _start_loop(self):
        if self._loop is None:
            self._loop = asyncio.new_event_loop()
            self._thread = threading.Thread(target=self._loop.run_forever, name="hutaoapi-test", daemon=True)
            self._thread.start()

    def __enter__(self):
        if self._in_context:
            raise RuntimeError("TestClient is already running")
        self._start_loop()
        self._in_context = True
        try:
            self._run(self._startup())
        except BaseException:
            self._in_context = False
            self._stop()
            raise
        return self

    async def _startup(self):
        self._state = {}
        self._lifespan = await self._connect({"type": "lifespan", "state": self._state},
                                             {"type": "lifespan.startup"})
        if (await self._lifespan.next())["type"] == "lifespan.startup.failed":
            await self._lifespan.finish()

    async def _shutdown(self):
        if self._lifespan is not None:
            self._lifespan.incoming.put_nowait({"type": "lifespan.shutdown"})
            await self._lifespan.next()
            await self._lifespan.finish()
            self._lifespan = None

    def _run(self, coroutine):
        if self._loop is None:
            self._start_loop()
        future = asyncio.run_coroutine_threadsafe(coroutine, self._loop)
        try:
            return future.result(self.timeout)
        except TimeoutError:
            future.cancel()
            raise

    def _stop(self):
        if self._loop is not None:
            loop, thread = self._loop, self._thread
            self._loop = None
            self._thread = None
            try:
                loop.call_soon_threadsafe(loop.stop)
                if thread is not None and thread.is_alive():
                    thread.join(timeout=2)
            finally:
                if not loop.is_closed():
                    loop.close()

    def close(self):
        if self._loop is not None:
            try:
                if self._lifespan is not None:
                    self._run(self._shutdown())
                self._run(self._loop.shutdown_asyncgens())
                self._run(self._loop.shutdown_default_executor())
            except Exception:
                pass
            finally:
                self._in_context = False
                self._stop()

    def __exit__(self, *error):
        try:
            self._run(self._shutdown())
        finally:
            self._in_context = False
            try:
                self._run(self._loop.shutdown_asyncgens())
                self._run(self._loop.shutdown_default_executor())
            finally:
                self._stop()

    def __del__(self):
        try:
            self._stop()
        except Exception:
            pass

    def _scope(self, protocol, url, method="GET", params=None, headers=None, cookies=None):
        target = urlsplit(url)
        query = "&".join(part for part in (target.query, urlencode(params, doseq=True) if params else "") if part)
        request_headers = {name.lower(): str(value) for name, value in self.headers.items()}
        request_headers.update((name.lower(), str(value)) for name, value in (headers or {}).items())
        request_headers.setdefault("host", target.netloc or self.base_url.netloc)
        jar = SimpleCookie({**self.cookies, **(cookies or {})})
        if jar:
            request_headers.setdefault("cookie", "; ".join(f"{key}={entry.coded_value}" for key, entry in jar.items()))
        path = target.path or "/"
        from urllib.parse import quote
        raw = quote(path, safe="/%")
        return {"type": protocol, "method": method.upper(), "http_version": "1.1",
                "path": unquote(raw), "raw_path": raw.encode("ascii"), "root_path": "",
                "query_string": query.encode("ascii"), "scheme": "ws" if protocol == "websocket" else self.base_url.scheme,
                "headers": [(name.encode("ascii"), value.encode("latin-1")) for name, value in request_headers.items()],
                "scope_version": "3.0", "asgi": {"version": "3.0", "spec_version": "2.5"},
                "state": self._state.copy(), "extensions": {"websocket.http.response": {}},
                "client": ("testclient", 50000), "server": (self.base_url.hostname, self.base_url.port or 80)}

    async def _connect(self, scope, first, chunks=None):
        incoming, outgoing = asyncio.Queue(), asyncio.Queue(1)
        if first is not None:
            incoming.put_nowait(first)

        async def receive():
            nonlocal chunks
            if chunks is not None:
                if (chunk := next(chunks, None)) is not None:
                    return {"type": "http.request", "body": chunk, "more_body": True}
                chunks = None
                return {"type": "http.request", "body": b""}
            return await incoming.get()

        task = asyncio.create_task(self.app(scope, receive, outgoing.put))
        return _Connection(self._run, task, incoming, outgoing)

    @contextmanager
    def stream(self, method, url, *, params=None, headers=None, cookies=None, json=None, data=None, files=None, content=None):
        headers = {name.lower(): value for name, value in (headers or {}).items()}
        chunks = None
        if files:
            chunks, media = _multipart(data, files)
            payload = b""
            headers.setdefault("content-type", media)
        elif json is not None:
            payload = __import__("json").dumps(json).encode()
            headers.setdefault("content-type", "application/json")
        elif isinstance(data, dict):
            payload = urlencode(data, doseq=True).encode()
            headers.setdefault("content-type", "application/x-www-form-urlencoded")
        else:
            payload = content if content is not None else data or b""
            payload = payload.encode() if isinstance(payload, str) else payload
        if payload:
            headers.setdefault("content-length", str(len(payload)))
        scope = self._scope("http", url, method, params, headers, cookies)
        first = None if chunks is not None else {"type": "http.request", "body": payload}
        connection = self._run(self._connect(scope, first, chunks))
        response = None
        try:
            start = self._run(connection.next())
            if start["type"] != "http.response.start":
                raise RuntimeError("Expected an HTTP response start")
            response = TestResponse(connection, start["status"], start.get("headers", ()))
            for cookie in response.headers.getlist("set-cookie"):
                new = SimpleCookie(cookie)
                self.cookies.update((key, item.value) for key, item in new.items())
            yield response
        finally:
            if response is not None and response._finished:
                self._run(connection.finish())
            else:
                self._run(connection.close({"type": "http.disconnect"}))

    def request(self, method, url, **options):
        with self.stream(method, url, **options) as response:
            _ = response.content
            return response

    def get(self, url, **options):
        return self.request("GET", url, **options)

    def post(self, url, **options):
        return self.request("POST", url, **options)

    def put(self, url, **options):
        return self.request("PUT", url, **options)

    def patch(self, url, **options):
        return self.request("PATCH", url, **options)

    def delete(self, url, **options):
        return self.request("DELETE", url, **options)

    def options(self, url, **options):
        return self.request("OPTIONS", url, **options)

    def head(self, url, **options):
        return self.request("HEAD", url, **options)

    @contextmanager
    def websocket_connect(self, url, *, subprotocols=None, headers=None, cookies=None):
        scope = self._scope("websocket", url, headers=headers, cookies=cookies)
        scope["subprotocols"] = list(subprotocols or ())
        if subprotocols:
            scope["headers"].append((b"sec-websocket-protocol", ", ".join(subprotocols).encode("ascii")))
        connection = self._run(self._connect(scope, {"type": "websocket.connect"}))
        try:
            response = self._run(connection.next())
            if response["type"] != "websocket.accept":
                raise WebSocketDisconnect(response.get("code", 1008), response.get("reason"))
            yield WebSocketSession(connection, response.get("subprotocol"))
        finally:
            self._run(connection.close({"type": "websocket.disconnect", "code": 1000}))
