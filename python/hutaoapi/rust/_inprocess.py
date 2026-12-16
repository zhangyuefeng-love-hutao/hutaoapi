"""Message transport for the existing route and binding pipeline."""

import asyncio
from urllib.parse import quote, unquote

from . import _native
from .middleware import _cancel, _capture
from .native import _SyncRunner, _Transports


def _wire_headers(headers):
    return [(name.lower().encode("ascii"), value.encode("latin-1")) for name, value in headers.items()]


class LocalJob:
    def __init__(self, native, scope):
        self.native = native
        self.root_path = scope.get("root_path", "")
        self.scope = scope

    def __getattr__(self, key):
        return getattr(self.native, key)


class _Socket:
    def __init__(self, job, receive, send, extensions):
        self.job, self.receive, self.send, self.extensions = job, receive, send, extensions
        self.open = self.closed = False

    async def accept(self, subprotocol):
        if self.open or self.closed:
            raise RuntimeError("WebSocket cannot be accepted again")
        message = await self.receive()
        if message["type"] != "websocket.connect":
            from .native import WebSocketDisconnect
            raise WebSocketDisconnect(message.get("code", 1006))
        await self.send({"type": "websocket.accept", "subprotocol": subprotocol})
        self.open = True
        return self

    async def send_message(self, method, value):
        await self.send({"type": "websocket.send", "text" if method == "send_text" else "bytes": value})

    async def next_message(self):
        message = await self.receive()
        if message["type"] == "websocket.disconnect":
            self.closed = True
            return 0, message.get("reason"), message.get("code", 1005)
        if message.get("text") is not None:
            return 1, message["text"], 0
        return 2, message.get("bytes", b""), 0

    async def close_message(self, code, reason=""):
        if not self.closed:
            self.closed = True
            await self.send({"type": "websocket.close", "code": code, "reason": reason})

    async def deny(self, reply):
        if self.closed:
            return
        if reply and "websocket.http.response" in self.extensions and not self.open:
            status, media, body, headers = reply
            await self.send({"type": "websocket.http.response.start", "status": status,
                             "headers": [(b"content-type", media.encode("ascii")), *headers]})
            await self.send({"type": "websocket.http.response.body", "body": body})
            self.closed = True
        else:
            await self.close_message(1000 if self.open else 1008)


class _SocketJob(LocalJob):
    def __init__(self, native, scope, receive, send):
        super().__init__(native, scope)
        self.async_websocket = _Socket(self, receive, send, scope.get("extensions", {}))
        self.reply = None

    def respond(self, status, media, body, headers=None):
        self.reply = (status, media, body, _wire_headers(dict(headers or ())))

    def respond_json(self, status, body, headers=None):
        self.respond(status, "application/json", body, headers)

    def respond_py_json(self, status, value, default=None, headers=None):
        from .native import _RUST_JSON_DUMPS, _encode_json_bytes
        body = _RUST_JSON_DUMPS(value, default) if _RUST_JSON_DUMPS is not None else _encode_json_bytes(value)
        self.respond(status, "application/json", body, headers)


class Gateway:
    def __init__(self, app):
        self.app = app
        native, mounts = app._native_routes()
        self.routes = [route for route, _, _ in native]
        self.handlers = [handler for _, _, handler in native]
        self.mounts = [path for path, _, _ in mounts]
        for _, http, websocket in mounts:
            self.handlers.extend((http, websocket))
        self.selector = _native.RouteSelector(self.routes, self.mounts)
        self.cors = _native.CorsPolicy(app._cors_options) if app._cors_options else None
        limit = asyncio.Semaphore(app._sync_concurrency) if app._sync_concurrency else None
        self.sync_limit = _SyncRunner(None, limit)

    async def __call__(self, scope, receive, send):
        websocket = scope["type"] == "websocket"
        method = "GET" if websocket else scope["method"]
        if self.cors and not websocket:
            headers = scope.get("headers", [])
            origin = next((value for name, value in headers if name.lower() == b"origin"), None)
            if origin is not None:
                if method == "OPTIONS" and (preflight := self.cors.preflight(method, headers)):
                    status, headers, body = preflight
                    body = body.encode("ascii")
                    await self._simple(send, status, [*_byte_headers(headers),
                                                      (b"content-length", str(len(body)).encode())], body)
                    return

                async def cors_send(message, downstream=send):
                    if message["type"] == "http.response.start":
                        message = {**message, "headers": _byte_headers(
                            self.cors.actual(origin, message.get("headers", [])))}
                    await downstream(message)

                send = cors_send
        raw_path = scope.get("raw_path")
        path = raw_path.decode("ascii") if raw_path else quote(scope["path"], safe="/")
        root = scope.get("root_path", "")
        if root and (path == root or path.startswith(root + "/")):
            path = path[len(root):] or "/"
        query = scope.get("query_string", b"").decode("ascii")
        index, params, allowed = self.selector.select(path, method, websocket)
        if index is None:
            if websocket:
                await send({"type": "websocket.close", "code": 1008})
            elif self.app._exception_callbacks:
                raw = _native.local_request(method, path, query, scope.get("headers", []), [], b"")
                handler = self.app._routing_error(405 if allowed else 404, allowed)
                await self._serve_http(handler, LocalJob(raw, scope), method, receive, send, _Transports())
            else:
                await self._simple(send, 405 if allowed else 404,
                                   [(b"allow", ", ".join(allowed).encode())] if allowed else [])
            return
        if index >= len(self.routes) and hasattr(self.handlers[index], "mounted_application"):
            handler = self.handlers[index]
            tail = path[len(handler.mount_path):] or "/"
            child_scope = {**scope, "root_path": root + handler.mount_path,
                           "raw_path": tail.encode("utf-8"), "path": unquote(tail)}
            await handler.mounted_application(child_scope, receive, send)
            return
        if index < len(self.routes) and self.routes[index][3] is not None:
            status, body = self.routes[index][3]
            await self._simple(send, status, [(b"content-type", b"application/json"),
                                              (b"content-length", str(len(body)).encode())],
                               b"" if method == "HEAD" else bytes(body))
            return
        is_form = index < len(self.routes) and self.routes[index][4]
        headers = scope.get("headers", [])
        media = next((value.decode("latin-1") for name, value in headers
                      if name.lower() == b"content-type"), "")
        mime = media.partition(";")[0].strip().lower()
        limit = self.app._max_upload_bytes if (is_form or mime == "multipart/form-data") else self.app._max_body_bytes
        body = bytearray()
        form = (_native.begin_form(media, limit, self.app._spool_threshold)
                if is_form and mime in ("multipart/form-data", "application/x-www-form-urlencoded") else None)
        try:
            if not websocket:
                size = 0
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        return
                    chunk = message.get("body", b"")
                    size += len(chunk)
                    if size > limit:
                        await self._simple(send, 413)
                        return
                    if form:
                        if chunk and not await asyncio.to_thread(form.send, chunk):
                            break
                    else:
                        body.extend(chunk)
                    if not message.get("more_body", False):
                        break
            raw = _native.local_request(method, path, query, headers, params, bytes(body))
            error = await asyncio.to_thread(form.finish, raw) if form else 0
        finally:
            if form:
                form.close()
        if error:
            await self._simple(send, error)
            return
        active = _Transports()
        if websocket:
            job = _SocketJob(raw, scope, receive, send)
            await self.handlers[index](job, self.sync_limit, active)
            await job.async_websocket.deny(job.reply)
            return
        await self._serve_http(self.handlers[index], LocalJob(raw, scope), method, receive, send, active)

    async def _serve_http(self, handler, job, method, receive, send, active):
        async def disconnected():
            while (await receive())["type"] != "http.disconnect":
                await asyncio.sleep(0)

        serving = asyncio.create_task(self._reply(handler, job, method, send, active))
        watching = asyncio.create_task(disconnected())
        try:
            done, _ = await asyncio.wait((serving, watching), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            await _cancel((serving, watching))

    async def _reply(self, handler, job, method, send, active):
        tasks = []
        try:
            reply = await _capture(handler, job, self.sync_limit, active, tasks)
            headers = _wire_headers(reply.headers)
            if reply.file is not None:
                location, filename, disposition = reply.file
                status, headers, stream = await asyncio.to_thread(
                    _native.local_file, job.native, location, reply.status_code, reply.media_type, filename,
                    disposition, list(reply.headers.items()))
                await send({"type": "http.response.start", "status": status,
                            "headers": [(name.encode("ascii"), bytes(value)) for name, value in headers]})
                while method != "HEAD" and (chunk := await asyncio.to_thread(stream.next)) is not None:
                    await send({"type": "http.response.body", "body": chunk, "more_body": True})
                await send({"type": "http.response.body", "body": b""})
            elif reply.stream is not None and method != "HEAD":
                if reply.media_type and not any(name == b"content-type" for name, _ in headers):
                    headers.append((b"content-type", reply.media_type.encode("ascii")))
                await send({"type": "http.response.start", "status": reply.status_code, "headers": headers})
                async for chunk in reply.stream:
                    await send({"type": "http.response.body", "body": chunk, "more_body": True})
                await send({"type": "http.response.body", "body": b""})
            else:
                if reply.media_type and not any(name == b"content-type" for name, _ in headers):
                    headers.append((b"content-type", reply.media_type.encode("ascii")))
                if reply.status_code not in (204, 304) and not any(name == b"content-length" for name, _ in headers):
                    headers.append((b"content-length", str(len(reply.body)).encode()))
                await self._simple(send, reply.status_code, headers, b"" if method == "HEAD" else reply.body)
        finally:
            await _cancel(tasks)

    @staticmethod
    async def _simple(send, status, headers=(), body=b""):
        await send({"type": "http.response.start", "status": status, "headers": list(headers)})
        await send({"type": "http.response.body", "body": body})


def _byte_headers(headers):
    return [(bytes(name), bytes(value)) for name, value in headers]
