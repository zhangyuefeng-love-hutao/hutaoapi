"""Adapt ASGI applications mounted on the native Rust listener."""

from urllib.parse import unquote

from . import _native


class MountedJob:
    """Expose the child's path while retaining the original native request."""

    def __init__(self, job, root_path):
        self.job = job
        self.root_path = root_path

    def __getattr__(self, name):
        return getattr(self.job, name)

    def metadata(self):
        method, path, query = self.job.metadata()
        return method, path[len(self.root_path):] or "/", query


def child_handler(handler, root_path):
    async def run(job, limit, active):
        await handler(MountedJob(job, root_path), limit, active)
    return run


def asgi_handler(application, root_path, websocket, *, expose_native=False):
    from .native import Request, StreamingResponse, WebSocket, WebSocketDisconnect, _write_stream

    async def run(job, _limit, active):
        child_job = MountedJob(job, root_path)
        method, path, query = child_job.metadata()
        raw_headers = job.headers()
        original = getattr(job, "scope", {})
        version = getattr(job, "http_version", None)
        client = getattr(job, "client", None)
        scheme = original.get("scheme", "http")
        if websocket:
            scheme = "wss" if scheme in ("https", "wss") else "ws"
        scope = {
            **original,
            "type": "websocket" if websocket else "http",
            "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": original.get("http_version") or (version() if version else "1.1"),
            "scheme": scheme,
            "method": method,
            "root_path": root_path or getattr(job, "root_path", ""),
            "path": unquote(path),
            "raw_path": path.encode("ascii"),
            "query_string": query.encode("ascii"),
            "headers": [(name.encode("ascii"), value) for name, value in raw_headers],
            "client": original.get("client") or (client() if client else None),
            "server": original.get("server"),
            "state": original.setdefault("state", {}) if expose_native else original.get("state", {}),
        }
        if expose_native:
            scope["extensions"] = {"hutao.native": (job, _limit, active)}
        sent = False

        if websocket:
            socket = WebSocket(job, Request(method, path, query, {}, job))
            protocols = socket.headers.get("sec-websocket-protocol", "")
            scope["subprotocols"] = [part.strip() for part in protocols.split(",") if part.strip()]

            async def receive():
                nonlocal sent
                if not sent:
                    sent = True
                    return {"type": "websocket.connect"}
                try:
                    kind, value = await socket._receive()
                except WebSocketDisconnect as error:
                    return {"type": "websocket.disconnect", "code": error.code, "reason": error.reason}
                key = "text" if kind == 1 else "bytes"
                return {"type": "websocket.receive", key: value}

            async def send(message):
                kind = message["type"]
                if kind == "websocket.accept":
                    await socket.accept(message.get("subprotocol"))
                elif kind == "websocket.send":
                    if message.get("text") is not None:
                        await socket.send_text(message["text"])
                    else:
                        await socket.send_bytes(message["bytes"])
                elif kind == "websocket.close":
                    await socket.close(message.get("code", 1000), message.get("reason", ""))
                else:
                    raise RuntimeError(f"Unsupported ASGI message {kind}")

            try:
                await application(scope, receive, send)
            finally:
                await socket.close()
            return

        import asyncio
        state = _native.AsgiHttpResponse()
        raw_response = not expose_native and hasattr(job, "respond_asgi")
        complete = asyncio.Event()
        status = None
        headers = None
        task = None
        producer = None

        async def receive():
            nonlocal sent
            if sent:
                await complete.wait()
                return {"type": "http.disconnect"}
            sent = True
            return {"type": "http.request", "body": job.body(), "more_body": False}

        async def chunks():
            while True:
                item = await producer.get()
                if item is None:
                    return
                yield item

        async def send(message):
            nonlocal status, headers, task, producer
            if message["type"] == "http.response.start":
                status, headers = state.start(message)
                return
            if message["type"] != "http.response.body":
                raise RuntimeError("Unexpected ASGI HTTP response message")
            more = message.get("more_body", False)
            body = message.get("body", b"")
            if not isinstance(body, bytes):
                raise TypeError("ASGI HTTP response body must be bytes")
            state.body(more)
            if task is None:
                if not raw_response:
                    pairs = headers.pairs()
                    media_type = next((value for key, value in pairs if key == "content-type"),
                                      "application/octet-stream")
                    response_headers = [(key, value) for key, value in pairs if key != "content-type"]
                if not more:
                    if raw_response:
                        job.respond_asgi(status, headers, body)
                    else:
                        job.respond(status, media_type, body, response_headers)
                    complete.set()
                    return
                producer = asyncio.Queue(1)
                if raw_response:
                    response = StreamingResponse(chunks(), status)
                    task = asyncio.create_task(_write_stream(job, response, None, active, asgi_headers=headers))
                else:
                    response = StreamingResponse(chunks(), status, media_type=media_type)
                    task = asyncio.create_task(_write_stream(job, response, response_headers, active))
            if body:
                await enqueue(body)
            if not more:
                await enqueue(None)
                complete.set()

        async def enqueue(item):
            if task.done():
                task.result()
                raise OSError("HTTP client disconnected")
            pending = asyncio.create_task(producer.put(item))
            try:
                done, _ = await asyncio.wait((pending, task), return_when=asyncio.FIRST_COMPLETED)
                if pending not in done:
                    task.result()
                    raise OSError("HTTP client disconnected")
            finally:
                if not pending.done():
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)

        try:
            await application(scope, receive, send)
            if not state.finished:
                raise RuntimeError("ASGI application did not complete its response")
            if task is not None:
                await task
        finally:
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    run.mounted_application = application
    run.mount_path = root_path
    return run


def collect_mounts(app, prefix, native_static, native):
    """Keep parent HTTP layers around native, file and ASGI children alike."""
    from ._app import HutaoAPI
    from ._responses import _json_response
    from .staticfiles import StaticFiles

    async def reject_socket(job, limit, active):
        job.respond(*_json_response(404, {"detail": "Not Found"}))

    mounts, static_mounts = [], []
    direct_static = native_static and not app._middleware and not app._exception_callbacks
    for path, (child, _) in app._mounts.items():
        root = prefix + path
        if isinstance(child, HutaoAPI):
            routes, additions, *files = child._native_routes(root, native_static=direct_static)
            if files:
                static_mounts.extend(files[0])
            for spec, websocket, handler in routes:
                if app._middleware and not websocket:
                    spec = (*spec[:3], None, spec[4])
                    handler = app._wrap_middleware(handler, spec[4])
                native.append((spec, websocket, handler))
            mounts.extend(additions)
        elif isinstance(child, StaticFiles):
            if direct_static:
                static_mounts.append((root, child.directory, child.html))
            else:
                mounts.append((root, child._mounted(root, app._handle_http_error), reject_socket))
        else:
            mounts.append((root, asgi_handler(child, root, False), asgi_handler(child, root, True)))
    if app._middleware:
        mounts = [(root, app._wrap_middleware(http, False), ws) for root, http, ws in mounts]
    return mounts, static_mounts
