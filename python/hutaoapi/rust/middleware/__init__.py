"""Middleware declaration and optional Python response interception."""

import asyncio
from dataclasses import dataclass

from ._filter import HTTPFilter, wrap_filter


class CORSMiddleware:
    """Declarative configuration for the native CORS layer."""

    def __init__(self, *, allow_origins=(), allow_methods=("GET",), allow_headers=(),
                 allow_credentials=False, allow_origin_regex=None, expose_headers=(), max_age=600):
        self.options = (list(allow_origins), [method.upper() for method in allow_methods],
                        list(allow_headers), allow_credentials, allow_origin_regex, list(expose_headers), max_age)


class GZipMiddleware:
    """Declarative configuration for the native pure-Rust GZip compression layer."""

    def __init__(self, *, minimum_size: int = 500, compresslevel: int = 6):
        if not isinstance(minimum_size, int) or minimum_size < 0:
            raise ValueError("minimum_size must be a non-negative integer")
        if not isinstance(compresslevel, int) or not 1 <= compresslevel <= 9:
            raise ValueError("compresslevel must be between 1 and 9")
        self.minimum_size = minimum_size
        self.compresslevel = compresslevel


class RateLimitMiddleware:
    """Declarative configuration for the native pure-Rust per-IP rate limiter."""

    def __init__(self, *, requests: int = 100, window: int = 60):
        if not isinstance(requests, int) or requests <= 0:
            raise ValueError("requests must be a positive integer")
        if not isinstance(window, int) or window <= 0:
            raise ValueError("window must be a positive integer (seconds)")
        self.requests = requests
        self.window = window


class RouteRateLimitMiddleware:
    """Declarative Rust sharded per-route/method/key rate limiter."""

    def __init__(self, *, rules):
        compiled = []
        for rule in rules:
            if isinstance(rule, dict):
                method = rule.get("method")
                prefix = str(rule.get("prefix", "/"))
                key = str(rule.get("key", "ip"))
                requests = int(rule["requests"])
                window = int(rule.get("window", 60))
                detail = str(rule.get("detail", "Too Many Requests"))
            else:
                method, prefix, key, requests, window, detail = rule
            if requests <= 0 or window <= 0:
                raise ValueError("requests and window must be positive integers")
            compiled.append((method.upper() if method else None, prefix, key, requests, window, detail))
        self.rules = compiled


class PathGuardMiddleware:
    """Declarative Rust edge path traversal and blocked-prefix guard."""

    def __init__(self, *, block_traversal: bool = True, blocked_prefixes=()):
        self.block_traversal = bool(block_traversal)
        self.blocked_prefixes = [str(p) for p in blocked_prefixes]


class HeaderRulesMiddleware:
    """Declarative Rust edge response header injector by path prefix and status range."""

    def __init__(self, *, rules):
        compiled = []
        for rule in rules:
            if isinstance(rule, dict):
                prefix = str(rule.get("prefix", "/"))
                status_min = int(rule.get("status_min", 200))
                status_max = int(rule.get("status_max", 299))
                headers = [(str(k), str(v)) for k, v in dict(rule.get("headers", {})).items()]
            else:
                prefix, status_min, status_max, hdrs = rule
                headers = [(str(k), str(v)) for k, v in (hdrs.items() if isinstance(hdrs, dict) else hdrs)]
            compiled.append((prefix, status_min, status_max, headers))
        self.rules = compiled


class NativeAuthMiddleware:
    """Declarative off-GIL Rust HS256 JWT or API key authentication gate."""

    def __init__(self, *, rules):
        compiled = []
        for rule in rules:
            prefix = str(rule.get("prefix", "/"))
            exclude = [str(p) for p in rule.get("exclude", ())]
            kind = str(rule.get("kind", "jwt_hs256"))
            if kind == "jwt_hs256":
                secret = rule["secret"]
                secrets = [secret.encode("utf-8") if isinstance(secret, str) else bytes(secret)]
            else:
                raw_keys = rule.get("keys") or ([rule["key"]] if "key" in rule else [])
                secrets = [k.encode("utf-8") if isinstance(k, str) else bytes(k) for k in raw_keys]
            header = str(rule.get("header", "authorization" if kind == "jwt_hs256" else "x-api-key"))
            bearer = bool(rule.get("bearer", kind == "jwt_hs256"))
            cookie = str(rule["cookie"]) if rule.get("cookie") else None
            required = bool(rule.get("required", True))
            compiled.append((prefix, exclude, kind, secrets, header, bearer, cookie, required))
        self.rules = compiled


class ResponseCacheMiddleware:
    """Declarative byte-bounded Rust TTL response cache with Tokio singleflight."""

    def __init__(self, *, rules, max_entries: int = 1024, max_bytes: int = 8 * 1024 * 1024):
        compiled = []
        for rule in rules:
            if isinstance(rule, dict):
                prefix = str(rule.get("prefix", "/"))
                ttl_ms = int(rule.get("ttl_ms", int(float(rule.get("ttl", 5.0)) * 1000)))
                vary = [str(h) for h in rule.get("vary", ())]
                allow_auth = bool(rule.get("allow_auth", False))
            else:
                prefix, ttl_ms, vary, allow_auth = rule
            compiled.append((prefix, int(ttl_ms), list(vary), bool(allow_auth)))
        self.rules = compiled
        self.max_entries = max(16, int(max_entries))
        self.max_bytes = max(64 * 1024, int(max_bytes))


class HTTPSRedirectMiddleware:
    """Redirect plain HTTP requests to HTTPS with 307 Temporary Redirect."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] in ("http", "websocket") and scope.get("scheme", "http") in ("http", "ws"):
            scheme = "https" if scope["type"] == "http" else "wss"
            host = ""
            for name, value in scope.get("headers", ()):
                if name.lower() == b"host":
                    host = value.decode("latin-1")
                    break
            path = scope.get("path", "/")
            qs = scope.get("query_string", b"").decode("latin-1")
            location = f"{scheme}://{host}{path}" + (f"?{qs}" if qs else "")
            if scope["type"] == "http":
                await send({
                    "type": "http.response.start",
                    "status": 307,
                    "headers": [(b"location", location.encode("latin-1")), (b"content-length", b"0")],
                })
                await send({"type": "http.response.body", "body": b""})
                return
        await self.app(scope, receive, send)


class SessionMiddleware:
    """Signed cookie session middleware using pure-Rust HMAC-SHA256 (zero `itsdangerous`)."""

    def __init__(self, app, secret_key: str | bytes, *, session_cookie: str = "session",
                 max_age: int | None = 14 * 24 * 3600, same_site: str = "lax",
                 https_only: bool = False, path: str = "/", domain: str | None = None):
        self.app = app
        self.secret = secret_key.encode("utf-8") if isinstance(secret_key, str) else bytes(secret_key)
        self.session_cookie = session_cookie
        self.max_age = max_age
        self.same_site = same_site
        self.https_only = https_only
        self.path = path
        self.domain = domain

    def _sign(self, payload: bytes) -> str:
        from .. import _native
        sign_fn = getattr(_native, "sign_session_cookie", None)
        if sign_fn is not None:
            return sign_fn(payload, self.secret)
        import base64, hashlib, hmac, time
        enc = base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")
        body = f"{enc}.{int(time.time())}"
        sig = hmac.new(self.secret, body.encode("ascii"), hashlib.sha256).digest()
        sig_b64 = base64.urlsafe_b64encode(sig).rstrip(b"=").decode("ascii")
        return f"{body}.{sig_b64}"

    def _verify(self, token: str) -> bytes | None:
        from .. import _native
        verify_fn = getattr(_native, "verify_session_cookie", None)
        if verify_fn is not None:
            return verify_fn(token, self.secret, self.max_age)
        import base64, hashlib, hmac, time
        if token.count(".") < 2:
            return None
        body, sig_b64 = token.rsplit(".", 1)
        payload_b64, ts_str = body.rsplit(".", 1)
        expected = hmac.new(self.secret, body.encode("ascii"), hashlib.sha256).digest()
        pad = "=" * (-len(sig_b64) % 4)
        try:
            provided = base64.urlsafe_b64decode(sig_b64 + pad)
        except Exception:
            return None
        if not hmac.compare_digest(expected, provided):
            return None
        if self.max_age is not None:
            try:
                if int(time.time()) - int(ts_str) > self.max_age:
                    return None
            except ValueError:
                return None
        ppad = "=" * (-len(payload_b64) % 4)
        try:
            return base64.urlsafe_b64decode(payload_b64 + ppad)
        except Exception:
            return None

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        from .. import _native
        from ..native import _encode_json_bytes
        json_loads = getattr(_native, "json_loads", None)
        if json_loads is None:
            import json
            json_loads = json.loads

        initial: dict = {}
        cookie_token = None
        for name, value in scope.get("headers", ()):
            if name.lower() == b"cookie":
                for part in value.decode("latin-1").split(";"):
                    if "=" in part:
                        ck, cv = part.split("=", 1)
                        if ck.strip() == self.session_cookie:
                            cookie_token = cv.strip()
        if cookie_token:
            raw = self._verify(cookie_token)
            if raw is not None:
                try:
                    loaded = json_loads(raw)
                    if isinstance(loaded, dict):
                        initial = loaded
                except Exception:
                    initial = {}

        session = dict(initial)
        scope["session"] = session
        had_cookie = cookie_token is not None

        async def send_wrapper(message):
            if message["type"] == "http.response.start":
                if session != initial or (not session and had_cookie):
                    headers = list(message.get("headers", ()))
                    if session:
                        signed = self._sign(_encode_json_bytes(session))
                        parts = [f"{self.session_cookie}={signed}", f"Path={self.path}", "HttpOnly"]
                        if self.max_age is not None:
                            parts.append(f"Max-Age={self.max_age}")
                        if self.same_site:
                            parts.append(f"SameSite={self.same_site}")
                        if self.https_only:
                            parts.append("Secure")
                        if self.domain:
                            parts.append(f"Domain={self.domain}")
                        headers.append((b"set-cookie", "; ".join(parts).encode("latin-1")))
                    else:
                        parts = [f"{self.session_cookie}=", f"Path={self.path}", "Max-Age=0", "HttpOnly"]
                        headers.append((b"set-cookie", "; ".join(parts).encode("latin-1")))
                    message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_wrapper)


class TrustedHostMiddleware:
    """Validate incoming HTTP Host headers against allowed host patterns."""

    def __init__(self, app, allowed_hosts=("*",)):
        self.app = app
        self.allowed_hosts = tuple(h.lower() for h in allowed_hosts)
        self.allow_any = "*" in self.allowed_hosts

    def _matches(self, host: str) -> bool:
        if self.allow_any:
            return True
        clean = host.split(":", 1)[0].strip().lower()
        for pattern in self.allowed_hosts:
            if pattern.startswith("*."):
                suffix = pattern[1:]
                if clean.endswith(suffix) and len(clean) > len(suffix):
                    return True
            elif clean == pattern:
                return True
        return False

    async def __call__(self, scope, receive, send):
        if scope["type"] in ("http", "websocket") and not self.allow_any:
            host = ""
            for name, value in scope.get("headers", ()):
                if name.lower() == b"host":
                    host = value.decode("latin-1")
                    break
            if not host or not self._matches(host):
                if scope["type"] == "websocket":
                    await send({"type": "websocket.close", "code": 1008})
                else:
                    body = b"Invalid host header"
                    await send({
                        "type": "http.response.start",
                        "status": 400,
                        "headers": [(b"content-type", b"text/plain; charset=utf-8"),
                                    (b"content-length", str(len(body)).encode())],
                    })
                    await send({"type": "http.response.body", "body": body})
                return
        await self.app(scope, receive, send)


class BaseHTTPMiddleware:
    """Class-based equivalent of an HTTP middleware decorator."""

    def __init__(self, app, dispatch=None):
        self.app = app
        if dispatch is not None:
            self.dispatch = dispatch

    async def dispatch(self, request, call_next):
        return await call_next(request)


@dataclass(slots=True)
class _Reply:
    status_code: int
    media_type: str | None
    body: bytes
    headers: dict
    stream: object = None
    file: tuple | None = None


class _Stream:
    def __init__(self, wake):
        self.queue = asyncio.Queue(8)
        self.wake = wake
        self.done = False

    def try_send(self, chunk):
        if self.done:
            return -1
        try:
            self.queue.put_nowait(chunk)
            return 1
        except asyncio.QueueFull:
            return 0

    async def send_async(self, chunk):
        if self.done:
            return False
        await self.queue.put(chunk)
        return True

    def close(self):
        self.done = True
        if self.queue.empty():
            self.queue.put_nowait(None)

    async def __aiter__(self):
        try:
            while not (self.done and self.queue.empty()):
                chunk = await self.queue.get()
                if chunk is None:
                    return
                yield chunk
        finally:
            self.wake()


class _Capture:
    def __init__(self, job):
        self.job = job
        self.result = asyncio.get_running_loop().create_future()

    def finished(self, task):
        if not self.result.done():
            self.result.set_result(None)

    def __getattr__(self, name):
        if name in ("respond_asgi", "stream_asgi"):
            raise AttributeError(name)
        return getattr(self.job, name)

    def respond(self, status, media, body, headers=None):
        if not self.result.done():
            self.result.set_result(_Reply(status, media, body, dict(headers or ())))

    def respond_json(self, status, body, headers=None):
        self.respond(status, "application/json", body, headers)

    def respond_py_json(self, status, value, default=None, headers=None):
        from ..native import _RUST_JSON_DUMPS, _encode_json_bytes
        body = _RUST_JSON_DUMPS(value, default) if _RUST_JSON_DUMPS is not None else _encode_json_bytes(value)
        self.respond(status, "application/json", body, headers)

    def stream(self, status, media, headers, wake):
        stream = _Stream(wake)
        self.result.set_result(_Reply(status, media, b"", dict(headers or ()), stream=stream))
        return stream

    def send_file(self, path, status, media, filename, disposition, headers):
        self.result.set_result(_Reply(status, media, b"", dict(headers), file=(path, filename, disposition)))


async def _capture(handler, job, limit, active, tasks):
    capture = _Capture(job)
    task = asyncio.create_task(handler(capture, limit, active))
    tasks.append(task)
    task.add_done_callback(capture.finished)
    reply = await capture.result
    if reply is None:
        task.result()
        raise RuntimeError("Handler finished without a response")
    if reply.stream is None and reply.file is None:
        await task
    elif task.done():
        task.result()
    return reply


async def _cancel(tasks):
    pending = []
    for task in tasks:
        if not task.done():
            task.cancel()
            pending.append(task)
        elif not task.cancelled():
            task.exception()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


async def _render(reply, job, active):
    from ..native import FileResponse, RedirectResponse, Response, StreamingResponse, _write_stream
    if isinstance(reply, _Reply):
        headers = list(reply.headers.items())
        if reply.file is not None:
            path, filename, disposition = reply.file
            job.send_file(path, reply.status_code, reply.media_type, filename, disposition, headers)
        elif reply.stream is not None:
            await _write_stream(job, StreamingResponse(reply.stream, reply.status_code, media_type=reply.media_type),
                                headers, active)
        else:
            job.respond(reply.status_code, reply.media_type, reply.body, headers)
    elif isinstance(reply, StreamingResponse):
        await _write_stream(job, reply, None, active)
    elif isinstance(reply, (FileResponse, RedirectResponse, Response)):
        headers = list((reply.headers or {}).items())
        if isinstance(reply, FileResponse):
            job.send_file(reply.path, reply.status_code, reply.media_type, reply.filename,
                          reply.content_disposition_type, headers)
        else:
            body = getattr(reply, "content", b"") or b""
            job.respond(reply.status_code or 200, getattr(reply, "media_type", "text/plain; charset=utf-8"),
                        body.encode() if isinstance(body, str) else body, headers)
    else:
        raise TypeError("Middleware must return a response")


def wrap_dispatch(handler, dispatch, handle_error):
    from ..native import Request

    async def run(job, limit, active):
        method, path, query = job.metadata()
        request = Request(method, path, query, job.path_params(), job)
        tasks = []

        async def call_next(_request):
            if tasks:
                raise RuntimeError("call_next can only be called once")
            return await _capture(handler, job, limit, active, tasks)

        try:
            await _render(await dispatch(request, call_next), job, active)
        except Exception as error:
            await handle_error(job, limit, active, error)
        finally:
            await _cancel(tasks)
    return run


def wrap_asgi(handler, factory, options, maximum, form_route, handle_error):
    from .. import _native
    from .._inprocess import LocalJob
    from .._mount import asgi_handler

    class InputJob(LocalJob):
        def __init__(self, job, scope, input_job):
            super().__init__(job, scope)
            self.input_job = input_job

        def headers(self):
            return self.input_job.headers()

        def body(self):
            return self.input_job.body()

        def metadata(self):
            return self.input_job.metadata()

        def parameter_values(self, source, name):
            return (self.native if source == "form" else self.input_job).parameter_values(source, name)

        def parameter_scalar(self, source, name):
            get_scalar = getattr(self.input_job, "parameter_scalar", None)
            if get_scalar is not None:
                return get_scalar(source, name)
            values = self.input_job.parameter_values(source, name)
            return values[-1] if values else None

        def bind_scalar_arguments(self, plan):
            return self.input_job.bind_scalar_arguments(plan)

    async def inner(scope, receive, send):
        job, limit, active = scope["extensions"]["hutao.native"]
        method, path, _ = job.metadata()
        body = bytearray()
        if not form_route:
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return
                body.extend(message.get("body", b""))
                if len(body) > maximum:
                    await send({"type": "http.response.start", "status": 413, "headers": []})
                    await send({"type": "http.response.body", "body": b""})
                    return
                if not message.get("more_body"):
                    break
        raw = _native.local_request(scope.get("method", method), path, scope["query_string"].decode("ascii"),
                                    scope["headers"], list(job.path_params().items()), bytes(body))
        job = InputJob(job, scope, raw)
        tasks = []
        try:
            reply = await _capture(handler, job, limit, active, tasks)
            if reply.file is not None:
                from .._inprocess import _byte_headers
                path, filename, disposition = reply.file
                status, headers, stream = await asyncio.to_thread(
                    _native.local_file, raw, path, reply.status_code, reply.media_type, filename,
                    disposition, list(reply.headers.items()))
                await send({"type": "http.response.start", "status": status, "headers": _byte_headers(headers)})
                while (chunk := await asyncio.to_thread(stream.next)) is not None:
                    await send({"type": "http.response.body", "body": chunk, "more_body": True})
                await send({"type": "http.response.body", "body": b""})
                return
            headers = [(key.lower().encode("ascii"), value.encode("latin-1")) for key, value in reply.headers.items()]
            if reply.media_type and not any(name == b"content-type" for name, _ in headers):
                headers.append((b"content-type", reply.media_type.encode("latin-1")))
            await send({"type": "http.response.start", "status": reply.status_code, "headers": headers})
            if reply.stream is not None:
                async for chunk in reply.stream:
                    await send({"type": "http.response.body", "body": chunk, "more_body": True})
            await send({"type": "http.response.body", "body": reply.body})
        finally:
            await _cancel(tasks)

    mounted = asgi_handler(factory(inner, **options), "", False, expose_native=True)

    async def run(job, limit, active):
        try:
            await mounted(job, limit, active)
        except Exception as error:
            await handle_error(job, limit, active, error)
    return run
