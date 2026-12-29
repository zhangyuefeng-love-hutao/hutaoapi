"""HutaoAPI application container, APIRouter, server listener, and runner entrypoint."""

import asyncio
import inspect
import os
import re
import signal
import socket
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from functools import partial, partialmethod
from types import SimpleNamespace
from weakref import WeakKeyDictionary

from . import _native
from ._di import (
    Depends,
    _BOOL,
    _dependency_plan,
    _flatten,
    _prepare_handler,
    _security_requirements,
    _type_adapter,
)
from ._execution import _Execution, _SyncRunner, _Transports, _run_sync
from ._request import Request
from ._responses import (
    FileResponse,
    HTTPException,
    RedirectResponse,
    Response,
    StreamingResponse,
    _Document,
    _JSON_ENCODE,
    _json_response,
)
from ._routing import (
    APIRoute,
    APIWebSocketRoute,
    Mount,
    _AffixedJob,
    _METHODS,
    _PARAMETER,
    _STATIC_SEGMENT,
    _check_prefix,
    _default_error,
    _install_direct_workers,
    _parse_affixed_segment,
    _send_result,
    _wrap_handler,
)

__all__ = ["APIRouter", "HutaoAPI", "run"]

_INFER_RESPONSE_MODEL = object()


class HutaoAPI:
    """Register Python handlers and serve them over HTTP with Rust."""

    def __init__(
        self, *, title="HutaoAPI", version="0.1.0", description="",
        openapi_url="/openapi.json", docs_url="/docs", redoc_url=None,
        summary=None, terms_of_service=None, contact=None, license_info=None,
        openapi_tags=None, servers=None, root_path="", default_response_class=None,
        responses=None, debug=False, redirect_slashes=True, docs_language="zh-CN",
        max_body_bytes: int = 1024 * 1024, sync_concurrency: int | None = None,
        io_workers: int | str | None = None, max_in_flight: int | None = None,
        max_upload_bytes: int = 64 * 1024 * 1024,
        max_request_bytes_in_flight: int | None = None, cancel_on_disconnect: bool = False,
        spool_threshold: int = 1024 * 1024, max_upload_buffer_bytes_in_flight: int | None = 2 << 20,
        access_log: bool | None = None, log_format: str = "text",
        request_timeout: float | None = None, request_id: bool = False,
        metrics_url: str | None = None, graceful_timeout: float = 10.0,
        rate_limit: tuple[int, int] | None = None, proxy_headers: bool = False,
        forwarded_allow_ips: str = "127.0.0.1,::1", dependencies=None, lifespan=None,
        adaptive_scheduling: bool = True, adaptive_batch: bool = True, **_extra,
    ):
        if type(max_body_bytes) is not int or max_body_bytes < 1:
            raise ValueError("max_body_bytes must be a positive integer")
        if sync_concurrency is not None and (type(sync_concurrency) is not int or sync_concurrency < 1):
            raise ValueError("sync_concurrency must be a positive integer")
        if io_workers is None:
            io_workers = 2 if sys.platform == "win32" else 1
        elif io_workers == "auto":
            io_workers = min(2, max(1, os.cpu_count() or 1))
        if type(io_workers) is not int or io_workers < 1:
            raise ValueError("io_workers must be a positive integer")
        if max_in_flight is not None and (type(max_in_flight) is not int or max_in_flight < 1):
            raise ValueError("max_in_flight must be a positive integer")
        if max_request_bytes_in_flight is not None and (
            type(max_request_bytes_in_flight) is not int or not 1 <= max_request_bytes_in_flight <= (1 << 32) - 1
        ):
            raise ValueError("max_request_bytes_in_flight must be between 1 and 4294967295")
        if (
            type(max_upload_bytes) is not int or type(spool_threshold) is not int
            or max_upload_bytes < 1 or spool_threshold < 0
        ):
            raise ValueError("Invalid upload size or spool threshold")
        if log_format not in ("text", "json"):
            raise ValueError("log_format must be 'text' or 'json'")
        if request_timeout is not None and request_timeout <= 0:
            raise ValueError("request_timeout must be positive")
        self._max_upload_bytes = max_upload_bytes
        self._spool_threshold = spool_threshold
        if max_upload_buffer_bytes_in_flight is not None and (
            type(max_upload_buffer_bytes_in_flight) is not int or not 0 <= max_upload_buffer_bytes_in_flight < 1 << 32
        ):
            raise ValueError("max_upload_buffer_bytes_in_flight must be between 0 and 4294967295")
        self._max_upload_buffer_bytes_in_flight = max_upload_buffer_bytes_in_flight
        self._max_body_bytes = max_body_bytes
        self._sync_concurrency = sync_concurrency
        self._io_workers = io_workers
        self._max_in_flight = max_in_flight
        self._max_request_bytes_in_flight = max_request_bytes_in_flight
        self._cancel_on_disconnect = bool(cancel_on_disconnect)
        self._access_log = access_log
        self._log_format = log_format
        self._request_timeout = request_timeout
        self._request_id = bool(request_id)
        self._metrics_url = metrics_url
        self._graceful_timeout = float(graceful_timeout)
        self._gzip_options = None
        self._rate_limit = rate_limit
        self._proxy_headers = bool(proxy_headers)
        self._forwarded_allow_ips = str(forwarded_allow_ips)
        self._adaptive_scheduling = bool(adaptive_scheduling)
        self._adaptive_batch = bool(adaptive_batch)
        self._route_rate_limits = []
        self._path_guard = None
        self._header_rules = []
        self._native_auth = []
        self._response_cache = None
        self._active_server = None
        self._active_runner = None
        self._api_info = {"title": title, "version": version, "description": description}
        if summary:
            self._api_info["summary"] = summary
        self.title = title
        self.version = version
        self.description = description
        self.state = SimpleNamespace()
        self.openapi_url = openapi_url
        if docs_language not in ("zh-CN", "en"):
            raise ValueError("docs_language must be 'zh-CN' or 'en'")
        self._docs_language = docs_language
        self.docs_url = docs_url
        self.redoc_url = redoc_url
        self.root_path = root_path
        self.debug = debug
        self._default_response_class = default_response_class
        self._default_responses = dict(responses or {})
        self._routes = {}
        self._affixed_routes = {}
        self._operations = {}
        self._path_shapes = {}
        self._static_json = {}
        self._definitions = {}
        self._mounts = {}
        self._form_routes = set()
        self._schema_revision = 0
        self._schema_cache = (-1, None)
        self._routes_cache = (-1, None)
        self._middleware = []
        self._cors_options = None
        self._application_dependencies = tuple(dependencies or ())
        self._lifespan_handler = lifespan
        self._gateways = WeakKeyDictionary()
        self._transport_revision = 0
        self.dependency_overrides = {}
        self._exception_handlers = _native.ExceptionHandlers()
        self._exception_callbacks = []
        self._startup_hooks = []
        self._shutdown_hooks = []

    @property
    def router(self):
        """FastAPI/Starlette compatibility alias returning self (exposes `.routes`)."""
        return self

    @property
    def router(self):
        """Starlette/FastAPI compatibility alias returning the application router interface."""
        return self

    def cached(self, *, ttl: float = 60.0, tags: list[str] | tuple[str, ...] | None = None, cache=None):
        """Decorator caching route JSON responses in a bounded Rust `NativeCache` with tag invalidation."""
        from ..resilience import NativeCache, cached_route
        target_cache = cache if cache is not None else getattr(self, "_native_route_cache", None)
        if target_cache is None:
            target_cache = NativeCache()
            self._native_route_cache = target_cache
        return cached_route(target_cache, ttl=ttl, tags=tags)

    def enable_studio(self, *, path: str = "/_studio", scheduler=None, task_queue=None, cache=None):
        """Mount the offline bilingual Hutao Studio developer & observability console."""
        from ..studio import mount_studio
        return mount_studio(
            self,
            path=path,
            scheduler=scheduler,
            task_queue=task_queue,
            cache=cache or getattr(self, "_native_route_cache", None),
        )

    @property
    def routes(self) -> list:
        """Starlette/FastAPI-compatible list of registered `APIRoute`, `APIWebSocketRoute`, and `Mount` objects."""
        rev = (self._schema_revision, self._transport_revision)
        if self._routes_cache[0] == rev and self._routes_cache[1] is not None:
            return list(self._routes_cache[1])
        items = []
        grouped: dict[tuple[str, object], list[tuple[str, dict]]] = {}
        for (method, path, websocket), (handler, options) in self._definitions.items():
            route_name = options.get("name") or getattr(handler, "__name__", type(handler).__name__)
            if websocket:
                items.append(APIWebSocketRoute(
                    path=path, endpoint=handler, name=route_name,
                    dependencies=tuple(options.get("dependencies") or ()),
                ))
            else:
                grouped.setdefault((path, handler), []).append((method, options))
        for (path, handler), entries in grouped.items():
            methods = frozenset(m for m, _ in entries)
            _, opts = entries[0]
            route_name = opts.get("name") or getattr(handler, "__name__", type(handler).__name__)
            rm = opts.get("response_model")
            items.append(APIRoute(
                path=path, endpoint=handler, methods=methods, name=route_name,
                status_code=opts.get("status_code", 200),
                response_model=None if rm is _INFER_RESPONSE_MODEL else rm,
                tags=tuple(opts.get("tags") or ()),
                summary=opts.get("summary"),
                description=opts.get("description"),
                include_in_schema=bool(opts.get("include_in_schema", True)),
                operation_id=opts.get("operation_id"),
                dependencies=tuple(opts.get("dependencies") or ()),
            ))
        for path, (child, name) in self._mounts.items():
            items.append(Mount(path=path, app=child, name=name))
        self._routes_cache = (rev, tuple(items))
        return items

    def url_path_for(self, name: str, **path_params) -> str:
        """Resolve a named route's URL path (Starlette/FastAPI compatibility)."""
        for route in self.routes:
            if isinstance(route, APIRoute) and route.name == name:
                return route.url_path_for(name, **path_params)
        raise LookupError(f"No route exists for name {name!r}")

    def add_exception_handler(self, key, handler):
        if not callable(handler):
            raise TypeError("An exception handler must be callable")
        next_slot = len(self._exception_callbacks)
        if isinstance(key, int) and 400 <= key <= 599:
            slot = self._exception_handlers.register_status(key, next_slot)
        elif isinstance(key, type) and issubclass(key, Exception):
            slot = self._exception_handlers.register_class(key, next_slot)
        else:
            raise TypeError("Use an Exception class or an HTTP error status")
        if not self._exception_callbacks:
            self._transport_revision += 1
        if slot == next_slot:
            self._exception_callbacks.append((key, handler))
        else:
            self._exception_callbacks[slot] = key, handler

    def exception_handler(self, key):
        def register(handler):
            self.add_exception_handler(key, handler)
            return handler
        return register

    async def _handle_http_error(self, job, limit, active, error):
        if self._exception_callbacks:
            status = error.status_code if isinstance(error, HTTPException) else None
            slot = self._exception_handlers.resolve(error, status)
            if slot is not None:
                _, handler = self._exception_callbacks[slot]
                method, path, query = job.metadata()
                request = Request(method, path, query, job.path_params(), job, None, self)
                try:
                    if inspect.iscoroutinefunction(handler) or inspect.iscoroutinefunction(getattr(handler, "__call__", None)):
                        result = await handler(request, error)
                    else:
                        result = await _run_sync(limit, handler, request, error)
                    headers = list((error.headers or {}).items()) if status is not None else None
                    await _send_result(job, result, status or 500, headers, active)
                    return
                except Exception as handler_error:
                    error = handler_error
        _default_error(job, error)

    def _routing_error(self, status, allowed=None):
        async def handle(job, limit, active):
            detail = "Not Found" if status == 404 else "Method Not Allowed"
            headers = {"Allow": ", ".join(allowed)} if allowed else None
            await self._handle_http_error(job, limit, active, HTTPException(status, detail, headers))
        return self._wrap_middleware(handle, False) if self._middleware else handle

    def on_event(self, event_type: str):
        """Register a startup or shutdown hook (FastAPI compatibility)."""
        if event_type not in ("startup", "shutdown"):
            raise ValueError("event_type must be 'startup' or 'shutdown'")
        hooks = self._startup_hooks if event_type == "startup" else self._shutdown_hooks

        def register(func):
            if not callable(func):
                raise TypeError("Lifecycle event handler must be callable")
            hooks.append(func)
            return func

        return register

    @asynccontextmanager
    async def _lifespan_context(self):
        async with AsyncExitStack() as stack:
            state = await stack.enter_async_context(self._lifespan_handler(self)) if self._lifespan_handler else None
            for hook in self._startup_hooks:
                if inspect.iscoroutinefunction(hook) or inspect.iscoroutinefunction(getattr(hook, "__call__", None)):
                    await hook()
                else:
                    await asyncio.to_thread(hook)
            try:
                yield dict(state or {})
            finally:
                for hook in reversed(self._shutdown_hooks):
                    if inspect.iscoroutinefunction(hook) or inspect.iscoroutinefunction(getattr(hook, "__call__", None)):
                        await hook()
                    else:
                        await asyncio.to_thread(hook)

    def _gateway_revision(self):
        return (
            self._schema_revision, self._transport_revision,
            tuple(
                child._gateway_revision() for child, _ in self._mounts.values()
                if isinstance(child, HutaoAPI)
            ),
        )

    async def __call__(self, scope, receive, send):
        protocol = scope["type"]
        if protocol == "lifespan":
            await self._asgi_lifespan(scope, receive, send)
            return
        if protocol not in ("http", "websocket"):
            raise ValueError(f"Unsupported ASGI scope: {protocol}")
        from ._inprocess import Gateway

        loop = asyncio.get_running_loop()
        revision = self._gateway_revision()
        cached = self._gateways.get(loop)
        if cached is None or cached[0] != revision:
            cached = revision, Gateway(self)
            self._gateways[loop] = cached
        await cached[1](scope, receive, send)

    async def _asgi_lifespan(self, scope, receive, send):
        if (await receive())["type"] != "lifespan.startup":
            raise RuntimeError("Expected lifespan.startup")
        phase = "startup"
        try:
            async with self._lifespan_context() as state:
                if state:
                    if "state" not in scope:
                        raise RuntimeError("The ASGI server does not support lifespan state")
                    scope["state"].update(state)
                await send({"type": "lifespan.startup.complete"})
                phase = "shutdown"
                if (await receive())["type"] != "lifespan.shutdown":
                    raise RuntimeError("Expected lifespan.shutdown")
        except Exception as error:
            await send({"type": f"lifespan.{phase}.failed", "message": str(error)})
            raise
        else:
            await send({"type": "lifespan.shutdown.complete"})
        finally:
            self._gateways.pop(asyncio.get_running_loop(), None)

    def add_middleware(self, middleware, **options):
        from .middleware import (
            BaseHTTPMiddleware,
            CORSMiddleware,
            GZipMiddleware,
            HTTPFilter,
            HeaderRulesMiddleware,
            NativeAuthMiddleware,
            PathGuardMiddleware,
            RateLimitMiddleware,
            ResponseCacheMiddleware,
            RouteRateLimitMiddleware,
        )

        if middleware is CORSMiddleware:
            self._cors_options = middleware(**options).options
        elif middleware is GZipMiddleware:
            cfg = middleware(**options)
            self._gzip_options = (cfg.minimum_size, cfg.compresslevel)
        elif middleware is RateLimitMiddleware:
            cfg = middleware(**options)
            self._rate_limit = (cfg.requests, cfg.window)
        elif middleware is RouteRateLimitMiddleware:
            cfg = middleware(**options)
            self._route_rate_limits.extend(cfg.rules)
        elif middleware is PathGuardMiddleware:
            cfg = middleware(**options)
            if self._path_guard is None:
                self._path_guard = (cfg.block_traversal, list(cfg.blocked_prefixes))
            else:
                prev_t, prev_p = self._path_guard
                self._path_guard = (prev_t or cfg.block_traversal, [*prev_p, *cfg.blocked_prefixes])
        elif middleware is HeaderRulesMiddleware:
            cfg = middleware(**options)
            self._header_rules.extend(cfg.rules)
        elif middleware is NativeAuthMiddleware:
            cfg = middleware(**options)
            self._native_auth.extend(cfg.rules)
        elif middleware is ResponseCacheMiddleware:
            cfg = middleware(**options)
            if self._response_cache is None:
                self._response_cache = (list(cfg.rules), cfg.max_entries, cfg.max_bytes)
            else:
                prev_r, prev_e, prev_b = self._response_cache
                self._response_cache = (
                    [*prev_r, *cfg.rules],
                    max(prev_e, cfg.max_entries),
                    max(prev_b, cfg.max_bytes),
                )
        elif middleware is HTTPFilter:
            self._middleware.append(("filter", middleware(**options), {}))
        elif isinstance(middleware, type) and issubclass(middleware, BaseHTTPMiddleware):
            self._middleware.append(("dispatch", middleware(self, **options).dispatch, {}))
        else:
            self._middleware.append(("asgi", middleware, options))
        self._transport_revision += 1

    def invalidate_cache(self, prefix: str | None = None):
        """Invalidate entries in the native Rust ResponseCacheMiddleware."""
        server = self._active_server
        if server is not None and hasattr(server, "invalidate_cache"):
            server.invalidate_cache(prefix)

    def scheduler_stats(self) -> dict:
        """Return live telemetry from the adaptive thread scheduler (if active)."""
        runner = self._active_runner
        if runner is not None and hasattr(runner, "snapshot"):
            return runner.snapshot()
        return {"enabled": False, "max_limit": self._sync_concurrency}

    def middleware(self, protocol):
        if protocol != "http":
            raise ValueError("Only HTTP decorator middleware is supported")

        def register(dispatch):
            self._middleware.append(("dispatch", dispatch, {}))
            self._transport_revision += 1
            return dispatch
        return register

    def _middleware_plan_for(self, method: str, path: str):
        if not self._middleware:
            return "skip", (), ()
        if not all(kind == "filter" for kind, _, _ in self._middleware):
            return "always", tuple(self._middleware), ()
        active = []
        conditional_headers = []
        always_needed = False
        for entry in self._middleware:
            filt = entry[1]
            policy = filt.route_policy(method, path) if hasattr(filt, "route_policy") else "always"
            if policy == "skip":
                continue
            active.append(entry)
            if policy == "always":
                always_needed = True
            else:
                conditional_headers.extend(policy[1])
        if not active:
            return "skip", (), ()
        if not always_needed and conditional_headers:
            return "conditional", tuple(active), tuple(dict.fromkeys(conditional_headers))
        return "always", tuple(active), ()

    def _wrap_middleware(self, handler, form_route, layers=None):
        from ._inprocess import LocalJob
        from .middleware import wrap_asgi, wrap_dispatch, wrap_filter

        chain = self._middleware if layers is None else layers
        for kind, layer, options in chain:
            prepare_fn = layer.prepare if kind == "filter" and hasattr(layer, "prepare") else layer
            handler = (
                wrap_dispatch(handler, layer, self._handle_http_error) if kind == "dispatch"
                else wrap_filter(handler, prepare_fn, self._handle_http_error) if kind == "filter"
                else wrap_asgi(handler, layer, options, self._max_body_bytes, form_route, self._handle_http_error)
            )

        async def with_scope(job, limit, active):
            if not hasattr(job, "scope"):
                job = LocalJob(job, {})
            await handler(job, limit, active)
        return with_scope

    def route(
        self, method: str, path: str, *, status_code: int = 200, response_model=_INFER_RESPONSE_MODEL,
        response_class=None, summary=None, description=None, tags=None, name=None, operation_id=None,
        include_in_schema=True, dependencies=None, responses=None, _websocket=False,
        _allow_empty_path=False,
    ):
        method = method.upper()
        if method not in _METHODS:
            raise ValueError(f"Unsupported method {method!r}")
        if type(status_code) is not int or not 200 <= status_code <= 599:
            raise ValueError("status_code must be between 200 and 599")
        if path == "" and _allow_empty_path:
            segments = []
        elif not path.startswith("/") or "//" in path:
            raise ValueError("A route must start with '/' and use nonempty path segments")
        else:
            segments = path.split("/")[1:]

        path_names = set()
        shape = []
        affixed_segments = []
        for index, segment in enumerate(segments):
            parameter = _PARAMETER.fullmatch(segment)
            if parameter:
                parameter_name = parameter.group(1)
                if parameter_name in path_names:
                    raise ValueError(f"Duplicate path parameter {parameter_name!r}")
                path_names.add(parameter_name)
                if parameter[2] and index != len(segments) - 1:
                    raise ValueError("A greedy path parameter must be the last segment")
                shape.append("{*}" if parameter[2] else "{}")
            elif not segment or _STATIC_SEGMENT.fullmatch(segment):
                shape.append(segment)
            else:
                affixed = _parse_affixed_segment(segment)
                if affixed is None:
                    raise ValueError(f"Invalid path segment {segment!r}")
                affix_names, affix_regex, affix_shape, affix_static_len = affixed
                for parameter_name in affix_names:
                    if parameter_name in path_names:
                        raise ValueError(f"Duplicate path parameter {parameter_name!r}")
                    path_names.add(parameter_name)
                affixed_segments.append((index, affix_regex, affix_static_len))
                shape.append(affix_shape)
        shape = tuple(shape)
        affixed_specs = tuple(affixed_segments)

        def register(handler):
            key = method, path, _websocket
            shape_key = _websocket, shape
            if key in self._routes or self._path_shapes.get(shape_key, path) != path:
                raise ValueError(f"Conflicting route {method} {path}")
            arguments = _prepare_handler(handler, path_names, _websocket)
            group = []
            for dependency in (*self._application_dependencies, *tuple(dependencies or ())):
                if not isinstance(dependency, Depends) or not callable(dependency.dependency):
                    raise TypeError("Route dependencies must be Depends(callable)")
                func = dependency.dependency
                group.append(_dependency_plan(dependency, func, _prepare_handler(func, path_names, _websocket)))
            flat = tuple(_flatten(arguments)) + tuple(field for item in group for field in _flatten(item.arguments))
            bodies = [field for field in flat if field[1] in ("body", "raw_body")]
            form_route = any(
                source == "marked" and binding.source in ("file", "form")
                for _, source, binding, _ in flat
            )
            if (_websocket and (bodies or form_route)) or (bodies and form_route):
                raise TypeError("Cannot mix JSON body with WebSocket or form/file routes")
            effective_response_class = response_class if response_class is not None else self._default_response_class
            effective_responses = {**self._default_responses, **(responses or {})}
            model = response_model
            if model is _INFER_RESPONSE_MODEL:
                try:
                    model = inspect.signature(handler, eval_str=True).return_annotation
                except NameError:
                    model = inspect.Parameter.empty
                if (
                    model is inspect.Parameter.empty or isinstance(model, type)
                    and issubclass(model, (Response, FileResponse, RedirectResponse, StreamingResponse))
                ):
                    model = None
            adapter = _type_adapter(model) if model is not None else None
            self._routes[key] = (
                _websocket,
                _wrap_handler(
                    handler, arguments, status_code, adapter, _websocket, group, form_route,
                    lambda: self.dependency_overrides, path_names, effective_response_class,
                    self._handle_http_error, self, affixed=bool(affixed_specs),
                ),
            )
            if affixed_specs:
                self._affixed_routes[key] = affixed_specs
            if include_in_schema and not _websocket:
                doc_path = _PARAMETER.sub(lambda match: "{" + match[1] + "}", path)
                route_name = name or getattr(handler, "__name__", type(handler).__name__)
                generated_id = re.sub(r"\W", "_", route_name + doc_path) + "_" + method.lower()
                route_description = description if description is not None else inspect.getdoc(handler)
                doc_summary = route_description.splitlines()[0].strip() if route_description else ""
                self._operations[method, doc_path] = (
                    flat, path_names, status_code, adapter,
                    getattr(effective_response_class, "_openapi_media_type", None),
                    summary or doc_summary or route_name.replace("_", " ").title(),
                    route_description,
                    tuple(tags or ()), effective_responses,
                    tuple(_security_requirements([
                        *group, *(value for _, source, value, _ in arguments if source == "dependency")
                    ])),
                    operation_id or generated_id,
                )
            if form_route:
                self._form_routes.add(key)
            self._path_shapes[shape_key] = path
            self._definitions[key] = (handler, {
                "status_code": status_code, "response_model": response_model,
                "response_class": response_class, "summary": summary, "description": description,
                "name": name, "operation_id": operation_id,
                "tags": tuple(tags or ()), "include_in_schema": include_in_schema,
                "dependencies": tuple(dependencies or ()), "responses": dict(responses or {}),
            })
            self._schema_revision += 1
            return handler

        return register

    get = partialmethod(route, "GET")
    post = partialmethod(route, "POST")
    put = partialmethod(route, "PUT")
    patch = partialmethod(route, "PATCH")
    delete = partialmethod(route, "DELETE")
    head = partialmethod(route, "HEAD")
    options = partialmethod(route, "OPTIONS")

    def add_api_route(self, path, endpoint, *, methods=None, **options):
        """Register a named callable as an HTTP endpoint for one or more methods."""
        if isinstance(methods, str):
            raise TypeError("methods must be an iterable of HTTP method names, not a string")
        methods = ("GET",) if methods is None else tuple(methods)
        if not methods:
            raise ValueError("An HTTP route needs at least one method")
        if len(methods) == 1:
            self.route(methods[0], path, **options)(endpoint)
            return
        with self._route_transaction():
            for method in methods:
                self.route(method, path, **options)(endpoint)

    def api_route(self, path, *, methods=None, **options):
        """Decorate a callable as an HTTP endpoint for one or more methods."""
        def register(endpoint):
            self.add_api_route(path, endpoint, methods=methods, **options)
            return endpoint

        return register

    def websocket(self, path: str, *, dependencies=None):
        return self.route("GET", path, include_in_schema=False, dependencies=dependencies, _websocket=True)

    def add_json_route(self, path: str, content, *, status_code=200, summary=None, include_in_schema=True):
        """Encode fixed public JSON once and serve it without calling Python per request."""
        if "{" in path:
            raise ValueError("A fixed JSON route requires a literal path")
        _, _, body = _json_response(status_code, content)

        async def fixed_json():
            return content

        self.get(
            path, status_code=status_code, summary=summary or "Fixed JSON",
            include_in_schema=include_in_schema,
        )(fixed_json)
        if not self._application_dependencies and not getattr(self, "dependencies", ()):
            self._static_json["GET", getattr(self, "prefix", "") + path, False] = (
                status_code, b"" if status_code in (204, 205, 304) else body,
            )

    @contextmanager
    def _route_transaction(self):
        registries = (
            "_routes", "_affixed_routes", "_operations", "_path_shapes",
            "_definitions", "_static_json", "_form_routes",
        )
        snapshots = {name: getattr(self, name).copy() for name in registries}
        revision = self._schema_revision
        try:
            yield
        except BaseException:
            for name, snapshot in snapshots.items():
                setattr(self, name, snapshot)
            self._schema_revision = revision
            raise

    def include_router(
        self, router, *, prefix="", tags=None, dependencies=None,
        responses=None, default_response_class=None, include_in_schema=True,
    ):
        _check_prefix(prefix, parameters=True)
        if not isinstance(router, APIRouter) or router is self:
            raise TypeError("include_router requires a different APIRouter")
        with self._route_transaction():
            for (method, path, websocket), (original, options) in router._definitions.items():
                settings = {
                    **options,
                    "tags": (*tuple(tags or ()), *options["tags"]),
                    "dependencies": (*tuple(dependencies or ()), *options["dependencies"]),
                    "responses": {**(responses or {}), **options["responses"]},
                    "response_class": options["response_class"] or default_response_class,
                    "include_in_schema": include_in_schema and options["include_in_schema"],
                }
                self.route(
                    method, prefix + path, _websocket=websocket,
                    _allow_empty_path=isinstance(self, APIRouter) and (prefix == "" and path == ""),
                    **settings,
                )(original)
                original_key = method, path, websocket
                if (
                    original_key in router._static_json and not settings["dependencies"]
                    and not getattr(self, "dependencies", ()) and not self._application_dependencies
                ):
                    new_key = method, getattr(self, "prefix", "") + prefix + path, websocket
                    self._static_json[new_key] = router._static_json[original_key]

    def include_module(self, *modules, **options):
        """Atomically register router exports from Python modules or import references."""
        routers = [
            item if isinstance(item, APIRouter) else _native.module_export(item, "router")
            for item in modules
        ]
        with self._route_transaction():
            for router in routers:
                self.include_router(router, **options)
            native, mounts = self._native_routes()
            _native.RouteSelector([route for route, _, _ in native], [path for path, _, _ in mounts])

    def mount_asgi(self, path, application, *, name=None):
        """Mount a standard ASGI callable or an explicit module[:app] reference."""
        self.mount(path, _native.module_export(application, "app"), name=name)

    def asgi(self, *middleware):
        """Compose application-wide ASGI factories in outermost-first order."""
        application = self
        for factory in reversed(middleware):
            application = _native.module_export(factory, "middleware")(application)
        return application

    def mount(self, path, app, name=None):
        from .staticfiles import StaticFiles

        normalized = path.rstrip("/")
        _check_prefix(normalized)
        if (
            not path.startswith("/") or normalized in self._mounts
            or not (callable(app) or isinstance(app, StaticFiles))
        ):
            raise ValueError("Invalid or duplicate application mount")
        if isinstance(app, HutaoAPI) and app._contains_mount(self):
            raise ValueError("Application mount cycle")
        self._mounts[normalized] = (app, name)
        self._transport_revision += 1

    def _contains_mount(self, target):
        return self is target or any(
            isinstance(app, HutaoAPI) and app._contains_mount(target)
            for app, _ in self._mounts.values()
        )

    def _native_routes(self, prefix="", *, native_static=False):
        from ._mount import child_handler, collect_mounts

        registrations = dict(self._routes)
        for path, handler in self._documentation_handlers(prefix):
            key = ("GET", path, False)
            if key in registrations:
                raise ValueError(f"Documentation route conflicts with GET {path}")
            registrations[key] = (False, _wrap_handler(handler, (), 200, None, False))
        native = []
        prefix_offset = len(prefix.split("/")[1:]) if prefix else 0
        # Identify wildcard skeletons that contain at least one affixed segment (e.g. `{token}.pcm`)
        # so sibling routes sharing the same dynamic segment position map to a single matchit route.
        affixed_skeletons = {}
        route_meta = []
        for (method, path, websocket), (_, handler) in registrations.items():
            key = method, path, websocket
            full_path = prefix + path
            affix_specs = self._affixed_routes.get(key)
            segs = full_path.split("/")[1:] if full_path.startswith("/") else []
            skel = []
            plain_names = {}
            affix_map = {idx + prefix_offset: (pat, slen) for idx, pat, slen in (affix_specs or ())}
            for i, seg in enumerate(segs):
                if i in affix_map:
                    skel.append("{}")
                else:
                    pm = _PARAMETER.fullmatch(seg)
                    if pm:
                        skel.append("{*}" if pm[2] else "{}")
                        if not pm[2]:
                            plain_names[i] = pm.group(1)
                    else:
                        skel.append(seg)
            skel_key = (websocket, tuple(skel))
            if affix_specs:
                affixed_skeletons.setdefault(skel_key, {})
            route_meta.append((key, method, path, full_path, websocket, handler, affix_map, plain_names, segs, skel_key))
        # Prefer any plain route's parameter name for shared dynamic slots in an affixed skeleton.
        for _, _, _, _, _, _, affix_map, plain_names, _, skel_key in route_meta:
            if skel_key in affixed_skeletons and not affix_map:
                slot_names = affixed_skeletons[skel_key]
                for idx, pname in plain_names.items():
                    slot_names.setdefault(idx, pname)

        affixed_groups = {}
        for key, method, path, full_path, websocket, handler, affix_map, plain_names, segs, skel_key in route_meta:
            if skel_key not in affixed_skeletons:
                mw_mode, mw_layers, mw_headers = (
                    ("skip", (), ()) if websocket else self._middleware_plan_for(method, full_path)
                )
                has_middleware = mw_mode != "skip"
                native_path = _PARAMETER.sub(lambda match: "{*" + match[1] + "}" if match[2] else match[0], full_path)
                route = method, native_path, websocket, None if has_middleware else self._static_json.get(key), key in self._form_routes
                unfiltered_handler = handler
                if has_middleware:
                    handler = self._wrap_middleware(handler, route[4], mw_layers)
                    if mw_mode == "conditional" and not prefix:
                        handler._conditional_bypass = (unfiltered_handler, mw_headers)
                if prefix and path == "/":
                    native.append(((method, prefix, websocket, route[3], route[4]), websocket, child_handler(handler, prefix)))
                native.append((route, websocket, child_handler(handler, prefix) if prefix else handler))
                continue
            slot_names = affixed_skeletons[skel_key]
            native_segs = []
            capture_specs = []
            plain_rename = []
            static_score = 0
            for i, seg in enumerate(segs):
                if i in affix_map:
                    cname = slot_names.setdefault(i, f"_hutao_seg_{i}")
                    native_segs.append("{" + cname + "}")
                    pat, slen = affix_map[i]
                    capture_specs.append((cname, pat))
                    static_score += slen
                else:
                    pm = _PARAMETER.fullmatch(seg)
                    if pm and pm[2]:
                        native_segs.append("{*" + pm.group(1) + "}")
                    elif pm:
                        cname = slot_names.setdefault(i, pm.group(1))
                        native_segs.append("{" + cname + "}")
                        if cname != pm.group(1):
                            plain_rename.append((cname, pm.group(1)))
                    else:
                        native_segs.append(seg)
            native_path = "/" + "/".join(native_segs)
            group_key = (method, native_path, websocket)
            affixed_groups.setdefault(group_key, []).append(
                (1 if affix_map else 0, static_score, tuple(capture_specs), tuple(plain_rename), handler, key in self._form_routes)
            )

        for (method, native_path, websocket), entries in affixed_groups.items():
            # Affixed routes first (longest static literal match first), plain fallback last.
            entries.sort(key=lambda item: (item[0], item[1]), reverse=True)
            candidates = tuple((c_specs, c_rename, c_handler) for _, _, c_specs, c_rename, c_handler, _ in entries)
            any_form = any(item[5] for item in entries)
            has_middleware = not websocket and self._middleware

            def _make_affixed_dispatcher(group_candidates, error_handler):
                async def dispatch_affixed(job, limit, active):
                    raw_params = job.path_params()
                    for c_specs, c_rename, c_handler in group_candidates:
                        if c_specs:
                            merged = dict(raw_params)
                            matched = True
                            for capture_name, pattern in c_specs:
                                raw_val = raw_params.get(capture_name)
                                if raw_val is None:
                                    matched = False
                                    break
                                found = pattern.fullmatch(raw_val)
                                if found is None:
                                    matched = False
                                    break
                                merged.pop(capture_name, None)
                                merged.update(found.groupdict())
                            if matched:
                                await c_handler(_AffixedJob(job, merged), limit, active)
                                return
                        else:
                            if c_rename:
                                merged = dict(raw_params)
                                for src, dst in c_rename:
                                    if src in merged and src != dst:
                                        merged[dst] = merged.pop(src)
                                await c_handler(_AffixedJob(job, merged), limit, active)
                            else:
                                await c_handler(job, limit, active)
                            return
                    await error_handler(job, limit, active, HTTPException(404, "Not Found"))

                return dispatch_affixed

            dispatcher = _make_affixed_dispatcher(candidates, self._handle_http_error)
            if has_middleware:
                dispatcher = self._wrap_middleware(dispatcher, any_form)
            route = (method, native_path, websocket, None, any_form)
            native.append((route, websocket, child_handler(dispatcher, prefix) if prefix else dispatcher))
        mounts, static_mounts = collect_mounts(self, prefix, native_static, native)
        if native_static:
            return native, mounts, static_mounts
        return native, mounts

    def openapi(self):
        """Generate an OpenAPI 3.1 document from registered HTTP operations."""
        from ._openapi import build

        revision, schema = self._schema_cache
        if revision != self._schema_revision:
            schema = build(self._api_info, self._operations, self._docs_language)
            self._schema_cache = self._schema_revision, schema
        return schema

    def _documentation_handlers(self, prefix=""):
        if self.openapi_url is None:
            return

        document, revision = None, -1

        async def schema():
            nonlocal document, revision
            if revision != self._schema_revision:
                document = _Document(_JSON_ENCODE(self.openapi()).encode("utf-8"), "application/json")
                revision = self._schema_revision
            return document

        from ._openapi import swagger

        async def docs():
            html = swagger(self._api_info["title"], prefix + self.openapi_url, self._docs_language)
            return _Document(html, "text/html; charset=utf-8")

        yield self.openapi_url, schema
        if self.docs_url is not None:
            yield self.docs_url, docs

    @asynccontextmanager
    async def listen(
        self, host: str = "127.0.0.1", port: int = 8000, *,
        access_log: bool | None = None, log_format: str | None = None,
        reuse_port: bool = False, proxy_headers: bool | None = None,
        forwarded_allow_ips: str | None = None,
        ssl_certfile: str | None = None,
        ssl_keyfile: str | None = None,
        ssl_reload: bool = False,
        http2: bool = True,
    ):
        """Start listening and yield the bound port until the context exits."""
        effective_access_log = bool(self._access_log) if access_log is None else bool(access_log)
        effective_format = self._log_format if log_format is None else log_format
        effective_proxy = self._proxy_headers if proxy_headers is None else bool(proxy_headers)
        effective_allow = self._forwarded_allow_ips if forwarded_allow_ips is None else str(forwarded_allow_ips)
        async with self._lifespan_context() as state:
            async with self._listen(
                host, port, state,
                access_log=effective_access_log,
                log_format=effective_format,
                reuse_port=reuse_port,
                proxy_headers=effective_proxy,
                forwarded_allow_ips=effective_allow,
                ssl_certfile=ssl_certfile,
                ssl_keyfile=ssl_keyfile,
                ssl_reload=ssl_reload,
                http2=http2,
            ) as bound:
                yield bound

    @asynccontextmanager
    async def _listen(
        self, host, port, state, *, access_log: bool = False,
        log_format: str = "text", reuse_port: bool = False,
        proxy_headers: bool = False, forwarded_allow_ips: str = "127.0.0.1,::1",
        ssl_certfile: str | None = None, ssl_keyfile: str | None = None,
        ssl_reload: bool = False, http2: bool = True,
    ):
        loop = asyncio.get_running_loop()
        native, mounts, static_mounts = self._native_routes(native_static=True)
        routes = [route for route, _, _ in native]
        mounted_paths = [path for path, _, _ in mounts]
        handlers = [(websocket, handler, getattr(handler, "_hutao_fast_sync", None)) for _, websocket, handler in native]
        for _, http, websocket in mounts:
            handlers.extend(((False, http, None), (True, websocket, None)))
        error_routes = None
        if self._exception_callbacks:
            error_routes = len(handlers), len(handlers) + 1
            handlers.extend((False, self._routing_error(status), None) for status in (404, 405))
        sync_sem = asyncio.Semaphore(self._sync_concurrency) if self._sync_concurrency is not None else None
        sync_workers = self._sync_concurrency or min(32, max(16, (os.cpu_count() or 1) * 2))
        if self._adaptive_scheduling:
            from ._adaptive import _AdaptiveSyncRunner
            sync_limit = _AdaptiveSyncRunner(sync_workers, self._sync_concurrency, bridge=None)
            sync_executor = sync_limit.executor
        else:
            sync_executor = ThreadPoolExecutor(max_workers=sync_workers, thread_name_prefix="hutao-sync")
            sync_limit = _SyncRunner(sync_executor, sync_sem)
        self._active_runner = sync_limit
        tasks = set()
        executions = {}
        queue_metrics = self._metrics_url is not None
        cancellable = (
            self._cancel_on_disconnect or self._request_timeout is not None
            or self._max_in_flight is not None or self._max_request_bytes_in_flight is not None
        )
        managed_execution = cancellable or queue_metrics
        active = _Transports()
        batch_size = getattr(loop, "hutaoapi_batch_size", None)
        create_task = loop.create_task
        if state:
            from ._inprocess import LocalJob
        if sys.version_info >= (3, 12) and loop.get_task_factory() is None:
            def create_task(coro):
                return asyncio.Task(coro, loop=loop, eager_start=True)

        def complete_execution(task, execution, ident):
            tasks.discard(task)
            if ident is not None:
                executions.pop(ident, None)
            execution.release()

        use_skip_closed = not managed_execution
        fast_path_allowed = not managed_execution and not state
        discard_task = tasks.discard
        add_task = tasks.add

        # Preserve the normal semaphore, task and cancellation paths whenever configured.
        if fast_path_allowed and sync_sem is None:
            _install_direct_workers(handlers, loop, sync_limit, active, create_task, tasks)

        def drain():
            if bridge is None:
                return
            if cancellable:
                jobs, pending, cancelled = bridge.take_events(batch_size, queue_metrics)
                for ident in cancelled:
                    if (execution := executions.get(ident)) is not None:
                        execution.cancel()
            elif use_skip_closed:
                jobs, pending = bridge.take(batch_size, False, True)
            else:
                jobs, pending = bridge.take(batch_size, queue_metrics)
            if pending and (descriptor is None or win_reader is not None):
                loop.call_soon(drain)
            if fast_path_allowed:
                for original in jobs:
                    websocket, handler, fast_sync = handlers[original.route]
                    if fast_sync is not None:
                        coro = fast_sync(original, sync_limit, active)
                        if coro is None:
                            continue
                        task = create_task(coro)
                        if not task.done():
                            task.add_done_callback(discard_task)
                            add_task(task)
                        continue
                    if active.stopping and websocket:
                        original.respond(*_json_response(503, {"detail": "Server shutting down"}))
                        continue
                    task = create_task(handler(original, sync_limit, active))
                    if task.done():
                        continue
                    task.add_done_callback(discard_task)
                    add_task(task)
                    if websocket:
                        active.tasks.add(task)
                        task.add_done_callback(active.tasks.discard)
                return
            for original in jobs:
                if original.cancelled():
                    if managed_execution:
                        original.finish_execution()
                    continue
                websocket, handler, _ = handlers[original.route]
                if active.stopping and websocket:
                    original.respond(*_json_response(503, {"detail": "Server shutting down"}))
                    if managed_execution:
                        original.finish_execution()
                    continue
                job = LocalJob(original, {"state": state.copy()}) if state else original
                if managed_execution:
                    ident = original.execution_id()
                    execution = _Execution(original, queue_metrics)
                    task = create_task(execution.invoke(handler, job, sync_limit, active))
                    if task.done():
                        continue
                    execution.task = task
                    if ident is not None:
                        executions[ident] = execution
                    task.add_done_callback(lambda done, entry=execution, key=ident: complete_execution(done, entry, key))
                else:
                    task = create_task(handler(job, sync_limit, active))
                    if task.done():
                        continue
                    task.add_done_callback(discard_task)
                add_task(task)
                if websocket:
                    active.tasks.add(task)
                    task.add_done_callback(active.tasks.discard)

        from contextvars import copy_context

        context = copy_context()
        win_reader = None
        win_pump_task = None
        descriptor = None
        if os.name == "posix":
            bridge = _native.Bridge(lambda: loop.call_soon_threadsafe(drain, context=context))
            descriptor = bridge.fileno()
            loop.add_reader(descriptor, drain)
        else:
            # Zero-GIL Windows wakeup: hand a detached loopback TCP writer socket to Rust
            # and drive drain() natively via IOCP (ProactorEventLoop) or add_reader (SelectorEventLoop).
            try:
                wake_r, wake_w = socket.socketpair()
                wake_r.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                wake_w.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                wake_r.setblocking(False)
                wake_w.setblocking(False)
                writer_fd = wake_w.detach()
                try:
                    bridge = _native.Bridge(lambda: loop.call_soon_threadsafe(drain, context=context), writer_fd)
                except TypeError:
                    socket.socket(fileno=writer_fd).close()
                    wake_r.close()
                    bridge = _native.Bridge(lambda: loop.call_soon_threadsafe(drain, context=context))
                else:
                    win_reader = wake_r
                    try:
                        def _drain_win_selector():
                            try:
                                win_reader.recv(4096)
                            except BlockingIOError:
                                pass
                            drain()

                        loop.add_reader(win_reader.fileno(), _drain_win_selector)
                        descriptor = win_reader.fileno()
                    except NotImplementedError:
                        async def _pump_windows():
                            sock = win_reader
                            sock_recv = loop.sock_recv
                            try:
                                while True:
                                    data = await sock_recv(sock, 4096)
                                    if not data:
                                        break
                                    drain()
                            except (asyncio.CancelledError, OSError):
                                return

                        win_pump_task = loop.create_task(_pump_windows())
            except OSError:
                if win_reader is not None:
                    win_reader.close()
                    win_reader = None
                bridge = _native.Bridge(lambda: loop.call_soon_threadsafe(drain, context=context))
        try:
            if hasattr(sync_limit, "bridge"):
                sync_limit.bridge = bridge
            if self._adaptive_batch and batch_size is None and hasattr(bridge, "set_adaptive_batch"):
                bridge.set_adaptive_batch(True)
            gzip_min = self._gzip_options[0] if self._gzip_options is not None else None
            gzip_lvl = self._gzip_options[1] if self._gzip_options is not None else 6
            timeout_ms = max(1, int(self._request_timeout * 1000)) if self._request_timeout is not None else None
            graceful_ms = max(100, int(self._graceful_timeout * 1000))
            rl_reqs = self._rate_limit[0] if self._rate_limit is not None else None
            rl_win = self._rate_limit[1] if self._rate_limit is not None else 60
            literal_gets = None
            template_gets = None
            watched_fns = []
            body_schemas = []
            filter_bypasses = []
            can_native_plans = fast_path_allowed and not self._exception_callbacks
            if can_native_plans:
                from ._literal import literal_bytes, literal_plans, maintain_plans, template_plans, template_spec
                literal_gets = literal_plans(native)
                template_gets, watched_fns = template_plans(native)
            for idx, (route_meta, ws, dispatch_fn) in enumerate(native):
                if ws:
                    continue
                schema_spec = getattr(dispatch_fn, "_body_schema_spec", None)
                if schema_spec is not None and not route_meta[4]:
                    body_schemas.append((idx, schema_spec[0], schema_spec[1], schema_spec[2]))
                bypass = getattr(dispatch_fn, "_conditional_bypass", None)
                if bypass is not None:
                    unfiltered_fn, trigger_hdrs = bypass
                    unfiltered_idx = len(handlers)
                    handlers.append((False, unfiltered_fn, getattr(unfiltered_fn, "_hutao_fast_sync", None)))
                    if fast_path_allowed and sync_sem is None and getattr(unfiltered_fn, "_hutao_worker", None) is not None:
                        _install_direct_workers(handlers, loop, sync_limit, active, create_task, tasks)
                    lit_bytes = None
                    if (
                        can_native_plans
                        and route_meta[0] == "GET"
                        and not route_meta[4]
                        and sys.implementation.name == "cpython"
                        and not sys.gettrace()
                        and not sys.getprofile()
                    ):
                        if "{" not in route_meta[1]:
                            cand_fn = getattr(unfiltered_fn, "_literal_candidate", None)
                            if cand_fn is not None:
                                try:
                                    lit_bytes = literal_bytes(cand_fn)
                                except Exception:
                                    lit_bytes = None
                                if lit_bytes is not None:
                                    watched_fns.append(cand_fn)
                        else:
                            tpl_cand = getattr(unfiltered_fn, "_template_candidate", None)
                            if tpl_cand is not None:
                                try:
                                    compiled = template_spec(tpl_cand[0], tpl_cand[1])
                                except Exception:
                                    compiled = None
                                if compiled is not None:
                                    if template_gets is None:
                                        template_gets = []
                                    template_gets.append((unfiltered_idx, compiled[0], compiled[1]))
                                    watched_fns.append(tpl_cand[0])
                    filter_bypasses.append((idx, unfiltered_idx, list(trigger_hdrs), lit_bytes))

            server = _native.start(
                host, port, routes, self._max_body_bytes, bridge,
                self._io_workers, self._max_in_flight, mounted_paths,
                self._max_upload_bytes, self._spool_threshold, self._cors_options, error_routes,
                static_mounts or None, bool(access_log), log_format,
                gzip_min, gzip_lvl, timeout_ms, self._request_id, self._metrics_url,
                bool(reuse_port), graceful_ms,
                rl_reqs, rl_win, bool(proxy_headers), forwarded_allow_ips,
                self._max_request_bytes_in_flight, self._cancel_on_disconnect,
                self._max_upload_buffer_bytes_in_flight, literal_gets,
                template_gets or None,
                body_schemas or None,
                filter_bypasses or None,
                self._route_rate_limits or None,
                self._path_guard,
                self._header_rules or None,
                self._native_auth or None,
                self._response_cache,
                ssl_certfile=ssl_certfile,
                ssl_keyfile=ssl_keyfile,
                ssl_reload=bool(ssl_reload),
                http2=bool(http2),
            )
            self._active_server = server
            cancel_plans = None
            try:
                if literal_gets or template_gets or watched_fns:
                    cancel_plans = maintain_plans(loop, server, native, literal_gets, watched_fns)
                yield server.port
            finally:
                self._active_server = None
                if cancel_plans is not None:
                    cancel_plans()
                active.stopping = True
                server.stop()
                pending = tuple(active.tasks)
                protected = {entry.task: entry for entry in executions.values()}
                for task in pending:
                    if (execution := protected.get(task)) is not None:
                        execution.cancel()
                    else:
                        task.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                await asyncio.to_thread(server.join)
        finally:
            if descriptor is not None:
                loop.remove_reader(descriptor)
            if bridge is not None and hasattr(bridge, "close"):
                bridge.close()
            bridge = None
            if win_pump_task is not None:
                win_pump_task.cancel()
                try:
                    await win_pump_task
                except asyncio.CancelledError:
                    pass
            if win_reader is not None:
                try:
                    win_reader.close()
                except OSError:
                    pass
            remaining = {task for task in tasks if not task.done()}

            def close_executors():
                self._active_runner = None
                if hasattr(sync_limit, "shutdown"):
                    sync_limit.shutdown()
                else:
                    sync_executor.shutdown(wait=False)
                    sync_limit.cleanup.shutdown(wait=False)

            def close_when_done(task):
                remaining.discard(task)
                if not remaining:
                    close_executors()

            if remaining:
                for task in remaining:
                    task.add_done_callback(close_when_done)
            else:
                close_executors()

    def run(
        self, host: str = "127.0.0.1", port: int = 8000, *, loop: str = "asyncio", batch_size: int = 8,
        log_level: str = "info", access_log: bool | None = None, log_format: str | None = None,
        reuse_port: bool = False, proxy_headers: bool | None = None,
        forwarded_allow_ips: str | None = None,
        ssl_certfile: str | None = None, ssl_keyfile: str | None = None,
        ssl_reload: bool = False, http2: bool = True,
    ):
        """Run the server until interrupted (supports graceful SIGTERM shutdown)."""
        quiet = log_level.lower() in ("warning", "error", "critical")
        if access_log is not None:
            effective_access_log = bool(access_log)
        elif self._access_log is not None:
            effective_access_log = bool(self._access_log)
        elif (env_flag := os.getenv("HUTAOAPI_ACCESS_LOG")) is not None:
            effective_access_log = _BOOL.get(env_flag.strip().lower(), True)
        else:
            effective_access_log = not quiet
        effective_format = self._log_format if log_format is None else log_format

        async def serve():
            stop_event = asyncio.Event()
            running = asyncio.get_running_loop()
            if os.name == "posix":
                for sig in (signal.SIGTERM, signal.SIGINT):
                    try:
                        running.add_signal_handler(sig, stop_event.set)
                    except (NotImplementedError, RuntimeError):
                        pass
            async with self.listen(
                host, port,
                access_log=effective_access_log,
                log_format=effective_format,
                reuse_port=reuse_port,
                proxy_headers=proxy_headers,
                forwarded_allow_ips=forwarded_allow_ips,
                ssl_certfile=ssl_certfile,
                ssl_keyfile=ssl_keyfile,
                ssl_reload=ssl_reload,
                http2=http2,
            ) as bound_port:
                if not quiet:
                    scheme = "https" if ssl_certfile else "http"
                    docs_hint = f" (Docs: {scheme}://{host}:{bound_port}{self.docs_url})" if self.docs_url else ""
                    print(f"INFO:     HutaoAPI running on {scheme}://{host}:{bound_port}{docs_hint}", flush=True)
                await stop_event.wait()

        if loop in ("hutaoloop", "hutao_uvloop"):
            from hutaoapi import hutaoloop
            runner = partial(hutaoloop.run, batch_size=batch_size)
        elif loop == "asyncio":
            runner = asyncio.run
        else:
            raise ValueError("loop must be 'asyncio' or 'hutaoloop'")
        try:
            runner(serve())
        except KeyboardInterrupt:
            pass


class APIRouter(HutaoAPI):
    def __init__(self, *, prefix="", tags=None, dependencies=None, responses=None, default_response_class=None):
        _check_prefix(prefix, parameters=True)
        super().__init__(openapi_url=None)
        self.prefix = prefix
        self.tags = tuple(tags or ())
        self.dependencies = tuple(dependencies or ())
        self.responses = dict(responses or {})
        self.default_response_class = default_response_class

    def route(self, method, path, *, tags=None, dependencies=None, responses=None, response_class=None, **kwargs):
        combined = self.prefix + path
        kwargs.pop("_allow_empty_path", None)
        return super().route(
            method, combined,
            tags=(*self.tags, *tuple(tags or ())),
            dependencies=(*self.dependencies, *tuple(dependencies or ())),
            responses={**self.responses, **(responses or {})},
            response_class=response_class or self.default_response_class,
            _allow_empty_path=(combined == ""),
            **kwargs,
        )

    get = partialmethod(route, "GET")
    post = partialmethod(route, "POST")
    put = partialmethod(route, "PUT")
    patch = partialmethod(route, "PATCH")
    delete = partialmethod(route, "DELETE")
    head = partialmethod(route, "HEAD")
    options = partialmethod(route, "OPTIONS")


def run(
    app, *, host: str = "127.0.0.1", port: int = 8000, reload: bool = False,
    reload_dirs=None, factory: bool = False, app_dir: str | None = None,
    log_level: str = "info", access_log: bool = True, log_format: str = "text",
    loop: str = "asyncio", batch_size: int = 8, workers: int = 1, reuse_port: bool = False,
    env_file: str | None = None, proxy_headers: bool = False,
    forwarded_allow_ips: str = "127.0.0.1,::1",
    ssl_certfile: str | None = None, ssl_keyfile: str | None = None,
    ssl_reload: bool = False, http2: bool = True,
):
    """Run a HutaoAPI application using the native Rust HTTP server (uvicorn.run-compatible)."""
    from .runner import run as _run
    _run(
        app, host=host, port=port, reload=reload, reload_dirs=reload_dirs,
        factory=factory, app_dir=app_dir, log_level=log_level,
        access_log=access_log, log_format=log_format, loop=loop,
        batch_size=batch_size, workers=workers, reuse_port=reuse_port,
        env_file=env_file, proxy_headers=proxy_headers,
        forwarded_allow_ips=forwarded_allow_ips,
        ssl_certfile=ssl_certfile, ssl_keyfile=ssl_keyfile,
        ssl_reload=ssl_reload, http2=http2,
    )
