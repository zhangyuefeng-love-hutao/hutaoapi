"""Routing, Starlette/FastAPI-compatible route descriptors, and fast coroutine/response dispatch."""

import asyncio
import inspect
import logging
import re
import types
from contextlib import AsyncExitStack
from contextvars import copy_context
from dataclasses import dataclass
from functools import partial

from ._native import start_scalar as _start_scalar
from . import _native as _native_mod
_CALL_SCALAR_FAST = getattr(_native_mod, "call_scalar_fast", None)
from ._di import (
    _Invocation,
    _NATIVE_SCALAR_BINDINGS,
    _SCALARS,
    _plain_scalar_values,
)
from ._execution import (
    _DIRECT_RESPONDED,
    _NO_DEPENDENCIES,
    _call_sync_direct,
    _close_uploads,
    _execution_checkpoint,
    _has_disk_uploads,
    _run_cleanup,
    _run_sync,
    _run_sync_direct,
)
from ._request import Request, WebSocketDisconnect
from ._responses import (
    FileResponse,
    HTTPException,
    RedirectResponse,
    Response,
    StreamingResponse,
    _Document,
    _encode_json_bytes,
    _json_response,
)
from .schema import NativeAdapter, json_default

__all__ = [
    "APIRoute",
    "APIWebSocketRoute",
    "Mount",
    "_AffixedJob",
    "_METHODS",
    "_PARAMETER",
    "_STATIC_SEGMENT",
    "_check_prefix",
    "_default_error",
    "_parse_affixed_segment",
    "_pump_stream",
    "_send_result",
    "_wrap_handler",
    "_write_stream",
]

_LOGGER = logging.getLogger("hutaoapi.rust.native")
_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
_PARAMETER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)(:path)?\}")
_AFFIXED_PARAM = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")
_STATIC_SEGMENT = re.compile(r"[A-Za-z0-9._~!$&'()+,;=@-]+")
_TASK_SENSITIVE_NAMES = frozenset(("current_task", "timeout", "timeout_at", "wait_for", "TaskGroup"))


def _parse_affixed_segment(segment: str):
    """Parse a segment mixing static literals and `{name}` params (e.g. `{token}.pcm`).

    Returns `(param_names, compiled_regex, shape_token, static_len)` or `None` if invalid.
    """
    matches = list(_AFFIXED_PARAM.finditer(segment))
    if not matches:
        return None
    parts = []
    param_names = []
    shape_parts = []
    static_len = 0
    cursor = 0
    for idx, match in enumerate(matches):
        literal = segment[cursor:match.start()]
        if literal:
            if not _STATIC_SEGMENT.fullmatch(literal):
                return None
            parts.append(re.escape(literal))
            shape_parts.append(literal)
            static_len += len(literal)
        elif idx > 0:
            # Adjacent parameters without a static separator are ambiguous.
            return None
        name = match.group(1)
        param_names.append(name)
        parts.append(f"(?P<{name}>[^/]+)")
        shape_parts.append("{}")
        cursor = match.end()
    tail = segment[cursor:]
    if tail:
        if not _STATIC_SEGMENT.fullmatch(tail):
            return None
        parts.append(re.escape(tail))
        shape_parts.append(tail)
        static_len += len(tail)
    if static_len == 0:
        return None
    return tuple(param_names), re.compile("^" + "".join(parts) + "$"), "".join(shape_parts), static_len


class _AffixedJob:
    """Lightweight Job proxy injecting path parameters parsed from affixed segments."""

    __slots__ = ("_inner", "_params")

    def __init__(self, inner, params: dict[str, str]):
        self._inner = inner
        self._params = params

    def path_params(self):
        return self._params

    def parameter_values(self, source, name):
        if source == "path":
            val = self._params.get(name)
            return [] if val is None else [val]
        return self._inner.parameter_values(source, name)

    def parameter_scalar(self, source, name):
        if source == "path":
            return self._params.get(name)
        getter = getattr(self._inner, "parameter_scalar", None)
        if getter is not None:
            return getter(source, name)
        values = self._inner.parameter_values(source, name)
        return values[-1] if values else None

    def __getattr__(self, name):
        return getattr(self._inner, name)


@dataclass(frozen=True)
class _RouteDependant:
    call: object
    path: str
    path_params: list
    dependencies: list
    query_params: tuple = ()
    body_params: tuple = ()
    header_params: tuple = ()
    cookie_params: tuple = ()


@dataclass(frozen=True)
class APIRoute:
    """FastAPI/Starlette-compatible HTTP route metadata object exposed via `app.routes`."""

    path: str
    endpoint: object
    methods: frozenset[str]
    name: str
    status_code: int = 200
    response_model: object = None
    tags: tuple = ()
    summary: str | None = None
    description: str | None = None
    include_in_schema: bool = True
    operation_id: str | None = None
    dependencies: tuple = ()

    @property
    def path_format(self) -> str:
        return _PARAMETER.sub(lambda m: "{" + m[1] + "}", self.path)

    @property
    def dependant(self):
        """FastAPI-compatible lightweight route introspection object."""
        path_names = [m.group(1) for m in _PARAMETER.finditer(self.path)]
        return _RouteDependant(
            call=self.endpoint,
            path=self.path,
            path_params=path_names,
            dependencies=list(self.dependencies),
        )

    def url_path_for(self, name: str, **path_params) -> str:
        if name != self.name:
            raise LookupError(f"Route name mismatch: {name!r}")
        def replace(match):
            key = match.group(1)
            if key not in path_params:
                raise LookupError(f"Missing path parameter {key!r} for route {self.name!r}")
            return str(path_params[key])
        return _PARAMETER.sub(replace, self.path)


@dataclass(frozen=True)
class APIWebSocketRoute:
    """FastAPI/Starlette-compatible WebSocket route metadata object exposed via `app.routes`."""

    path: str
    endpoint: object
    name: str
    dependencies: tuple = ()

    @property
    def path_format(self) -> str:
        return _PARAMETER.sub(lambda m: "{" + m[1] + "}", self.path)


@dataclass(frozen=True)
class Mount:
    """Starlette-compatible mounted sub-application or static directory descriptor."""

    path: str
    app: object
    name: str | None = None


def _check_prefix(prefix, *, parameters=False):
    def valid(segment):
        parameter = _PARAMETER.fullmatch(segment) if parameters else None
        return _STATIC_SEGMENT.fullmatch(segment) or (parameter and not parameter[2])

    if prefix and (
        not prefix.startswith("/") or prefix.endswith("/")
        or any(not valid(segment) for segment in prefix.split("/")[1:])
    ):
        raise ValueError("Invalid route prefix or trailing slash")


@types.coroutine
def _yield_awaitable(value):
    return (yield value)


async def _resume_fast_coro(first, coro, job, status_code, active, sync_limit, error_handler):
    try:
        value = first
        try:
            while True:
                try:
                    sent = await _yield_awaitable(value)
                except BaseException as exc:
                    value = coro.throw(exc)
                else:
                    value = coro.send(sent)
        except StopIteration as stop:
            result = stop.value
        if type(result) is dict:
            if hasattr(job, "respond_py_json"):
                job.respond_py_json(status_code, result, json_default, None)
            else:
                job.respond_json(status_code, _encode_json_bytes(result), None)
        elif type(result) is Response and not result.headers and result.background is None:
            data = result.content or b""
            job.respond(
                result.status_code or status_code, result.media_type,
                data.encode() if isinstance(data, str) else data, None,
            )
        else:
            await _send_result(job, result, status_code, None, active)
    except Exception as error:
        if error_handler is not None:
            await error_handler(job, sync_limit, active, error)
        else:
            _default_error(job, error)


async def _send_result_safe(job, result, status_code, active, sync_limit, error_handler):
    try:
        await _send_result(job, result, status_code, None, active)
    except Exception as error:
        if error_handler is not None:
            await error_handler(job, sync_limit, active, error)
        else:
            _default_error(job, error)


async def _pump_stream(content, writer):
    async def send(chunk):
        if isinstance(chunk, str):
            chunk = chunk.encode("utf-8")
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise TypeError("StreamingResponse chunks must be bytes or str")
        if not chunk:
            return True
        chunk = bytes(chunk)
        status = writer.try_send(chunk)
        if status:
            return status > 0
        sender = getattr(writer, "send_async", None)
        return await sender(chunk) if sender else await asyncio.to_thread(writer.send, chunk)

    if hasattr(content, "__aiter__"):
        iterator = aiter(content)
        try:
            async for chunk in iterator:
                if not await send(chunk):
                    break
        finally:
            close = getattr(iterator, "aclose", None)
            if close is not None:
                await close()
    else:
        iterator = iter(content)
        missing = object()
        try:
            while True:
                chunk = await _run_sync(None, next, iterator, missing)
                if chunk is missing or not await send(chunk):
                    break
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                await _run_cleanup(None, close)


async def _write_stream(job, stream, headers, active, *, asgi_headers=None):
    task = asyncio.current_task()
    if active.stopping:
        job.respond(*_json_response(503, {"detail": "Server shutting down"}))
        return
    active.tasks.add(task)
    writer = producer = disconnect = None
    try:
        merged = dict(headers or ())
        merged.update(stream.headers or {})
        if job.metadata()[0] == "HEAD" or stream.status_code in (204, 205, 304):
            if asgi_headers is None:
                job.respond(stream.status_code, stream.media_type, b"", list(merged.items()))
            else:
                job.respond_asgi(stream.status_code, asgi_headers, b"")
            return
        lost = asyncio.Event()
        loop = asyncio.get_running_loop()
        wake = partial(loop.call_soon_threadsafe, lost.set)
        if asgi_headers is None:
            writer = job.stream(stream.status_code, stream.media_type, list(merged.items()), wake)
        else:
            writer = job.stream_asgi(stream.status_code, asgi_headers, wake)
        if writer is None:
            return
        producer = asyncio.create_task(_pump_stream(stream.content, writer))
        disconnect = asyncio.create_task(lost.wait())
        await asyncio.wait((producer, disconnect), return_when=asyncio.FIRST_COMPLETED)
        if producer.done():
            await producer
    finally:
        if writer is not None:
            writer.close()
        pending = [child for child in (producer, disconnect) if child is not None and not child.done()]
        for child in pending:
            child.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        active.tasks.discard(task)


async def _send_result(job, result, status, headers, active, response_adapter=None, response_class=None):
    if (
        type(result) is dict and response_adapter is None and response_class is None
        and status not in (204, 205, 304)
    ):
        if hasattr(job, "respond_py_json"):
            job.respond_py_json(status, result, json_default, headers)
        else:
            job.respond_json(status, _encode_json_bytes(result), headers)
        return
    if (
        response_class is not None and status not in (204, 205, 304)
        and not isinstance(result, (Response, FileResponse, RedirectResponse, StreamingResponse))
    ):
        if response_adapter is not None:
            dump_options = {} if isinstance(response_adapter, NativeAdapter) else {"by_alias": True}
            result = response_adapter.dump_python(response_adapter.validate_python(result), mode="json", **dump_options)
        if response_class is Response:
            result = response_class(content=result, status_code=status)
        elif response_class is RedirectResponse and status == 200:
            result = response_class(result)
        else:
            result = response_class(result, status_code=status)
    if isinstance(result, StreamingResponse):
        await _write_stream(job, result, headers, active)
        return
    if isinstance(result, (FileResponse, RedirectResponse)):
        response_headers = {**dict(headers or ()), **(result.headers or {})}
        if isinstance(result, FileResponse):
            job.send_file(
                result.path, result.status_code, result.media_type, result.filename,
                result.content_disposition_type, list(response_headers.items()),
            )
        else:
            job.respond(result.status_code, "text/plain; charset=utf-8", b"", list(response_headers.items()))
        return
    if status in (204, 205, 304):
        job.respond_json(status, b"", headers)
    elif isinstance(result, _Document):
        job.respond(status, result.media_type, result.content, headers)
    elif isinstance(result, Response):
        data = result.content or b""
        job.respond(
            result.status_code or status, result.media_type,
            data.encode() if isinstance(data, str) else data,
            list({**dict(headers or ()), **result.headers}.items()),
        )
    elif response_adapter is not None:
        value = response_adapter.validate_python(result)
        dump_options = {} if isinstance(response_adapter, NativeAdapter) else {"by_alias": True}
        job.respond_json(status, response_adapter.dump_json(value, **dump_options), headers)
    elif hasattr(type(result), "__pydantic_serializer__"):
        # Zero-extra-copy Pydantic v2 Rust serializer honoring @field_serializer/@model_serializer/@computed_field
        raw_bytes = type(result).__pydantic_serializer__.to_json(result, by_alias=True)
        job.respond_json(status, raw_bytes, headers)
    elif hasattr(job, "respond_py_json"):
        job.respond_py_json(status, result, json_default, headers)
    else:
        job.respond_json(status, _encode_json_bytes(result), headers)


def _default_error(job, error):
    if isinstance(error, HTTPException):
        job.respond(*_json_response(error.status_code, {"detail": error.detail}), list((error.headers or {}).items()))
    else:
        method, path, _ = job.metadata()
        _LOGGER.error("Unhandled error for %s %s", method, path, exc_info=error)
        job.respond(*_json_response(500, {"detail": "Internal Server Error"}))


def _install_direct_workers(handlers, loop, sync_limit, active, create_task, tasks):
    def resume(job, route, result, error):
        task = create_task(_finish_direct(job, route, result, error, sync_limit, active))
        if not task.done():
            tasks.add(task)
            task.add_done_callback(tasks.discard)

    def worker_dispatch(route):
        def submit(job, limit, transports):
            sync_limit.executor.submit(_direct_worker, job, route, copy_context(), loop, resume)
        return submit

    for index, (websocket, handler, _) in enumerate(handlers):
        route = getattr(handler, "_hutao_worker", None)
        if route is not None:
            handlers[index] = (websocket, handler, worker_dispatch(route))


def _direct_worker(job, route, context, loop, resume):
    """Send simple responses in the pool. Return complex work to the loop."""
    handler, status, _ = route
    try:
        result = _call_sync_direct(context, job, handler, None, status, None, False)
    except BaseException as error:
        loop.call_soon_threadsafe(resume, job, route, None, error)
    else:
        if result is not _DIRECT_RESPONDED:
            loop.call_soon_threadsafe(resume, job, route, result, None)


async def _finish_direct(job, route, result, error, sync_limit, active):
    _, status, error_handler = route
    try:
        if error is not None:
            raise error
        await _send_result(job, result, status, None, active)
        if isinstance(result, Response) and result.background is not None:
            await result.background()
    except WebSocketDisconnect:
        raise
    except Exception as exc:
        if error_handler is None:
            _default_error(job, exc)
        else:
            await error_handler(job, sync_limit, active, exc)


def _simple_sync(handler, status, error_handler):
    route = (handler, status, error_handler)

    async def dispatch(job, limit, active):
        try:
            if type(job).__name__ == "Job":
                result = await _run_sync_direct(limit, job, handler, None, status, None, False, keep_running=False)
                if result is _DIRECT_RESPONDED:
                    return
            else:
                result = await _run_sync(limit, handler)
            _execution_checkpoint()
        except Exception as error:
            return await _finish_direct(job, route, None, error, limit, active)
        await _finish_direct(job, route, result, None, limit, active)

    dispatch._hutao_worker = route
    return dispatch


def _request_handler(handler, name, status, app, error_handler):
    """A single Request needs neither a dependency graph nor two exit stacks."""
    async def dispatch_request(job, sync_limit, active):
        uploads = []
        try:
            request = Request(*job.metadata(), job.path_params(), job, uploads, app)
            result = await handler(**{name: request})
            await _send_result(job, result, status, None, active)
            if isinstance(result, Response) and result.background is not None:
                await result.background()
        except WebSocketDisconnect:
            raise
        except Exception as error:
            if error_handler is None:
                _default_error(job, error)
            else:
                await error_handler(job, sync_limit, active, error)
        finally:
            if uploads:
                if _has_disk_uploads(job, uploads):
                    await _run_cleanup(sync_limit, _close_uploads, job, uploads)
                else:
                    _close_uploads(job, uploads)

    return dispatch_request


def _scalar_handler(handler, arguments, status_code, error_handler, affixed):
    empty = inspect.Parameter.empty
    specs = tuple((name, source, annotation, default is empty) for name, source, annotation, default in arguments)
    plan = (
        _NATIVE_SCALAR_BINDINGS([
            (name, source == "path", _SCALARS.index(annotation), required)
            for name, source, annotation, required in specs
        ])
        if specs and not affixed and _NATIVE_SCALAR_BINDINGS is not None else None
    )
    positional_ok = False
    if plan is not None:
        try:
            sig_params = tuple(inspect.signature(handler).parameters.values())
            positional_ok = (
                len(sig_params) == len(specs)
                and all(
                    p.kind == inspect.Parameter.POSITIONAL_OR_KEYWORD and p.name == s[0]
                    for p, s in zip(sig_params, specs)
                )
            )
        except (TypeError, ValueError):
            positional_ok = False

    async def fast_dispatch(job, sync_limit, active):
        try:
            if specs:
                result = await handler(**_plain_scalar_values(job, specs, plan))
            else:
                result = await handler()
            if type(result) is dict:
                if hasattr(job, "respond_py_json"):
                    job.respond_py_json(status_code, result, json_default, None)
                else:
                    job.respond_json(status_code, _encode_json_bytes(result), None)
            elif type(result) is Response and not result.headers and result.background is None:
                data = result.content or b""
                job.respond(
                    result.status_code or status_code, result.media_type,
                    data.encode() if isinstance(data, str) else data, None,
                )
            else:
                await _send_result(job, result, status_code, None, active)
        except Exception as error:
            if error_handler is not None:
                await error_handler(job, sync_limit, active, error)
            else:
                _default_error(job, error)

    code = getattr(handler, "__code__", None)
    if code is not None and not _TASK_SENSITIVE_NAMES.intersection(code.co_names):
        if plan is not None and _CALL_SCALAR_FAST is not None:
            def fast_sync_dispatch(job, sync_limit, active):
                try:
                    outcome = _CALL_SCALAR_FAST(job, handler, plan, positional_ok, status_code, json_default)
                    if outcome is None:
                        return None
                    done, result, coro = outcome
                    if not done:
                        return _resume_fast_coro(result, coro, job, status_code, active, sync_limit, error_handler)
                    if type(result) is Response and not result.headers and result.background is None:
                        data = result.content or b""
                        job.respond(
                            result.status_code or status_code, result.media_type,
                            data.encode() if isinstance(data, str) else data, None,
                        )
                        return None
                    return _send_result_safe(job, result, status_code, active, sync_limit, error_handler)
                except ValueError:
                    try:
                        coro = handler(**_plain_scalar_values(job, specs, plan))
                        outcome = _start_scalar(job, coro, status_code, json_default)
                        if outcome is None:
                            return None
                        done, result = outcome
                        if not done:
                            return _resume_fast_coro(result, coro, job, status_code, active, sync_limit, error_handler)
                        return _send_result_safe(job, result, status_code, active, sync_limit, error_handler)
                    except Exception as error:
                        if error_handler is not None:
                            return error_handler(job, sync_limit, active, error)
                        _default_error(job, error)
                        return None
                except Exception as error:
                    if error_handler is not None:
                        return error_handler(job, sync_limit, active, error)
                    _default_error(job, error)
                    return None
        else:
            def fast_sync_dispatch(job, sync_limit, active):
                try:
                    if specs:
                        coro = handler(**_plain_scalar_values(job, specs, plan))
                    else:
                        coro = handler()
                    outcome = _start_scalar(job, coro, status_code, json_default)
                    if outcome is None:
                        return None
                    done, result = outcome
                    if not done:
                        return _resume_fast_coro(result, coro, job, status_code, active, sync_limit, error_handler)
                    if type(result) is Response and not result.headers and result.background is None:
                        data = result.content or b""
                        job.respond(
                            result.status_code or status_code, result.media_type,
                            data.encode() if isinstance(data, str) else data, None,
                        )
                        return None
                    return _send_result_safe(job, result, status_code, active, sync_limit, error_handler)
                except Exception as error:
                    if error_handler is not None:
                        return error_handler(job, sync_limit, active, error)
                    _default_error(job, error)
                    return None

        fast_dispatch._hutao_fast_sync = fast_sync_dispatch

    if not specs and not affixed and status_code == 200:
        fast_dispatch._literal_candidate = handler
    elif specs and not affixed and status_code == 200:
        fast_dispatch._template_candidate = (handler, arguments)
    return fast_dispatch


def _wrap_handler(
    handler, arguments, status_code, response_adapter, websocket, group=(), form_route=False,
    override_source=None, path_names=(), response_class=None, error_handler=None, app=None,
    affixed=False,
):
    from ._plans import (
        _body_fast_handler,
        _coalesced_sync_handler,
        _flat_dep_handler,
        _has_function_scope,
    )

    dependent = bool(group) or any(source == "dependency" for _, source, _, _ in arguments)
    is_async = inspect.iscoroutinefunction(handler)
    fast_eligible = (
        is_async and not dependent and not websocket and not form_route
        and response_adapter is None and response_class is None and status_code not in (204, 205, 304)
    )
    if fast_eligible and len(arguments) == 1 and arguments[0][1] == "request":
        return _request_handler(handler, arguments[0][0], status_code, app, error_handler)
    if fast_eligible and all(source in ("path", "query") and annotation in _SCALARS for _, source, annotation, _ in arguments):
        return _scalar_handler(handler, arguments, status_code, error_handler, affixed)
    if fast_eligible and any(source == "body" for _, source, _, _ in arguments):
        fast_body = _body_fast_handler(
            handler, arguments, status_code, error_handler, affixed,
            _send_result, _default_error, _resume_fast_coro, _send_result_safe,
        )
        if fast_body is not None:
            return fast_body

    direct_sync_eligible = (
        not is_async and not dependent and not websocket
        and response_adapter is None and response_class is None and status_code not in (204, 205, 304)
    )

    if direct_sync_eligible and not arguments and not group and not form_route:
        return _simple_sync(handler, status_code, error_handler)

    needs_function_stack = dependent and _has_function_scope(arguments, group)

    async def dispatch(job, sync_limit, active):
        call = None
        closed_in_worker = False
        try:
            async with (AsyncExitStack() if dependent else _NO_DEPENDENCIES) as stack, (
                AsyncExitStack() if needs_function_stack else _NO_DEPENDENCIES
            ) as function_stack:
                if arguments or group:
                    overrides = override_source() if dependent and override_source is not None else None
                    call = _Invocation(job, sync_limit, stack, overrides, path_names, websocket, function_stack, app)
                    for declaration in group:
                        await call.dependency(declaration)
                if is_async and call is None:
                    result = await handler()
                elif is_async:
                    values = await call.bind(arguments)
                    if dependent:
                        _execution_checkpoint()
                    result = await handler(**values)
                else:
                    values = await call.bind(arguments) if call is not None else {}
                    if dependent:
                        _execution_checkpoint()
                    if (
                        direct_sync_eligible and type(job).__name__ == "Job"
                        and (call is None or (
                            call.background is None and call.response is None
                            and not call.function_scope
                        ))
                    ):
                        uploads = call.uploads if call is not None else None
                        result = await _run_sync_direct(
                            sync_limit, job, handler, values, status_code, uploads, form_route,
                            keep_running=dependent or form_route,
                        )
                        if result is _DIRECT_RESPONDED:
                            closed_in_worker = True
                            return
                    else:
                        result = await _run_sync(sync_limit, handler, **values)
                    if result is not _DIRECT_RESPONDED:
                        _execution_checkpoint()
                if call is not None and call.function_scope:
                    await function_stack.aclose()
                if websocket:
                    if call is not None and call.socket is not None:
                        await call.socket.close()
                    else:
                        job.respond(*_json_response(403, {"detail": "WebSocket denied"}))
                    return
                status, headers = status_code, None
                if call is not None and call.response is not None:
                    response = call.response
                    status = response.status_code if response.status_code is not None else status
                    headers = list(response.headers.items())
                await _send_result(job, result, status, headers, active, response_adapter, response_class)
                if isinstance(result, Response) and result.background is not None:
                    await result.background()
                if call is not None and call.background is not None and call.background.tasks:
                    await call.background()
        except WebSocketDisconnect:
            if not websocket:
                raise
        except Exception as error:
            if websocket and call is not None and call.socket is not None and call.socket._channel is not None:
                await call.socket.close(1008 if isinstance(error, HTTPException) else 1011)
            elif error_handler is not None and not websocket:
                await error_handler(job, sync_limit, active, error)
            else:
                _default_error(job, error)
        finally:
            if websocket and call is not None and call.socket is not None:
                call.socket._cleanup()
            uploads = call.uploads if call is not None else None
            if (form_route or uploads) and not closed_in_worker:
                if _has_disk_uploads(job, uploads):
                    await _run_cleanup(sync_limit, _close_uploads, job, uploads)
                else:
                    _close_uploads(job, uploads)

    if (
        dependent and not websocket and not form_route
        and response_adapter is None and response_class is None
        and status_code not in (204, 205, 304)
    ):
        if is_async:
            flat_dep = _flat_dep_handler(
                handler, arguments, group, status_code, error_handler,
                override_source, app, dispatch, _send_result, _default_error,
            )
            if flat_dep is not None:
                return flat_dep
        else:
            coalesced = _coalesced_sync_handler(
                handler, arguments, group, status_code, error_handler,
                override_source, app, dispatch, _send_result, _default_error,
            )
            if coalesced is not None:
                return coalesced

    return dispatch
