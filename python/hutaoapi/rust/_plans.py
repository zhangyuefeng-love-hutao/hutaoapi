"""Compiled tiered execution plans: Tier 1 Off-GIL Body, Tier 2 Flat DI, Tier 3 Coalesced Sync."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
import inspect

from . import _native
from ._di import (
    _BOOL,
    _NATIVE_SCALAR_BINDINGS,
    _SCALARS,
    _missing_input,
    _plain_scalar_values,
    _scalar_error,
    _scalar_value,
    _validation_details,
)
from ._execution import _CURRENT_EXECUTION, _DIRECT_RESPONDED, _run_coalesced, _run_sync
from ._request import Request
from ._responses import HTTPException, Response, _encode_json_bytes, _json_body_error
from .schema import SchemaValidationError, _MISSING, _rust_kind_for, is_native_model, json_default

__all__ = [
    "_body_fast_handler",
    "_coalesced_sync_handler",
    "_compile_body_schema_spec",
    "_flat_dep_handler",
    "_has_function_scope",
]

_START_SCALAR = getattr(_native, "start_scalar", None)
_JSON_DUMPS = getattr(_native, "json_dumps_bytes", None)
_TASK_SENSITIVE_NAMES = frozenset(("current_task", "timeout", "timeout_at", "wait_for", "TaskGroup"))


def _has_function_scope(arguments, group) -> bool:
    def walk(args):
        for _, source, ann, _ in args:
            if source == "dependency":
                if ann.scope == "function" or walk(ann.arguments):
                    return True
        return False

    for dep in group:
        if dep.scope == "function" or walk(dep.arguments):
            return True
    return walk(arguments)


def _compile_body_schema_spec(model_cls):
    """Extract a pure-Rust off-GIL NativeBodySchema spec from a native Model, or None."""
    if not is_native_model(model_cls):
        return None
    if getattr(model_cls, "__hutao_rust_validator__", None) is None:
        return None
    if getattr(model_cls, "__hutao_field_validators__", None):
        return None
    m_vals = getattr(model_cls, "__hutao_model_validators__", None) or {}
    if m_vals.get("before") or m_vals.get("after"):
        return None
    fields = getattr(model_cls, "__hutao_fields__", None)
    if not fields:
        return None
    config = getattr(model_cls, "__hutao_config__", None) or {}
    extra = str(config.get("extra", "ignore"))
    if extra not in ("ignore", "forbid", "allow"):
        extra = "ignore"
    strip_ws = bool(config.get("str_strip_whitespace", False))
    specs = []
    for name, (annotation, info) in fields.items():
        if info.default_factory is not _MISSING or info.discriminator is not None:
            return None
        rk = _rust_kind_for(annotation)
        if rk is None:
            return None
        kind, allow_none = rk
        required = info.default is _MISSING
        if required:
            def_bytes = None
        elif info.default is None:
            def_bytes = b""
        else:
            try:
                def_bytes = _JSON_DUMPS(info.default) if _JSON_DUMPS else None
            except Exception:
                return None
            if def_bytes is None:
                return None
        pat = info.pattern.pattern if info.pattern is not None else None
        specs.append((
            name,
            info.alias,
            kind,
            required,
            allow_none,
            def_bytes,
            (
                float(info.ge) if info.ge is not None else None,
                float(info.gt) if info.gt is not None else None,
                float(info.le) if info.le is not None else None,
                float(info.lt) if info.lt is not None else None,
            ),
            (info.min_length, info.max_length, pat),
        ))
    return (specs, extra, strip_ws)


def _body_fast_handler(handler, arguments, status_code, error_handler, affixed, send_result, default_error, resume_fast_coro, send_result_safe):
    """Tier 1 fast path for async routes with one required native Model body + optional scalars."""
    body_arg = None
    scalar_args = []
    for name, source, annotation, default in arguments:
        if source == "body":
            if body_arg is not None or default is not inspect.Parameter.empty or annotation[2]:
                return None
            model_cls, adapter, _ = annotation
            schema_spec = _compile_body_schema_spec(model_cls)
            if schema_spec is None:
                return None
            body_arg = (name, model_cls, adapter, schema_spec)
        elif source in ("path", "query") and annotation in _SCALARS:
            scalar_args.append((name, source, annotation, default))
        else:
            return None
    if body_arg is None:
        return None

    body_name, model_cls, adapter, schema_spec = body_arg
    empty = inspect.Parameter.empty
    specs = tuple((n, s, a, d is empty) for n, s, a, d in scalar_args)
    plan = (
        _NATIVE_SCALAR_BINDINGS([
            (n, s == "path", _SCALARS.index(a), req)
            for n, s, a, req in specs
        ])
        if specs and not affixed and _NATIVE_SCALAR_BINDINGS is not None
        else None
    )

    def _build_kwargs(job):
        kwargs = _plain_scalar_values(job, specs, plan) if specs else {}
        taker = getattr(job, "take_validated_body", None)
        validated = taker() if taker is not None else None
        if validated is not None:
            obj = object.__new__(model_cls)
            obj.__dict__ = validated
            kwargs[body_name] = obj
            return kwargs
        raw = job.body()
        if not raw:
            raise HTTPException(422, [_missing_input(["body"])])
        try:
            kwargs[body_name] = adapter.validate_json(raw)
        except SchemaValidationError as error:
            details = _validation_details(error, ["body"])
            if any(d["type"] == "json_invalid" for d in details):
                raise _json_body_error(raw) from error
            raise HTTPException(422, details) from error
        return kwargs

    async def body_dispatch(job, sync_limit, active):
        try:
            result = await handler(**_build_kwargs(job))
            if type(result) is dict and hasattr(job, "respond_py_json"):
                job.respond_py_json(status_code, result, json_default, None)
            else:
                await send_result(job, result, status_code, None, active)
        except Exception as error:
            if error_handler is not None:
                await error_handler(job, sync_limit, active, error)
            else:
                default_error(job, error)

    code = getattr(handler, "__code__", None)
    if _START_SCALAR is not None and code is not None and not _TASK_SENSITIVE_NAMES.intersection(code.co_names):
        def fast_sync_body(job, sync_limit, active):
            try:
                coro = handler(**_build_kwargs(job))
                outcome = _START_SCALAR(job, coro, status_code, json_default)
                if outcome is None:
                    return None
                done, result = outcome
                if not done:
                    return resume_fast_coro(result, coro, job, status_code, active, sync_limit, error_handler)
                if type(result) is Response and not result.headers and result.background is None:
                    data = result.content or b""
                    job.respond(
                        result.status_code or status_code, result.media_type,
                        data.encode() if isinstance(data, str) else data, None,
                    )
                    return None
                return send_result_safe(job, result, status_code, active, sync_limit, error_handler)
            except Exception as error:
                if error_handler is not None:
                    return error_handler(job, sync_limit, active, error)
                default_error(job, error)
                return None

        body_dispatch._hutao_fast_sync = fast_sync_body

    body_dispatch._body_schema_spec = schema_spec
    return body_dispatch


def _is_flat_no_yield_args(arguments) -> bool:
    for _, source, ann, _ in arguments:
        if source == "dependency":
            if ann.kind not in ("async", "sync") or ann.limiter is not None or ann.scopes:
                return False
            if not _is_flat_no_yield_args(ann.arguments):
                return False
        elif source in ("path", "query"):
            if ann not in _SCALARS:
                return False
        elif source == "request":
            continue
        elif source == "marked" and ann.source in ("header", "cookie", "query", "path"):
            continue
        else:
            return False
    return True


def _flat_dep_handler(handler, arguments, group, status_code, error_handler, override_source, app, fallback_dispatch, send_result, default_error):
    """Tier 2 flat fast path for async routes with non-generator Depends (zero AsyncExitStack)."""
    if not _is_flat_no_yield_args(arguments):
        return None
    for dep in group:
        if dep.kind not in ("async", "sync") or dep.limiter is not None or dep.scopes:
            return None
        if not _is_flat_no_yield_args(dep.arguments):
            return None

    async def bind_flat(job, sync_limit, args, cache, req_box):
        values = {}
        errors = []
        for name, source, ann, default in args:
            if source == "dependency":
                key = id(ann.func)
                if ann.use_cache and key in cache:
                    values[name] = cache[key]
                else:
                    sub = await bind_flat(job, sync_limit, ann.arguments, cache, req_box) if ann.arguments else {}
                    res = await ann.func(**sub) if ann.kind == "async" else await _run_sync(sync_limit, ann.func, **sub)
                    if ann.use_cache:
                        cache[key] = res
                    values[name] = res
            elif source == "request":
                req = req_box[0]
                if req is None:
                    method, path, query = job.metadata()
                    req = Request(method, path, query, job.path_params(), job, None, app)
                    req_box[0] = req
                values[name] = req
            elif source == "marked":
                try:
                    values[name] = await ann.value(job, None)
                except HTTPException as error:
                    if error.status_code != 422 or not isinstance(error.detail, list):
                        raise
                    errors.extend(error.detail)
            else:
                raw = _scalar_value(job, source, name)
                if raw is None:
                    if default is inspect.Parameter.empty:
                        errors.append(_scalar_error(name, source, ann, None))
                    continue
                try:
                    values[name] = _BOOL[raw.lower()] if ann is bool else ann(raw)
                except (KeyError, ValueError):
                    errors.append(_scalar_error(name, source, ann, raw))
        if errors:
            raise HTTPException(422, errors)
        return values

    async def flat_dispatch(job, sync_limit, active):
        if override_source is not None and override_source():
            return await fallback_dispatch(job, sync_limit, active)
        try:
            cache = {}
            req_box = [None]
            for dep in group:
                key = id(dep.func)
                if not dep.use_cache or key not in cache:
                    sub = await bind_flat(job, sync_limit, dep.arguments, cache, req_box) if dep.arguments else {}
                    res = await dep.func(**sub) if dep.kind == "async" else await _run_sync(sync_limit, dep.func, **sub)
                    if dep.use_cache:
                        cache[key] = res
            values = await bind_flat(job, sync_limit, arguments, cache, req_box) if arguments else {}
            result = await handler(**values)
            if type(result) is dict and hasattr(job, "respond_py_json"):
                job.respond_py_json(status_code, result, json_default, None)
            else:
                await send_result(job, result, status_code, None, active)
        except Exception as error:
            if error_handler is not None:
                await error_handler(job, sync_limit, active, error)
            else:
                default_error(job, error)

    return flat_dispatch


def _is_coalesceable_sync_args(arguments) -> bool:
    for _, source, ann, _ in arguments:
        if source == "dependency":
            if ann.kind not in ("sync", "generator") or ann.limiter is not None or ann.scopes or ann.scope != "request":
                return False
            if not _is_coalesceable_sync_args(ann.arguments):
                return False
        elif source in ("path", "query"):
            if ann not in _SCALARS:
                return False
        elif source == "request":
            continue
        else:
            return False
    return True


def _coalesced_sync_handler(handler, arguments, group, status_code, error_handler, override_source, app, fallback_dispatch, send_result, default_error):
    """Tier 3 same-thread coalesced execution for sync routes with sync / sync-generator Depends.

    Runs all dep.__enter__ -> handler(**values) -> respond_py_json -> dep.__exit__
    inside ONE single worker thread hop (cutting 3 thread hops & 6 GIL handoffs down to 1).
    """
    if not _is_coalesceable_sync_args(arguments):
        return None
    for dep in group:
        if dep.kind not in ("sync", "generator") or dep.limiter is not None or dep.scopes or dep.scope != "request":
            return None
        if not _is_coalesceable_sync_args(dep.arguments):
            return None

    def _bind_sync(job, args, cache, stack, req_box):
        values = {}
        errors = []
        for name, source, ann, default in args:
            if source == "dependency":
                key = id(ann.func)
                if ann.use_cache and key in cache:
                    values[name] = cache[key]
                else:
                    sub = _bind_sync(job, ann.arguments, cache, stack, req_box) if ann.arguments else {}
                    if ann.kind == "generator":
                        res = stack.enter_context(contextmanager(ann.func)(**sub))
                    else:
                        res = ann.func(**sub)
                    if ann.use_cache:
                        cache[key] = res
                    values[name] = res
            elif source == "request":
                req = req_box[0]
                if req is None:
                    method, path, query = job.metadata()
                    req = Request(method, path, query, job.path_params(), job, None, app)
                    req_box[0] = req
                values[name] = req
            else:
                raw = _scalar_value(job, source, name)
                if raw is None:
                    if default is inspect.Parameter.empty:
                        errors.append(_scalar_error(name, source, ann, None))
                    continue
                try:
                    values[name] = _BOOL[raw.lower()] if ann is bool else ann(raw)
                except (KeyError, ValueError):
                    errors.append(_scalar_error(name, source, ann, raw))
        if errors:
            raise HTTPException(422, errors)
        return values

    def _run_all_in_worker(ctx, job):
        def body():
            cache = {}
            req_box = [None]
            with ExitStack() as stack:
                for dep in group:
                    key = id(dep.func)
                    if not dep.use_cache or key not in cache:
                        sub = _bind_sync(job, dep.arguments, cache, stack, req_box) if dep.arguments else {}
                        res = (
                            stack.enter_context(contextmanager(dep.func)(**sub))
                            if dep.kind == "generator"
                            else dep.func(**sub)
                        )
                        if dep.use_cache:
                            cache[key] = res
                values = _bind_sync(job, arguments, cache, stack, req_box) if arguments else {}
                result = handler(**values)
                if _CURRENT_EXECUTION.get() is not None and job.cancelled():
                    return result
                rtype = type(result)
                if (rtype is dict or rtype is list) and hasattr(job, "respond_py_json"):
                    job.respond_py_json(status_code, result, json_default, None)
                    return _DIRECT_RESPONDED
                if rtype is Response and result.background is None:
                    data = result.content or b""
                    payload = data.encode() if isinstance(data, str) else data
                    hdrs = list(result.headers.items()) if result.headers else None
                    job.respond(result.status_code or status_code, result.media_type, payload, hdrs)
                    return _DIRECT_RESPONDED
                return result

        return ctx.run(body)

    async def coalesced_dispatch(job, sync_limit, active):
        if (override_source is not None and override_source()) or type(job).__name__ != "Job":
            return await fallback_dispatch(job, sync_limit, active)
        try:
            result = await _run_coalesced(sync_limit, job, _run_all_in_worker, (job,), keep_running=True)
            if result is _DIRECT_RESPONDED:
                return
            await send_result(job, result, status_code, None, active)
            if isinstance(result, Response) and result.background is not None:
                await result.background()
        except Exception as error:
            if error_handler is not None:
                await error_handler(job, sync_limit, active, error)
            else:
                default_error(job, error)

    return coalesced_dispatch
