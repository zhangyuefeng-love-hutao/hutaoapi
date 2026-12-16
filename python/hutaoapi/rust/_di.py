"""Dependency injection, parameter preparation, and scalar/body binding for HutaoAPI."""

import inspect
import sys
from collections import namedtuple
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from functools import cached_property
from types import UnionType
from typing import Annotated, Literal, Union, get_args, get_origin
from uuid import UUID

from . import _native
from ._execution import _run_sync, _threaded_context
from ._request import Request, WebSocket
from ._responses import BackgroundTasks, HTTPException, Response, _decode_json_bytes, _json_body_error
from .dependencies import DependencyLimiter
from .params import Binding, Body, File, Query, is_upload_annotation
from .schema import NativeAdapter, SchemaValidationError, is_native_model

__all__ = [
    "Depends",
    "_BOOL",
    "_Dependency",
    "_Invocation",
    "_NATIVE_SCALAR_BINDINGS",
    "_SCALARS",
    "_UNPARSED",
    "_dependency_plan",
    "_flatten",
    "_is_body_model",
    "_is_rich_scalar",
    "_missing_input",
    "_plain_scalar_values",
    "_prepare_handler",
    "_scalar_error",
    "_scalar_value",
    "_security_requirements",
    "_type_adapter",
    "_unwrap_optional",
    "_uses_pydantic",
    "_validation_details",
]

_BOOL = dict.fromkeys(("true", "1", "yes", "on", "t", "y"), True) | dict.fromkeys(
    ("false", "0", "no", "off", "f", "n"), False
)
_SCALARS = (str, int, float, bool)
_NATIVE_SCALAR_BINDINGS = getattr(_native, "ScalarBindings", None)
_UNPARSED = object()


def _missing_input(location):
    return {"type": "missing", "loc": location, "msg": "Field required", "input": None}


def _validation_details(error, location, *, input_value=_UNPARSED):
    details = error.errors(include_url=False, include_context=True, include_input=True)
    for detail in details:
        detail["loc"] = [*location, *detail["loc"]]
        if input_value is not _UNPARSED:
            detail.setdefault("input", input_value)
        if "ctx" in detail:
            detail["ctx"] = {
                key: {} if isinstance(value, BaseException) else value
                for key, value in detail["ctx"].items()
            }
    return details


@dataclass(frozen=True)
class Depends:
    """Reuse a dependency's result within the current request by default."""

    dependency: object = None
    use_cache: bool = True
    scope: str = "request"
    limiter: DependencyLimiter | None = None

    def __post_init__(self):
        if self.scope not in ("function", "request"):
            raise ValueError("dependency scope must be 'function' or 'request'")
        if self.limiter is not None and (not isinstance(self.limiter, DependencyLimiter) or not self.use_cache):
            raise ValueError("a limited dependency requires a DependencyLimiter and use_cache=True")


_Dependency = namedtuple("_Dependency", "func arguments use_cache scopes scope limiter kind")


def _dependency_kind(func):
    if inspect.isgeneratorfunction(func):
        return "generator"
    if inspect.isasyncgenfunction(func):
        return "async_generator"
    if inspect.iscoroutinefunction(func) or inspect.iscoroutinefunction(getattr(func, "__call__", None)):
        return "async"
    return "sync"


def _dependency_plan(marker, func, arguments):
    return _Dependency(
        func, arguments, marker.use_cache, getattr(marker, "scopes", ()),
        marker.scope, marker.limiter, _dependency_kind(func),
    )


def _uses_pydantic(annotation):
    pydantic = sys.modules.get("pydantic")
    if pydantic is None:
        return False
    base = pydantic.BaseModel
    if isinstance(annotation, type) and (
        issubclass(annotation, base) or hasattr(annotation, "__get_pydantic_core_schema__")
    ):
        return True
    return any(_uses_pydantic(arg) for arg in get_args(annotation))


def _type_adapter(annotation):
    if _uses_pydantic(annotation):
        from pydantic import TypeAdapter
        return TypeAdapter(annotation)
    return NativeAdapter(annotation)


def _unwrap_optional(annotation):
    if get_origin(annotation) in (Union, UnionType):
        members = get_args(annotation)
        non_none = tuple(m for m in members if m is not type(None))
        if len(non_none) == 1 and type(None) in members:
            return non_none[0], True
    return annotation, False


def _is_body_model(annotation):
    if is_upload_annotation(annotation):
        return False
    inner, _ = _unwrap_optional(annotation)
    if is_native_model(inner) or inner is dict or get_origin(inner) is dict:
        return True
    pydantic = sys.modules.get("pydantic")
    if pydantic is not None and isinstance(inner, type) and (
        issubclass(inner, pydantic.BaseModel) or hasattr(inner, "__get_pydantic_core_schema__")
    ):
        return True
    return False


def _is_rich_scalar(annotation):
    if annotation in _SCALARS or annotation in (UUID, date, datetime, time, Decimal):
        return True
    if get_origin(annotation) is Literal:
        return True
    return isinstance(annotation, type) and issubclass(annotation, Enum)


def _prepare_handler(handler, path_names, websocket=False, ancestors=()):
    security_mod = sys.modules.get("hutaoapi.rust.security")
    SecurityScopes = getattr(security_mod, "SecurityScopes", None) if security_mod else None

    if any(handler is parent for parent in ancestors):
        raise TypeError("Circular Depends declaration")
    arguments = []
    body_indices = []
    try:
        sig = inspect.signature(handler, eval_str=True)
    except NameError:
        sig = inspect.signature(handler)
    for parameter in sig.parameters.values():
        if parameter.kind not in (parameter.POSITIONAL_OR_KEYWORD, parameter.KEYWORD_ONLY):
            raise TypeError("Handlers require named parameters")
        annotation = parameter.annotation
        name = parameter.name
        default = parameter.default
        metadata = ()
        if get_origin(annotation) is Annotated:
            annotation, *metadata = get_args(annotation)
            declared = [item for item in metadata if isinstance(item, Depends)]
            if declared:
                if len(declared) != 1 or default is not parameter.empty:
                    raise TypeError("Declare Depends once per parameter")
                default = declared[0]
        if isinstance(default, Depends):
            target = annotation if default.dependency is None else default.dependency
            if not callable(target):
                raise TypeError(f"Depends for {name!r} needs a callable")
            child = _prepare_handler(target, path_names, websocket, (*ancestors, handler))
            arguments.append((name, "dependency", _dependency_plan(default, target, child), parameter.empty))
            continue
        markers = [item for item in metadata if isinstance(item, Query)]
        if isinstance(default, Query):
            markers.append(default)
        if is_upload_annotation(annotation) and not markers:
            markers.append(File())
        if markers:
            if len(markers) != 1:
                raise TypeError("Declare parameter metadata once")
            binding = Binding(name, annotation, default, markers[0], path_names)
            arguments.append((name, "marked", binding, binding.default))
            continue
        body_markers = [item for item in metadata if isinstance(item, Body)]
        if isinstance(default, Body):
            body_markers.append(default)
            default = default.default
        if body_markers:
            if name in path_names:
                raise TypeError("A path parameter cannot be declared as Body")
            embed = bool(body_markers[0].embed)
            body_indices.append(len(arguments))
            if annotation in (dict, list, inspect.Parameter.empty, object):
                arguments.append((name, "raw_body", (annotation, embed), default))
            else:
                arguments.append((name, "body", (annotation, _type_adapter(annotation), embed), default))
            continue
        if annotation is BackgroundTasks:
            if websocket or name in path_names:
                raise TypeError("BackgroundTasks is only supported on HTTP routes")
            arguments.append((name, "background", BackgroundTasks, default))
            continue
        if SecurityScopes is not None and annotation is SecurityScopes:
            source = "security_scopes"
        elif isinstance(annotation, type) and annotation.__name__ == "SecurityScopes" and annotation.__module__.endswith(".security"):
            source = "security_scopes"
        elif annotation is WebSocket:
            if not websocket or name in path_names:
                raise TypeError("WebSocket injection requires a WebSocket route")
            source = "websocket"
        elif annotation in (Request, Response):
            if name in path_names:
                raise TypeError(f"Cannot inject {annotation.__name__} into path parameter {name!r}")
            source = "request" if annotation is Request else "response"
        elif name not in path_names and _is_body_model(annotation):
            body_indices.append(len(arguments))
            source = "body"
            annotation = (annotation, _type_adapter(annotation), False)
        else:
            source = "path" if name in path_names else "query"
            if annotation is parameter.empty:
                annotation = str
            inner, is_opt = _unwrap_optional(annotation)
            if is_opt:
                annotation = inner
            if not _is_rich_scalar(annotation):
                raise TypeError(f"Unsupported annotation for {name!r}")
        arguments.append((name, source, annotation, default))
    # Multiple body parameters automatically embed under their parameter names (FastAPI behavior).
    if len(body_indices) > 1:
        for idx in body_indices:
            bname, bsource, bann, bdef = arguments[idx]
            if bsource == "raw_body":
                arguments[idx] = (bname, bsource, (bann[0], True), bdef)
            else:
                arguments[idx] = (bname, bsource, (bann[0], bann[1], True), bdef)
    return tuple(arguments)


class _Invocation:
    def __init__(self, job, sync_limit, stack, overrides=None, path_names=(), websocket=False, function_stack=None, app=None):
        self.job, self.limit, self.stack = job, sync_limit, stack
        self.function_stack = function_stack
        self.function_scope = False
        self.request_resource = False
        self.limiters = set()
        self.request = self.response = self.socket = self.background = None
        self._json_value = _UNPARSED
        self.cache = {}
        self.uploads = []
        self.scopes = ()
        self.overrides, self.path_names, self.websocket = overrides, path_names, websocket
        self.app = app

    def request_value(self):
        if self.request is None:
            method, path, query = self.job.metadata()
            self.request = Request(method, path, query, self.job.path_params(), self.job, self.uploads, self.app)
        return self.request

    @cached_property
    def raw_body(self):
        return self.job.body()

    def json_value(self):
        if self._json_value is _UNPARSED:
            native_mod = sys.modules.get("hutaoapi.rust.native")
            decode = getattr(native_mod, "_decode_json_bytes", _decode_json_bytes) if native_mod else _decode_json_bytes
            try:
                if decode is _decode_json_bytes and type(self.job) is _native.Job:
                    self._json_value = self.job.decode_json()
                else:
                    self._json_value = decode(self.raw_body)
            except ValueError as error:
                raise _json_body_error(self.raw_body) from error
        return self._json_value

    async def dependency(self, declaration):
        if not declaration.scopes:
            return await self._dependency(declaration)
        parent = self.scopes
        self.scopes = tuple(dict.fromkeys((*parent, *declaration.scopes)))
        try:
            return await self._dependency(declaration)
        finally:
            self.scopes = parent

    async def _dependency(self, declaration):
        func, arguments, use_cache, _, scope, limiter, kind = declaration
        if scope == "function" and self.request_resource:
            raise TypeError("a request-scoped resource cannot depend on a function-scoped dependency")
        key = (id(func), self.scopes, scope, limiter)
        if use_cache and key in self.cache:
            return self.cache[key]
        if self.overrides:
            override = self.overrides.get(func) if getattr(type(func), "__hash__", None) is not None else None
            if override is not None:
                func = override
                kind = _dependency_kind(func)
                arguments = _prepare_handler(func, self.path_names, self.websocket)
        request_resource = self.request_resource
        is_sync_gen = kind == "generator"
        is_async_gen = kind == "async_generator"
        if scope == "request" and (is_sync_gen or is_async_gen or limiter is not None):
            self.request_resource = True
        try:
            values = await self.bind(arguments) if arguments else {}
        finally:
            self.request_resource = request_resource
        stack = self.stack
        if scope == "function":
            self.function_scope = True
            stack = self.function_stack
        if limiter is not None:
            if limiter in self.limiters:
                raise RuntimeError("a dependency limiter can be acquired only once per request")
            await stack.enter_async_context(limiter._lease())
            self.limiters.add(limiter)
        if is_async_gen:
            result = await stack.enter_async_context(asynccontextmanager(func)(**values))
        elif is_sync_gen:
            manager = contextmanager(func)(**values)
            result = await stack.enter_async_context(_threaded_context(manager, self.limit))
        elif kind == "async":
            result = await func(**values)
        else:
            result = await _run_sync(self.limit, func, **values)
        self.cache.setdefault(key, result)
        return result

    async def bind(self, arguments):
        values, errors = {}, []
        for name, source, annotation, default in arguments:
            if source == "dependency":
                values[name] = await self.dependency(annotation)
            elif source == "request":
                values[name] = self.request_value()
            elif source == "security_scopes":
                from .security import SecurityScopes
                values[name] = SecurityScopes(self.scopes)
            elif source == "websocket":
                if self.socket is None:
                    self.socket = WebSocket(self.job, self.request_value())
                values[name] = self.socket
            elif source == "background":
                if self.background is None:
                    self.background = BackgroundTasks()
                values[name] = self.background
            elif source == "response":
                if self.response is None:
                    self.response = Response()
                values[name] = self.response
            elif source == "marked":
                try:
                    values[name] = await annotation.value(self.job, self.uploads)
                except HTTPException as error:
                    if error.status_code != 422 or not isinstance(error.detail, list):
                        raise
                    errors.extend(error.detail)
            elif source in ("raw_body", "body"):
                embed = annotation[-1]
                location = ["body", name] if embed else ["body"]
                native_json = (source == "raw_body" or embed) and type(self.job) is _native.Job
                if not (self.job.has_body() if native_json else self.raw_body):
                    if default is inspect.Parameter.empty:
                        errors.append(_missing_input(location))
                    else:
                        values[name] = default
                    continue
                if embed:
                    outer = self.json_value()
                    if not isinstance(outer, dict) or name not in outer:
                        if default is inspect.Parameter.empty:
                            errors.append(_missing_input(location))
                        else:
                            values[name] = default
                        continue
                if source == "raw_body":
                    expected = annotation[0]
                    data = outer[name] if embed else self.json_value()
                    if expected in (dict, list) and not isinstance(data, expected):
                        kind, message = (
                            ("dict_type", "Input should be a valid dictionary") if expected is dict
                            else ("list_type", "Input should be a valid list")
                        )
                        errors.append({"type": kind, "loc": location, "msg": message, "input": data})
                    else:
                        values[name] = data
                    continue

                adapter = annotation[1]
                pydantic = sys.modules.get("pydantic")
                exceptions = (SchemaValidationError, pydantic.ValidationError) if pydantic else (SchemaValidationError,)
                try:
                    values[name] = adapter.validate_python(outer[name]) if embed else adapter.validate_json(self.raw_body)
                except exceptions as error:
                    details = _validation_details(error, location)
                    if not embed and any(detail["type"] == "json_invalid" for detail in details):
                        raise _json_body_error(self.raw_body) from error
                    errors.extend(details)
            else:
                raw = _scalar_value(self.job, source, name)
                if raw is None:
                    if default is inspect.Parameter.empty:
                        errors.append(_missing_input([source, name]))
                    continue
                if annotation in _SCALARS:
                    try:
                        values[name] = _BOOL[raw.lower()] if annotation is bool else annotation(raw)
                    except (KeyError, ValueError):
                        errors.append(_scalar_error(name, source, annotation, raw))
                else:
                    try:
                        values[name] = NativeAdapter(annotation).validate_python(raw)
                    except SchemaValidationError as error:
                        errors.extend(_validation_details(error, [source, name], input_value=raw))
        if errors:
            order = {"path": 0, "query": 1, "header": 2, "cookie": 3, "body": 4}
            raise HTTPException(422, sorted(errors, key=lambda item: order.get(item["loc"][0], 5)))
        return values


def _scalar_value(job, source, name):
    get_scalar = getattr(job, "parameter_scalar", None)
    if get_scalar is not None:
        return get_scalar(source, name)
    values = job.parameter_values(source, name)
    return values[-1] if values else None


def _scalar_error(name, source, annotation, raw):
    if raw is None:
        kind, message = "missing", "Field required"
    elif annotation is int:
        kind, message = "int_parsing", "Input should be a valid integer, unable to parse string as an integer"
    elif annotation is float:
        kind, message = "float_parsing", "Input should be a valid number, unable to parse string as a number"
    else:
        kind, message = "bool_parsing", "Input should be a valid boolean, unable to interpret input"
    return {"type": kind, "loc": [source, name], "msg": message, "input": raw}


def _plain_scalar_values(job, specs, plan):
    bind_native = getattr(job, "bind_scalar_arguments", None) if plan is not None else None
    if bind_native is not None:
        try:
            return bind_native(plan)
        except ValueError:
            pass
    values = {}
    errors = []
    for name, source, annotation, required in specs:
        raw = _scalar_value(job, source, name)
        if raw is None:
            if required:
                errors.append(_scalar_error(name, source, annotation, None))
            continue
        try:
            values[name] = _BOOL[raw.lower()] if annotation is bool else annotation(raw)
        except (KeyError, ValueError):
            errors.append(_scalar_error(name, source, annotation, raw))
    if errors:
        raise HTTPException(422, errors)
    return values


def _flatten(arguments):
    for argument in arguments:
        if argument[1] == "dependency":
            yield from _flatten(argument[2][1])
        else:
            yield argument


def _security_requirements(declarations, inherited=()):
    for func, arguments, _, scopes, _, _, _ in declarations:
        combined = tuple(dict.fromkeys((*inherited, *scopes)))
        if hasattr(func, "openapi_scheme"):
            yield func.scheme_name, func.openapi_scheme, combined
        yield from _security_requirements(
            (value for _, source, value, _ in arguments if source == "dependency"), combined
        )
