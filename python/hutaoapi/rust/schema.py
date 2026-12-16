"""Zero-dependency typed data models (including Generic[T] & TypeAdapter) with optional Pydantic interop."""

from dataclasses import fields as _dc_fields, is_dataclass as _is_dataclass
import json
import os
from pathlib import Path as _PurePath
import sys
from types import UnionType
from typing import Annotated, Any, Literal, TypeVar, Union, get_args, get_origin, get_type_hints

from . import _native
from ._schema_coerce import (
    ConfigDict,
    Field,
    FieldInfo,
    SchemaValidationError,
    _MISSING,
    _check_constraints,
    _coerce,
    _dump,
    _substitute_typevars,
    _unwrap_annotated,
    field_validator,
    json_default,
    model_validator,
)

__all__ = [
    "BaseModel",
    "BaseSettings",
    "ConfigDict",
    "Field",
    "FieldInfo",
    "Model",
    "NativeAdapter",
    "SchemaValidationError",
    "TypeAdapter",
    "field_validator",
    "is_native_model",
    "json_default",
    "model_validator",
]

_JSON_DUMPS = json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode
_RUST_JSON_DUMPS = getattr(_native, "json_dumps_bytes", None)
_RUST_JSON_LOADS = getattr(_native, "json_loads", None)
_RUST_VALIDATOR_CLS = getattr(_native, "SchemaValidator", None)
_GENERIC_CACHE: dict[tuple[type, tuple[Any, ...]], type] = {}


def _rust_kind_for(annotation: Any) -> tuple[str, bool] | None:
    """Return `(rust_kind, allow_none)` if annotation is eligible for single-pass Rust validation."""
    annotation, _ = _unwrap_annotated(annotation, None)
    if annotation is Any:
        return ("any", True)
    if annotation is str:
        return ("str", False)
    if annotation is int:
        return ("int", False)
    if annotation is float:
        return ("float", False)
    if annotation is bool:
        return ("bool", False)
    if annotation is list:
        return ("list", False)
    if annotation is dict:
        return ("dict", False)
    origin = get_origin(annotation)
    if origin in (Union, UnionType):
        args = get_args(annotation)
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1 and len(non_none) < len(args):
            inner = _rust_kind_for(non_none[0])
            if inner is not None:
                return (inner[0], True)
    return None


def _compile_rust_validator(fields: dict[str, tuple[Any, FieldInfo]], config: dict[str, Any]):
    if _RUST_VALIDATOR_CLS is None or not fields:
        return None
    specs = []
    for name, (annotation, info) in fields.items():
        if info.default_factory is not _MISSING or info.discriminator is not None:
            return None
        rk = _rust_kind_for(annotation)
        if rk is None:
            return None
        kind, allow_none = rk
        required = info.default is _MISSING
        default_val = None if required else info.default
        if default_val is not None and not isinstance(default_val, (str, int, float, bool, list, dict)):
            return None
        pat = info.pattern.pattern if info.pattern is not None else None
        specs.append((
            name, info.alias, kind, required, allow_none, default_val,
            float(info.ge) if info.ge is not None else None,
            float(info.gt) if info.gt is not None else None,
            float(info.le) if info.le is not None else None,
            float(info.lt) if info.lt is not None else None,
            info.min_length, info.max_length, pat,
        ))
    extra = str(config.get("extra", "ignore"))
    if extra not in ("ignore", "forbid", "allow"):
        extra = "ignore"
    strip_ws = bool(config.get("str_strip_whitespace", False))
    try:
        return _RUST_VALIDATOR_CLS(specs, extra=extra, strip_whitespace=strip_ws)
    except Exception:
        return None


def _has_unresolved_typevar(annotation: Any) -> bool:
    if isinstance(annotation, TypeVar):
        return True
    if getattr(annotation, "__hutao_type_params__", ()):
        return True
    return any(_has_unresolved_typevar(arg) for arg in get_args(annotation))


def _model_plan_spec(annotation):
    annotation, _ = _unwrap_annotated(annotation, None)
    if annotation is str or annotation is int or annotation is float or annotation is bool:
        return (annotation.__name__,)
    origin = get_origin(annotation)
    args = get_args(annotation)
    if origin is list and args:
        return "list", _model_plan_spec(args[0])
    if origin is dict and len(args) == 2:
        return "map", _model_plan_spec(args[0]), _model_plan_spec(args[1])
    if origin in (Union, UnionType):
        members = tuple(_model_plan_spec(item) for item in args if item is not type(None))
        plan = members[0] if len(members) == 1 else ("union", members)
        return ("optional", plan) if type(None) in args else plan
    if origin is Literal:
        return "literal", args
    return "leaf", annotation


def _native_leaf(value, annotation, location):
    return _coerce(value, annotation, location)


def _model_plan(annotation, info):
    if _has_unresolved_typevar(annotation):
        return None
    if info is not None and info.discriminator is not None:
        from ._schema_json import _tagged_union
        tag = info.discriminator
        spec = "tagged", tag, _tagged_union(annotation, tag)
    else:
        spec = _model_plan_spec(annotation)
        if spec[0] not in ("list", "map", "literal"):
            return None
    return _native.ModelPlan(spec, _native_leaf, SchemaValidationError)


def _collect_type_params(cls) -> tuple[TypeVar, ...]:
    params: list[TypeVar] = []
    for tv in getattr(cls, "__type_params__", ()) or ():
        if isinstance(tv, TypeVar) and tv not in params:
            params.append(tv)
    for tv in getattr(cls, "__parameters__", ()) or ():
        if isinstance(tv, TypeVar) and tv not in params:
            params.append(tv)
    return tuple(params)


def _type_display_name(tp: Any) -> str:
    if isinstance(tp, type):
        return tp.__name__
    origin = get_origin(tp)
    args = get_args(tp)
    if origin is not None and args:
        origin_name = getattr(origin, "__name__", str(origin))
        return f"{origin_name}[{', '.join(_type_display_name(a) for a in args)}]"
    return getattr(tp, "__name__", str(tp))


class _ModelMeta(type):
    def __new__(mcs, name, bases, namespace):
        cls = super().__new__(mcs, name, bases, namespace)
        if bases == ():
            cls.__hutao_fields__ = {}
            cls.__hutao_config__ = {}
            cls.__hutao_field_validators__ = {}
            cls.__hutao_model_validators__ = {"before": [], "after": []}
            cls.__hutao_rust_validator__ = None
            cls.__hutao_model_plans__ = {}
            cls.__hutao_type_params__ = ()
            return cls
        config: dict[str, Any] = {}
        for base in reversed(cls.__mro__):
            base_cfg = getattr(base, "model_config", None)
            if isinstance(base_cfg, dict):
                config.update(base_cfg)
        cls.__hutao_config__ = config

        type_params = _collect_type_params(cls)
        # If this class is a concrete specialization created by __class_getitem__, clear inherited generic params
        # unless the arguments themselves still contain TypeVars.
        if "__hutao_generic_args__" in namespace:
            remaining: list[TypeVar] = []
            def _gather_tvs(a):
                if isinstance(a, TypeVar) and a not in remaining:
                    remaining.append(a)
                for sub in get_args(a):
                    _gather_tvs(sub)
            for a in namespace["__hutao_generic_args__"]:
                _gather_tvs(a)
            type_params = tuple(remaining)
        cls.__hutao_type_params__ = type_params

        fields: dict[str, tuple[Any, FieldInfo]] = {}
        inherited_fields: dict[str, tuple[Any, FieldInfo]] = {}
        for base in reversed(cls.__mro__[1:]):
            bf = getattr(base, "__hutao_fields__", None)
            if isinstance(bf, dict):
                inherited_fields.update(bf)

        try:
            hints = get_type_hints(cls, include_extras=True)
        except Exception:
            hints = {}
            for base in reversed(cls.__mro__):
                hints.update(getattr(base, "__annotations__", {}))
        for field_name, annotation in hints.items():
            if field_name.startswith("_") or field_name == "model_config":
                continue
            ann, meta_info = _unwrap_annotated(annotation, None)
            raw_default = namespace.get(field_name, getattr(cls, field_name, _MISSING))
            if isinstance(raw_default, FieldInfo):
                info = raw_default
            elif field_name in inherited_fields and field_name not in namespace:
                info = inherited_fields[field_name][1]
            elif meta_info is not None and raw_default is _MISSING:
                info = meta_info
            elif raw_default is _MISSING:
                info = FieldInfo(_MISSING)
            else:
                info = FieldInfo(raw_default)
            fields[field_name] = (ann if meta_info is not None and info is meta_info else annotation, info)
        cls.__hutao_fields__ = fields

        f_vals: dict[str, list[tuple[str, Any]]] = {}
        m_vals: dict[str, list[Any]] = {"before": [], "after": []}
        seen_fn: set[int] = set()
        for base in reversed(cls.__mro__):
            for attr in base.__dict__.values():
                raw_fn = attr.__func__ if isinstance(attr, (classmethod, staticmethod)) else attr
                if not callable(raw_fn) or id(raw_fn) in seen_fn:
                    continue
                if hasattr(raw_fn, "__hutao_field_validator__"):
                    seen_fn.add(id(raw_fn))
                    target_fields, mode = raw_fn.__hutao_field_validator__
                    for tf in target_fields:
                        f_vals.setdefault(tf, []).append((mode, raw_fn))
                if hasattr(raw_fn, "__hutao_model_validator__"):
                    seen_fn.add(id(raw_fn))
                    m_vals[raw_fn.__hutao_model_validator__].append(raw_fn)
        cls.__hutao_field_validators__ = f_vals
        cls.__hutao_model_validators__ = m_vals
        cls.__hutao_rust_validator__ = None if type_params else _compile_rust_validator(fields, config)
        cls.__hutao_model_plans__ = (
            {} if type_params else {
                key: plan for key, (ann, info) in fields.items()
                if (plan := _model_plan(ann, info)) is not None
            }
        )
        return cls


def _format_rust_errors(raw_errors) -> list[dict[str, Any]]:
    return [{"loc": tuple(loc), "msg": msg, "type": etype} for loc, msg, etype in raw_errors]


class Model(metaclass=_ModelMeta):
    """Zero-dependency typed model with Generic[T], Rust-accelerated validation, and OpenAPI support."""

    model_config: dict[str, Any] = {}
    __hutao_fields__: dict[str, tuple[Any, FieldInfo]] = {}
    __hutao_config__: dict[str, Any] = {}
    __hutao_field_validators__: dict[str, list[tuple[str, Any]]] = {}
    __hutao_model_validators__: dict[str, list[Any]] = {"before": [], "after": []}
    __hutao_rust_validator__: Any = None
    __hutao_model_plans__: dict[str, Any] = {}
    __hutao_type_params__: tuple[TypeVar, ...] = ()

    def __class_getitem__(cls, params):
        type_params = cls.__hutao_type_params__
        if not type_params:
            raise TypeError(f"{cls.__name__} is not a generic Model")
        param_tuple = params if isinstance(params, tuple) else (params,)
        if len(param_tuple) != len(type_params):
            raise TypeError(
                f"Too {'many' if len(param_tuple) > len(type_params) else 'few'} "
                f"arguments for {cls.__name__}; expected {len(type_params)}, got {len(param_tuple)}"
            )
        cache_key = (cls, param_tuple)
        cached = _GENERIC_CACHE.get(cache_key)
        if cached is not None:
            return cached
        mapping = dict(zip(type_params, param_tuple))
        resolved_annotations = {
            fname: _substitute_typevars(fann, mapping)
            for fname, (fann, _) in cls.__hutao_fields__.items()
        }
        concrete_name = f"{cls.__name__}[{', '.join(_type_display_name(p) for p in param_tuple)}]"
        namespace: dict[str, Any] = {
            "__annotations__": resolved_annotations,
            "__module__": cls.__module__,
            "__hutao_generic_origin__": cls,
            "__hutao_generic_args__": param_tuple,
        }
        for fname, (_, finfo) in cls.__hutao_fields__.items():
            namespace[fname] = finfo
        concrete = _ModelMeta(concrete_name, (cls,), namespace)
        _GENERIC_CACHE[cache_key] = concrete
        return concrete

    def __init__(self, **data):
        cls = type(self)
        m_before = cls.__hutao_model_validators__["before"]
        if m_before:
            for fn in m_before:
                try:
                    data = fn(cls, data)
                except SchemaValidationError:
                    raise
                except (ValueError, TypeError) as exc:
                    raise SchemaValidationError([{"loc": (), "msg": str(exc), "type": "value_error"}]) from exc
                if not isinstance(data, dict):
                    raise SchemaValidationError([{"loc": (), "msg": "Model before-validator must return a dict", "type": "model_type"}])

        f_vals = cls.__hutao_field_validators__
        if f_vals:
            has_before = any(mode == "before" for items in f_vals.values() for mode, _ in items)
            if has_before:
                data = dict(data)
                for fname, items in f_vals.items():
                    info = cls.__hutao_fields__.get(fname, (None, None))[1]
                    key = (info.alias or fname) if info else fname
                    target_key = key if key in data else (fname if fname in data else None)
                    if target_key is not None:
                        val = data[target_key]
                        for mode, fn in items:
                            if mode == "before":
                                try:
                                    val = fn(cls, val)
                                except (ValueError, TypeError) as exc:
                                    raise SchemaValidationError([{"loc": (target_key,), "msg": str(exc), "type": "value_error"}]) from exc
                        data[target_key] = val

        rust_v = cls.__hutao_rust_validator__
        if rust_v is not None:
            validated, raw_errs = rust_v.validate_dict(data)
            if raw_errs:
                raise SchemaValidationError(_format_rust_errors(raw_errs))
            values = validated
        else:
            values = cls._py_validate_dict(data)

        if f_vals:
            errors: list[dict[str, Any]] = []
            for fname, items in f_vals.items():
                if fname not in values:
                    continue
                val = values[fname]
                for mode, fn in items:
                    if mode == "after":
                        try:
                            val = fn(cls, val)
                        except SchemaValidationError as exc:
                            errors.extend(exc._errors)
                        except (ValueError, TypeError) as exc:
                            errors.append({"loc": (fname,), "msg": str(exc), "type": "value_error"})
                values[fname] = val
            if errors:
                raise SchemaValidationError(errors)

        self.__dict__.update(values)
        for fn in cls.__hutao_model_validators__["after"]:
            try:
                fn(self)
            except SchemaValidationError:
                raise
            except (ValueError, TypeError) as exc:
                raise SchemaValidationError([{"loc": (), "msg": str(exc), "type": "value_error"}]) from exc

    def __setattr__(self, name: str, value: Any):
        if self.__hutao_config__.get("frozen"):
            raise TypeError(f"{type(self).__name__} is frozen and immutable")
        object.__setattr__(self, name, value)

    @classmethod
    def _py_validate_dict(cls, data: dict[str, Any]) -> dict[str, Any]:
        errors: list[dict[str, Any]] = []
        values: dict[str, Any] = {}
        extra_mode = cls.__hutao_config__.get("extra", "ignore")
        strip_ws = bool(cls.__hutao_config__.get("str_strip_whitespace", False))
        known = set()
        for name, (_, info) in cls.__hutao_fields__.items():
            known.add(name)
            if info.alias:
                known.add(info.alias)
        if extra_mode == "forbid":
            for k in data:
                if k not in known:
                    errors.append({"loc": (k,), "msg": "Extra inputs are not permitted", "type": "extra_forbidden"})
        elif extra_mode == "allow":
            for k, v in data.items():
                if k not in known:
                    values[k] = v

        for name, (annotation, info) in cls.__hutao_fields__.items():
            key = info.alias or name
            if key in data:
                raw = data[key]
            elif name in data:
                raw = data[name]
            elif info.default is not _MISSING:
                raw = info.default
            elif info.default_factory is not _MISSING:
                raw = info.default_factory()
            else:
                errors.append({"loc": (key,), "msg": "Field required", "type": "missing"})
                continue
            if strip_ws and isinstance(raw, str):
                raw = raw.strip()
            try:
                plan = cls.__hutao_model_plans__.get(name)
                if plan is None:
                    coerced = _coerce(raw, annotation, (key,), info)
                else:
                    coerced = plan.validate(raw, (key,))
                    _check_constraints(coerced, (key,), info)
            except SchemaValidationError as exc:
                errors.extend(exc._errors)
            else:
                values[name] = coerced
        if errors:
            raise SchemaValidationError(errors)
        return values

    def model_dump(self, *, by_alias: bool = False, exclude_none: bool = False) -> dict[str, Any]:
        out = {}
        for name, (_, info) in self.__hutao_fields__.items():
            val = getattr(self, name)
            if exclude_none and val is None:
                continue
            key = (info.alias or name) if by_alias else name
            out[key] = _dump(val)
        if self.__hutao_config__.get("extra") == "allow":
            for k, v in self.__dict__.items():
                if k not in self.__hutao_fields__:
                    if exclude_none and v is None:
                        continue
                    out[k] = _dump(v)
        return out

    def model_dump_json(self, *, by_alias: bool = False, exclude_none: bool = False) -> str:
        dumped = self.model_dump(by_alias=by_alias, exclude_none=exclude_none)
        if _RUST_JSON_DUMPS is not None:
            return _RUST_JSON_DUMPS(dumped, json_default).decode("utf-8")
        return _JSON_DUMPS(dumped)

    def model_copy(self, *, update: dict[str, Any] | None = None):
        data = self.model_dump()
        if update:
            data.update(update)
        return type(self)(**data)

    @classmethod
    def model_validate(cls, data: Any):
        if isinstance(data, cls):
            return data
        if isinstance(data, dict):
            if (
                cls.__hutao_rust_validator__ is not None
                and not cls.__hutao_field_validators__
                and not cls.__hutao_model_validators__["before"]
                and not cls.__hutao_model_validators__["after"]
            ):
                validated, raw_errs = cls.__hutao_rust_validator__.validate_dict(data)
                if raw_errs:
                    raise SchemaValidationError(_format_rust_errors(raw_errs))
                inst = object.__new__(cls)
                inst.__dict__.update(validated)
                return inst
            return cls(**data)
        if _is_dataclass(data) and not isinstance(data, type):
            return cls(**{f.name: getattr(data, f.name) for f in _dc_fields(data)})
        if isinstance(data, Model):
            return cls(**data.model_dump())
        raise SchemaValidationError([{"loc": (), "msg": "Input should be a valid object", "type": "model_type"}])

    @classmethod
    def model_validate_json(cls, raw: bytes | str):
        if (
            cls.__hutao_rust_validator__ is not None
            and not cls.__hutao_field_validators__
            and not cls.__hutao_model_validators__["before"]
            and not cls.__hutao_model_validators__["after"]
        ):
            validated, raw_errs = cls.__hutao_rust_validator__.validate_json(raw)
            if raw_errs:
                raise SchemaValidationError(_format_rust_errors(raw_errs))
            inst = object.__new__(cls)
            inst.__dict__.update(validated)
            return inst
        try:
            parsed = _RUST_JSON_LOADS(raw) if _RUST_JSON_LOADS is not None else json.loads(raw)
        except ValueError as exc:
            raise SchemaValidationError([{"loc": (), "msg": f"Invalid JSON: {exc}", "type": "json_invalid"}]) from exc
        return cls.model_validate(parsed)

    @classmethod
    def model_json_schema(cls) -> dict[str, Any]:
        from ._schema_json import _schema_for
        return _schema_for(cls, {}, "")

    def __repr__(self) -> str:
        items = ", ".join(f"{k}={getattr(self, k)!r}" for k in self.__hutao_fields__)
        return f"{type(self).__name__}({items})"

    def __eq__(self, other: object) -> bool:
        return type(self) is type(other) and self.model_dump() == other.model_dump()


BaseModel = Model


class BaseSettings(Model):
    """Zero-dependency settings model loading from environment variables and `.env` (Rust parser)."""

    def __init__(self, _env_file: str | os.PathLike[str] | None = None, **overrides):
        cls = type(self)
        cfg = cls.__hutao_config__
        env_prefix = str(cfg.get("env_prefix", ""))
        case_sensitive = bool(cfg.get("case_sensitive", False))
        env_file = _env_file if _env_file is not None else cfg.get("env_file")

        file_vars: dict[str, str] = {}
        if env_file:
            from .env import parse_dotenv
            p = _PurePath(env_file)
            if p.is_file():
                file_vars = parse_dotenv(p.read_text(encoding="utf-8"))

        merged_env: dict[str, str] = {}
        for k, v in file_vars.items():
            merged_env[k if case_sensitive else k.upper()] = v
        for k, v in os.environ.items():
            merged_env[k if case_sensitive else k.upper()] = v

        data: dict[str, Any] = {}
        for name, (_, info) in cls.__hutao_fields__.items():
            key = info.alias or name
            if key in overrides:
                data[key] = overrides[key]
                continue
            if name in overrides:
                data[name] = overrides[name]
                continue
            lookup = f"{env_prefix}{key}"
            env_key = lookup if case_sensitive else lookup.upper()
            if env_key in merged_env:
                data[key] = merged_env[env_key]
        super().__init__(**data)


def is_native_model(annotation: Any) -> bool:
    annotation, _ = _unwrap_annotated(annotation, None)
    if isinstance(annotation, type):
        if issubclass(annotation, Model):
            return True
        if _is_dataclass(annotation):
            return True
        if hasattr(annotation, "__hutao_validate__"):
            return True
    origin = get_origin(annotation)
    if origin in (dict, set, frozenset, tuple):
        return True
    if origin is list:
        args = get_args(annotation)
        if args:
            inner = args[0]
            if isinstance(inner, type) and inner.__name__ == "UploadFile" and hasattr(inner, "read"):
                return False
        return True
    return False


class NativeAdapter:
    """Zero-dependency TypeAdapter supporting native models, Generic[T], dataclasses, and stdlib types."""

    def __init__(self, annotation: Any, field_info: FieldInfo | None = None):
        self.annotation = annotation
        self.field_info = field_info
        self._plan = _model_plan(annotation, field_info)

    def validate_json(self, raw: bytes | str):
        if not raw:
            raise SchemaValidationError([{"loc": (), "msg": "Missing JSON body", "type": "json_invalid"}])
        if isinstance(self.annotation, type) and issubclass(self.annotation, Model) and self.field_info is None:
            return self.annotation.model_validate_json(raw)
        try:
            parsed = _RUST_JSON_LOADS(raw) if _RUST_JSON_LOADS is not None else json.loads(raw)
        except ValueError as exc:
            raise SchemaValidationError([{"loc": (), "msg": f"Invalid JSON: {exc}", "type": "json_invalid"}]) from exc
        return self.validate_python(parsed)

    def validate_python(self, value: Any):
        if self._plan is not None:
            validated = self._plan.validate(value, ())
            _check_constraints(validated, (), self.field_info)
            return validated
        return _coerce(value, self.annotation, (), self.field_info)

    def dump_python(self, value: Any, *, mode: str = "json", by_alias: bool = False):
        if by_alias and isinstance(value, Model):
            return value.model_dump(by_alias=True)
        return _dump(value)

    def dump_json(self, value: Any, *, by_alias: bool = False) -> bytes:
        target = self.dump_python(value, by_alias=by_alias) if by_alias else value
        if _RUST_JSON_DUMPS is not None:
            return _RUST_JSON_DUMPS(target, json_default)
        return _JSON_DUMPS(_dump(target)).encode("utf-8")

    def json_schema(self, *, ref_template: str = "#/$defs/{model}", mode: str = "validation") -> dict[str, Any]:
        from ._schema_json import _schema_for
        defs: dict[str, Any] = {}
        schema = _schema_for(self.annotation, defs, ref_template, self.field_info)
        if defs:
            schema["$defs"] = defs
        return schema


def _needs_pydantic_adapter(annotation: Any) -> bool:
    pydantic = sys.modules.get("pydantic")
    if pydantic is None:
        return False
    if isinstance(annotation, type) and (
        issubclass(annotation, pydantic.BaseModel)
        or hasattr(annotation, "__get_pydantic_core_schema__")
    ):
        return True
    return any(_needs_pydantic_adapter(arg) for arg in get_args(annotation))


def TypeAdapter(annotation: Any, field_info: FieldInfo | None = None):
    """Zero-dependency TypeAdapter by default; automatically delegates to Pydantic when Pydantic types are used."""
    if field_info is None and _needs_pydantic_adapter(annotation):
        from pydantic import TypeAdapter as _PydanticTypeAdapter
        return _PydanticTypeAdapter(annotation)
    return NativeAdapter(annotation, field_info)
