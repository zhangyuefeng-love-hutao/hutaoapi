"""Type coercion, constraints, Generic[T] substitution, and serialization helpers for HutaoAPI models."""

from dataclasses import MISSING as _DC_MISSING, fields as _dc_fields, is_dataclass as _is_dataclass
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from pathlib import Path as _PurePath
import re
import sys
from types import UnionType
from typing import Annotated, Any, Literal, TypeVar, Union, get_args, get_origin, get_type_hints
from uuid import UUID

_MISSING = object()
_BOOL_STR = {
    "true": True, "1": True, "yes": True, "on": True,
    "false": False, "0": False, "no": False, "off": False,
}


def ConfigDict(**kwargs: Any) -> dict[str, Any]:
    """Pydantic-v2 compatible model configuration dictionary helper."""
    return dict(kwargs)


def field_validator(*fields: str, mode: str = "after"):
    """Register a field validator method on a `Model` / `BaseModel` subclass."""
    if not fields:
        raise TypeError("field_validator requires at least one field name")
    if mode not in ("before", "after"):
        raise ValueError("field_validator mode must be 'before' or 'after'")

    def decorate(fn):
        raw = fn.__func__ if isinstance(fn, classmethod) else fn
        raw.__hutao_field_validator__ = (tuple(fields), mode)
        return raw

    return decorate


def model_validator(*, mode: str = "after"):
    """Register a model-level validator method on a `Model` / `BaseModel` subclass."""
    if mode not in ("before", "after"):
        raise ValueError("model_validator mode must be 'before' or 'after'")

    def decorate(fn):
        raw = fn.__func__ if isinstance(fn, classmethod) else fn
        raw.__hutao_model_validator__ = mode
        return raw

    return decorate


class SchemaValidationError(Exception):
    """Structured validation error compatible with FastAPI/Pydantic 422 responses."""

    def __init__(self, errors: list[dict[str, Any]]):
        self._errors = errors
        super().__init__(f"{len(errors)} validation error(s)")

    def errors(self, *, include_url=False, include_context=False, include_input=False):
        return [dict(item) for item in self._errors]


class FieldInfo:
    __slots__ = (
        "default", "default_factory", "alias", "description", "ge", "gt", "le", "lt",
        "min_length", "max_length", "pattern", "examples", "discriminator",
    )

    def __init__(
        self, default=_MISSING, *, default_factory=_MISSING, alias=None, description=None,
        ge=None, gt=None, le=None, lt=None, min_length=None, max_length=None, pattern=None,
        examples=None, discriminator=None,
    ):
        if default is not _MISSING and default_factory is not _MISSING:
            raise TypeError("Cannot specify both default and default_factory")
        self.default = default
        self.default_factory = default_factory
        self.alias = alias
        self.description = description
        self.ge = ge
        self.gt = gt
        self.le = le
        self.lt = lt
        self.min_length = min_length
        self.max_length = max_length
        self.pattern = re.compile(pattern) if isinstance(pattern, str) else pattern
        self.examples = examples
        self.discriminator = discriminator


def Field(
    default=_MISSING, *, default_factory=_MISSING, alias: str | None = None,
    description: str | None = None, ge: int | float | None = None, gt: int | float | None = None,
    le: int | float | None = None, lt: int | float | None = None,
    min_length: int | None = None, max_length: int | None = None,
    pattern: str | None = None, examples: list[Any] | None = None, discriminator: str | None = None,
) -> Any:
    """Declare field constraints, alias, default factory, and OpenAPI metadata."""
    return FieldInfo(
        _MISSING if default is ... else default,
        default_factory=default_factory, alias=alias, description=description,
        ge=ge, gt=gt, le=le, lt=lt, min_length=min_length, max_length=max_length,
        pattern=pattern, examples=examples, discriminator=discriminator,
    )


def _substitute_typevars(annotation: Any, mapping: dict[TypeVar, Any]) -> Any:
    """Recursively substitute TypeVar instances in generic annotations."""
    if not mapping:
        return annotation
    if isinstance(annotation, TypeVar):
        return mapping.get(annotation, annotation)
    origin = get_origin(annotation)
    if origin is None:
        # Parameterized Generic Model subclass nested inside another Generic Model
        generic_origin = getattr(annotation, "__hutao_generic_origin__", None)
        generic_args = getattr(annotation, "__hutao_generic_args__", None)
        if generic_origin is not None and generic_args is not None:
            new_args = tuple(_substitute_typevars(a, mapping) for a in generic_args)
            if new_args != generic_args:
                return generic_origin[new_args if len(new_args) > 1 else new_args[0]]
        return annotation
    args = get_args(annotation)
    if not args:
        return annotation
    if origin is Annotated:
        base = _substitute_typevars(args[0], mapping)
        return Annotated[(base, *args[1:])]
    new_args = tuple(_substitute_typevars(a, mapping) for a in args)
    if new_args == args:
        return annotation
    if origin is UnionType:
        result = new_args[0]
        for item in new_args[1:]:
            result = result | item
        return result
    if origin is Union:
        return Union[new_args]
    if origin is Literal:
        return annotation
    try:
        return origin[new_args if len(new_args) > 1 else new_args[0]]
    except TypeError:
        return annotation


def _unwrap_annotated(annotation: Any, info: FieldInfo | None) -> tuple[Any, FieldInfo | None]:
    if get_origin(annotation) is Annotated:
        args = get_args(annotation)
        base = args[0]
        meta_info = next((m for m in args[1:] if isinstance(m, FieldInfo)), None)
        return base, info or meta_info
    return annotation, info


def _is_pydantic_model(annotation: Any) -> bool:
    pydantic = sys.modules.get("pydantic")
    return pydantic is not None and isinstance(annotation, type) and issubclass(annotation, pydantic.BaseModel)


def _dump(value: Any):
    if hasattr(value, "__hutao_fields__") and hasattr(value, "model_dump"):
        return value.model_dump()
    pydantic = sys.modules.get("pydantic")
    if pydantic is not None and isinstance(value, pydantic.BaseModel):
        return value.model_dump(mode="json")
    if _is_dataclass(value) and not isinstance(value, type):
        return {f.name: _dump(getattr(value, f.name)) for f in _dc_fields(value)}
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, _PurePath):
        return str(value)
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_dump(item) for item in value]
    if isinstance(value, dict):
        return {k: _dump(v) for k, v in value.items()}
    if hasattr(value, "_sa_instance_state") and hasattr(value, "__dict__"):
        return {k: _dump(v) for k, v in value.__dict__.items() if not k.startswith("_sa_")}
    return value


def json_default(obj: Any):
    if hasattr(obj, "__hutao_fields__") and hasattr(obj, "model_dump"):
        return obj.model_dump()
    pydantic = sys.modules.get("pydantic")
    if pydantic is not None and isinstance(obj, pydantic.BaseModel):
        return obj.model_dump(mode="json")
    if _is_dataclass(obj) and not isinstance(obj, type):
        return {f.name: _dump(getattr(obj, f.name)) for f in _dc_fields(obj)}
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, (datetime, date, time)):
        return obj.isoformat()
    if isinstance(obj, UUID):
        return str(obj)
    if isinstance(obj, Decimal):
        return float(obj)
    if isinstance(obj, _PurePath):
        return str(obj)
    if isinstance(obj, (set, frozenset)):
        return [_dump(item) for item in obj]
    if hasattr(obj, "_sa_instance_state") and hasattr(obj, "__dict__"):
        return {k: _dump(v) for k, v in obj.__dict__.items() if not k.startswith("_sa_")}
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def _check_constraints(value: Any, loc: tuple, info: FieldInfo | None):
    if info is None or value is None:
        return
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        if info.ge is not None and value < info.ge:
            raise SchemaValidationError([{"loc": loc, "msg": f"Input should be >= {info.ge}", "type": "greater_than_equal"}])
        if info.gt is not None and value <= info.gt:
            raise SchemaValidationError([{"loc": loc, "msg": f"Input should be > {info.gt}", "type": "greater_than"}])
        if info.le is not None and value > info.le:
            raise SchemaValidationError([{"loc": loc, "msg": f"Input should be <= {info.le}", "type": "less_than_equal"}])
        if info.lt is not None and value >= info.lt:
            raise SchemaValidationError([{"loc": loc, "msg": f"Input should be < {info.lt}", "type": "less_than"}])
    if isinstance(value, (str, list, dict, set, frozenset, tuple)):
        if info.min_length is not None and len(value) < info.min_length:
            raise SchemaValidationError([{"loc": loc, "msg": f"Length should be >= {info.min_length}", "type": "too_short"}])
        if info.max_length is not None and len(value) > info.max_length:
            raise SchemaValidationError([{"loc": loc, "msg": f"Length should be <= {info.max_length}", "type": "too_long"}])
    if isinstance(value, str) and info.pattern is not None and not info.pattern.search(value):
        raise SchemaValidationError([{"loc": loc, "msg": f"String should match pattern {info.pattern.pattern!r}", "type": "string_pattern_mismatch"}])


def _coerce_dataclass(cls, raw: Any, loc: tuple):
    if isinstance(raw, cls):
        return raw
    if not isinstance(raw, dict):
        raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid object", "type": "dataclass_type"}])
    try:
        hints = get_type_hints(cls)
    except Exception:
        hints = getattr(cls, "__annotations__", {})
    kwargs, errors = {}, []
    for f in _dc_fields(cls):
        if f.name in raw:
            val = raw[f.name]
        elif f.default is not _DC_MISSING:
            val = f.default
        elif f.default_factory is not _DC_MISSING:
            val = f.default_factory()
        else:
            errors.append({"loc": (*loc, f.name), "msg": "Field required", "type": "missing"})
            continue
        try:
            kwargs[f.name] = _coerce(val, hints.get(f.name, Any), (*loc, f.name), None)
        except SchemaValidationError as exc:
            errors.extend(exc._errors)
    if errors:
        raise SchemaValidationError(errors)
    return cls(**kwargs)


def _coerce(value: Any, annotation: Any, loc: tuple, info: FieldInfo | None = None):
    annotation, info = _unwrap_annotated(annotation, info)
    if annotation is Any or annotation is object or isinstance(annotation, TypeVar):
        _check_constraints(value, loc, info)
        return value
    origin = get_origin(annotation)
    args = get_args(annotation)

    if origin in (Union, UnionType):
        if value is None and type(None) in args:
            return None
        last_err = None
        for member in args:
            if member is type(None):
                continue
            try:
                return _coerce(value, member, loc, info)
            except SchemaValidationError as exc:
                last_err = exc
        raise last_err or SchemaValidationError([{"loc": loc, "msg": "Invalid union value", "type": "union_tag_invalid"}])

    if origin is Literal:
        if value in args:
            return value
        raise SchemaValidationError([{"loc": loc, "msg": f"Input should be one of {list(args)!r}", "type": "literal_error"}])

    if annotation is bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, str) and value.lower() in _BOOL_STR:
            return _BOOL_STR[value.lower()]
        if isinstance(value, int) and value in (0, 1):
            return bool(value)
        raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid boolean", "type": "bool_parsing"}])

    if annotation is int:
        if isinstance(value, bool):
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid integer", "type": "int_type"}])
        try:
            coerced = value if type(value) is int else int(value)
        except (TypeError, ValueError) as exc:
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid integer", "type": "int_parsing"}]) from exc
        _check_constraints(coerced, loc, info)
        return coerced

    if annotation is float:
        if isinstance(value, bool):
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid number", "type": "float_type"}])
        try:
            coerced = float(value)
        except (TypeError, ValueError) as exc:
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid number", "type": "float_parsing"}]) from exc
        _check_constraints(coerced, loc, info)
        return coerced

    if annotation is str:
        if not isinstance(value, str):
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid string", "type": "string_type"}])
        _check_constraints(value, loc, info)
        return value

    if isinstance(annotation, type) and issubclass(annotation, Enum):
        if isinstance(value, annotation):
            return value
        try:
            return annotation(value)
        except ValueError:
            if issubclass(annotation, int) and isinstance(value, str):
                try:
                    return annotation(int(value))
                except ValueError:
                    pass
            allowed = [member.value for member in annotation]
            raise SchemaValidationError([{"loc": loc, "msg": f"Input should be one of {allowed!r}", "type": "enum"}]) from None

    if annotation is UUID:
        if isinstance(value, UUID):
            return value
        try:
            return UUID(str(value))
        except (TypeError, ValueError) as exc:
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid UUID", "type": "uuid_parsing"}]) from exc

    if annotation is datetime:
        if isinstance(value, datetime):
            return value
        try:
            return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError as exc:
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid datetime", "type": "datetime_parsing"}]) from exc

    if annotation is date:
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        try:
            return date.fromisoformat(str(value))
        except ValueError as exc:
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid date", "type": "date_parsing"}]) from exc

    if annotation is time:
        if isinstance(value, time):
            return value
        try:
            return time.fromisoformat(str(value))
        except ValueError as exc:
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid time", "type": "time_parsing"}]) from exc

    if annotation is Decimal:
        if isinstance(value, Decimal):
            _check_constraints(value, loc, info)
            return value
        try:
            coerced = Decimal(str(value))
        except Exception as exc:
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid decimal", "type": "decimal_parsing"}]) from exc
        _check_constraints(coerced, loc, info)
        return coerced

    if annotation is list or origin is list:
        if not isinstance(value, (list, tuple)):
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid list", "type": "list_type"}])
        item_type = args[0] if args else Any
        out, errors = [], []
        for idx, item in enumerate(value):
            try:
                out.append(_coerce(item, item_type, (*loc, idx), None))
            except SchemaValidationError as exc:
                errors.extend(exc._errors)
        if errors:
            raise SchemaValidationError(errors)
        _check_constraints(out, loc, info)
        return out

    if annotation in (set, frozenset) or origin in (set, frozenset):
        if not isinstance(value, (list, tuple, set, frozenset)):
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid set", "type": "set_type"}])
        item_type = args[0] if args else Any
        out_items, errors = [], []
        for idx, item in enumerate(value):
            try:
                out_items.append(_coerce(item, item_type, (*loc, idx), None))
            except SchemaValidationError as exc:
                errors.extend(exc._errors)
        if errors:
            raise SchemaValidationError(errors)
        result = frozenset(out_items) if (annotation is frozenset or origin is frozenset) else set(out_items)
        _check_constraints(result, loc, info)
        return result

    if annotation is tuple or origin is tuple:
        if not isinstance(value, (list, tuple)):
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid tuple", "type": "tuple_type"}])
        out_t, errors = [], []
        if len(args) == 2 and args[1] is Ellipsis:
            for idx, item in enumerate(value):
                try:
                    out_t.append(_coerce(item, args[0], (*loc, idx), None))
                except SchemaValidationError as exc:
                    errors.extend(exc._errors)
        elif args:
            if len(value) != len(args):
                raise SchemaValidationError([{"loc": loc, "msg": f"Tuple should have exactly {len(args)} item(s)", "type": "too_short" if len(value) < len(args) else "too_long"}])
            for idx, (item, item_type) in enumerate(zip(value, args)):
                try:
                    out_t.append(_coerce(item, item_type, (*loc, idx), None))
                except SchemaValidationError as exc:
                    errors.extend(exc._errors)
        else:
            out_t = list(value)
        if errors:
            raise SchemaValidationError(errors)
        result_t = tuple(out_t)
        _check_constraints(result_t, loc, info)
        return result_t

    if annotation is dict or origin is dict:
        if not isinstance(value, dict):
            raise SchemaValidationError([{"loc": loc, "msg": "Input should be a valid dictionary", "type": "dict_type"}])
        if len(args) == 2:
            k_type, v_type = args
            out_d, errors = {}, []
            for k, v in value.items():
                try:
                    ck = _coerce(k, k_type, (*loc, k), None)
                    cv = _coerce(v, v_type, (*loc, k), None)
                    out_d[ck] = cv
                except SchemaValidationError as exc:
                    errors.extend(exc._errors)
            if errors:
                raise SchemaValidationError(errors)
            _check_constraints(out_d, loc, info)
            return out_d
        _check_constraints(value, loc, info)
        return value

    if isinstance(annotation, type) and hasattr(annotation, "__hutao_fields__"):
        try:
            return annotation.model_validate(value)
        except SchemaValidationError as exc:
            raise SchemaValidationError([
                {**err, "loc": (*loc, *err["loc"])} for err in exc._errors
            ]) from exc

    if _is_pydantic_model(annotation):
        pydantic = sys.modules["pydantic"]
        try:
            return annotation.model_validate(value)
        except pydantic.ValidationError as exc:
            raise SchemaValidationError([
                {"loc": (*loc, *err["loc"]), "msg": err["msg"], "type": err["type"]}
                for err in exc.errors(include_url=False)
            ]) from exc

    if isinstance(annotation, type) and _is_dataclass(annotation):
        return _coerce_dataclass(annotation, value, loc)

    if isinstance(annotation, type) and hasattr(annotation, "__hutao_validate__"):
        try:
            coerced = annotation.__hutao_validate__(value)
        except SchemaValidationError:
            raise
        except (ValueError, TypeError) as exc:
            raise SchemaValidationError([{"loc": loc, "msg": str(exc), "type": "value_error"}]) from exc
        _check_constraints(coerced, loc, info)
        return coerced

    _check_constraints(value, loc, info)
    return value
