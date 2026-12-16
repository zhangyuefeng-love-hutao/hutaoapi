"""Lazy-loaded OpenAPI 3.1 JSON Schema generation for HutaoAPI native models and Python types."""

from dataclasses import MISSING as _DC_MISSING, fields as _dc_fields, is_dataclass as _is_dataclass
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
import re
import sys
from types import UnionType
from typing import Annotated, Any, Literal, Union, get_args, get_origin, get_type_hints
from uuid import UUID

from ._schema_coerce import FieldInfo, _MISSING, _is_pydantic_model, _unwrap_annotated

_SAFE_DEF_NAME = re.compile(r"[^A-Za-z0-9._-]+")


def _schema_def_name(model_cls: type) -> str:
    raw = model_cls.__name__
    if "[" in raw:
        return _SAFE_DEF_NAME.sub("_", raw).strip("_")
    return raw


def _tagged_union(annotation, discriminator):
    if not isinstance(discriminator, str) or not discriminator or get_origin(annotation) not in (Union, UnionType):
        raise TypeError("Field(discriminator=...) requires a union of native models")
    cases = {}
    for member in get_args(annotation):
        if not isinstance(member, type) or not hasattr(member, "__hutao_fields__"):
            raise TypeError("A discriminated union requires native model variants")
        fields = member.__hutao_fields__
        for name, (tag_annotation, info) in fields.items():
            if (info.alias or name) == discriminator:
                break
        else:
            raise TypeError(f"{member.__name__} requires a {discriminator!r} field")
        if get_origin(tag_annotation) is not Literal:
            raise TypeError("Discriminator values must be declared as Literal strings")
        for tag in get_args(tag_annotation):
            if type(tag) is not str or tag in cases:
                raise TypeError("Discriminator values must be distinct Literal strings")
            cases[tag] = member
    return cases


def _schema_for(annotation: Any, defs: dict[str, Any], ref_template: str, info: FieldInfo | None = None) -> dict[str, Any]:
    annotation, info = _unwrap_annotated(annotation, info)
    if annotation is Any or annotation is object:
        schema: dict[str, Any] = {}
    elif annotation is str:
        schema = {"type": "string"}
    elif annotation is int:
        schema = {"type": "integer"}
    elif annotation is float:
        schema = {"type": "number"}
    elif annotation is bool:
        schema = {"type": "boolean"}
    elif isinstance(annotation, type) and issubclass(annotation, Enum):
        schema = {"enum": [member.value for member in annotation]}
    elif annotation is UUID:
        schema = {"type": "string", "format": "uuid"}
    elif annotation is datetime:
        schema = {"type": "string", "format": "date-time"}
    elif annotation is date:
        schema = {"type": "string", "format": "date"}
    elif annotation is time:
        schema = {"type": "string", "format": "time"}
    elif annotation is Decimal:
        schema = {"type": "number"}
    else:
        origin = get_origin(annotation)
        args = get_args(annotation)
        if info is not None and info.discriminator is not None:
            tag = info.discriminator
            cases = _tagged_union(annotation, tag)
            schema = {
                "oneOf": [_schema_for(case, defs, ref_template) for case in dict.fromkeys(cases.values())],
                "discriminator": {"propertyName": tag},
            }
            if ref_template:
                schema["discriminator"]["mapping"] = {
                    value: ref_template.format(model=_schema_def_name(case)) for value, case in cases.items()
                }
        elif origin in (Union, UnionType):
            members = [m for m in args if m is not type(None)]
            if len(members) == 1 and type(None) in args:
                schema = {"anyOf": [_schema_for(members[0], defs, ref_template), {"type": "null"}]}
            else:
                schema = {"anyOf": [_schema_for(m, defs, ref_template) for m in args]}
        elif origin is Literal:
            schema = {"enum": list(args)}
        elif annotation is list or origin is list:
            schema = {"type": "array", "items": _schema_for(args[0], defs, ref_template) if args else {}}
        elif annotation in (set, frozenset) or origin in (set, frozenset):
            schema = {"type": "array", "uniqueItems": True, "items": _schema_for(args[0], defs, ref_template) if args else {}}
        elif annotation is tuple or origin is tuple:
            if len(args) == 2 and args[1] is Ellipsis:
                schema = {"type": "array", "items": _schema_for(args[0], defs, ref_template)}
            elif args:
                schema = {
                    "type": "array",
                    "prefixItems": [_schema_for(a, defs, ref_template) for a in args],
                    "minItems": len(args),
                    "maxItems": len(args),
                }
            else:
                schema = {"type": "array"}
        elif annotation is dict or origin is dict:
            schema = {"type": "object"}
            if len(args) == 2:
                schema["additionalProperties"] = _schema_for(args[1], defs, ref_template)
        elif isinstance(annotation, type) and hasattr(annotation, "__hutao_fields__"):
            def_name = _schema_def_name(annotation)
            if ref_template and def_name in defs:
                schema = {"$ref": ref_template.format(model=def_name)}
            else:
                props, req = {}, []
                if ref_template:
                    defs[def_name] = {}
                for fname, (fann, finfo) in annotation.__hutao_fields__.items():
                    key = finfo.alias or fname
                    props[key] = _schema_for(fann, defs, ref_template, finfo)
                    if finfo.default is _MISSING and finfo.default_factory is _MISSING:
                        req.append(key)
                obj: dict[str, Any] = {"title": annotation.__name__, "type": "object", "properties": props}
                if req:
                    obj["required"] = req
                if ref_template:
                    defs[def_name] = obj
                    schema = {"$ref": ref_template.format(model=def_name)}
                else:
                    schema = obj
        elif _is_pydantic_model(annotation):
            sub = annotation.model_json_schema(ref_template=ref_template) if ref_template else annotation.model_json_schema()
            sub_defs = sub.pop("$defs", None)
            if sub_defs and ref_template:
                defs.update(sub_defs)
            if ref_template:
                def_name = _schema_def_name(annotation)
                defs[def_name] = sub
                schema = {"$ref": ref_template.format(model=def_name)}
            else:
                schema = sub
        elif isinstance(annotation, type) and _is_dataclass(annotation):
            try:
                hints = get_type_hints(annotation)
            except Exception:
                hints = getattr(annotation, "__annotations__", {})
            props, req = {}, []
            for f in _dc_fields(annotation):
                props[f.name] = _schema_for(hints.get(f.name, Any), defs, ref_template)
                if f.default is _DC_MISSING and f.default_factory is _DC_MISSING:
                    req.append(f.name)
                elif isinstance(f.default, (str, int, float, bool)):
                    props[f.name]["default"] = f.default
            obj = {"title": annotation.__name__, "type": "object", "properties": props}
            if req:
                obj["required"] = req
            if ref_template:
                defs[annotation.__name__] = obj
                schema = {"$ref": ref_template.format(model=annotation.__name__)}
            else:
                schema = obj
        else:
            schema = {}

    if info is not None:
        if info.description:
            schema["description"] = info.description
        if info.default is not _MISSING and isinstance(info.default, (str, int, float, bool)):
            schema["default"] = info.default
        if info.ge is not None:
            schema["minimum"] = info.ge
        if info.gt is not None:
            schema["exclusiveMinimum"] = info.gt
        if info.le is not None:
            schema["maximum"] = info.le
        if info.lt is not None:
            schema["exclusiveMaximum"] = info.lt
        if info.min_length is not None:
            schema["minLength" if schema.get("type") == "string" else "minItems"] = info.min_length
        if info.max_length is not None:
            schema["maxLength" if schema.get("type") == "string" else "maxItems"] = info.max_length
        if info.pattern is not None:
            schema["pattern"] = info.pattern.pattern
        if info.examples is not None:
            schema["examples"] = info.examples
    return schema
