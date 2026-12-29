"""OpenAPI 3.1 documents emitted by the native router."""

from inspect import Parameter

from .schema import NativeAdapter

_SCALARS = {str: "string", int: "integer", float: "number", bool: "boolean"}
_REF = "#/components/schemas/{model}"
_VALIDATION_SCHEMAS = {
    "ValidationError": {
        "title": "ValidationError", "type": "object", "required": ["loc", "msg", "type"],
        "properties": {
            "loc": {"title": "Location", "type": "array", "items": {"anyOf": [
                {"type": "string"}, {"type": "integer"},
            ]}},
            "msg": {"title": "Message", "type": "string"},
            "type": {"title": "Error Type", "type": "string"},
            "input": {"title": "Input"},
            "ctx": {"title": "Context", "type": "object"},
        },
    },
    "HTTPValidationError": {
        "title": "HTTPValidationError", "type": "object",
        "properties": {"detail": {"title": "Detail", "type": "array",
                                 "items": {"$ref": "#/components/schemas/ValidationError"}}},
    },
}
_PARAMETER_ORDER = {"path": 0, "query": 1, "header": 2, "cookie": 3}


def _pydantic_schemas(operations):
    adapters = {}

    def add(adapter, mode):
        if adapter is not None and not isinstance(adapter, NativeAdapter):
            adapters[id(adapter), mode] = adapter

    for fields, _, _, adapter, *_ in operations.values():
        add(adapter, "serialization")
        for _, source, annotation, _ in fields:
            if source == "body":
                add(annotation[1], "validation")
    if not adapters:
        return {}, {}
    from pydantic import TypeAdapter

    schemas, definitions = TypeAdapter.json_schemas(
        [(key, mode, adapter) for (key, mode), adapter in adapters.items()], ref_template=_REF)
    return schemas, definitions.get("$defs", {})


def _model_schema(adapter, components, prefix, mode, pydantic_schemas):
    cached = pydantic_schemas.get((id(adapter), mode))
    if cached is not None:
        return cached
    schema = adapter.json_schema(ref_template=f"#/components/schemas/{prefix}_{{model}}", mode=mode)
    components.update({f"{prefix}_{name}": definition for name, definition in schema.pop("$defs", {}).items()})
    return schema


def _title(name):
    return name.replace("_", " ").title()


def _named_schema(schema, name):
    return schema if "$ref" in schema else {"title": _title(name), **schema}


def _body_component(components, operation_id, properties, required):
    name = "Body_" + operation_id
    schema = {"title": name, "type": "object", "properties": properties}
    if required:
        schema["required"] = required
    components[name] = schema
    return {"$ref": _REF.format(model=name)}


def build(info, operations, language="zh-CN"):
    success_description, validation_description = (
        ("请求成功", "请求参数校验失败") if language == "zh-CN"
        else ("Successful Response", "Validation Error")
    )
    pydantic_schemas, components = _pydantic_schemas(operations)
    paths, security_schemes = {}, {}
    for index, ((method, path), metadata) in enumerate(operations.items()):
        fields, path_names, status, adapter, streaming, summary, description, tags, extra, security, operation_id = metadata
        operation = {"summary": summary, "operationId": operation_id}
        if description:
            operation["description"] = description
        if tags:
            operation["tags"] = list(tags)
        if security:
            requirements = {}
            for name, scheme, scopes in security:
                security_schemes[name] = scheme
                requirements.setdefault(name, []).extend(scope for scope in scopes if scope not in requirements[name])
            operation["security"] = [requirements]

        parameters, form, bodies = {}, {}, []
        multipart = False
        for name, source, annotation, default in fields:
            if source == "marked":
                binding = annotation
                schema = _named_schema(binding.schema(), binding.alias)
                if binding.description:
                    schema["description"] = binding.description
                if not binding.required and isinstance(binding.default, (str, int, float, bool)):
                    schema["default"] = binding.default
                if binding.source in ("file", "form"):
                    form[binding.alias] = (schema, binding.required)
                    multipart |= binding.source == "file"
                else:
                    parameter = {"name": binding.alias, "in": binding.source,
                                 "required": binding.required, "schema": schema}
                    if binding.description:
                        parameter["description"] = binding.description
                    parameters[binding.source, binding.alias] = parameter
                continue
            if source == "body":
                bodies.append((annotation[1], annotation[2], name, default is Parameter.empty))
            elif source == "raw_body":
                raw_ann, embed = annotation
                schema_adapter = NativeAdapter(dict if raw_ann in (Parameter.empty, object) else raw_ann)
                bodies.append((schema_adapter, embed, name, default is Parameter.empty))
            if source not in ("path", "query"):
                continue
            schema = ({"type": _SCALARS[annotation]} if annotation in _SCALARS
                      else NativeAdapter(annotation).json_schema())
            if default is not Parameter.empty and isinstance(default, (str, int, float, bool)):
                schema["default"] = default
            parameters[source, name] = {
                "name": name, "in": source, "required": source == "path" or default is Parameter.empty,
                "schema": _named_schema(schema, name),
            }
        for name in sorted(path_names):
            parameters.setdefault(("path", name), {
                "name": name, "in": "path", "required": True, "schema": {"type": "string", "title": _title(name)},
            })
        if parameters:
            operation["parameters"] = sorted(parameters.values(), key=lambda item: _PARAMETER_ORDER[item["in"]])

        if bodies:
            if len(bodies) == 1 and not bodies[0][1]:
                body_adapter, _, body_name, required = bodies[0]
                schema = _named_schema(_model_schema(body_adapter, components, f"Input{index}", "validation",
                                                     pydantic_schemas), body_name)
            else:
                properties, required_fields = {}, []
                for position, (body_adapter, _, body_name, is_required) in enumerate(bodies):
                    schema = _model_schema(body_adapter, components, f"Input{index}_{position}", "validation",
                                           pydantic_schemas)
                    properties[body_name] = _named_schema(schema, body_name)
                    if is_required:
                        required_fields.append(body_name)
                schema = _body_component(components, operation_id, properties, required_fields)
                required = bool(required_fields)
            operation["requestBody"] = {"content": {"application/json": {"schema": schema}}}
            if required:
                operation["requestBody"]["required"] = True
        elif form:
            required_fields = [name for name, (_, required) in form.items() if required]
            schema = _body_component(components, operation_id, {name: item[0] for name, item in form.items()},
                                     required_fields)
            media = "multipart/form-data" if multipart else "application/x-www-form-urlencoded"
            operation["requestBody"] = {"content": {media: {"schema": schema}}}
            if required_fields:
                operation["requestBody"]["required"] = True

        successful = {"description": success_description}
        if status not in (204, 205, 304) and method != "HEAD":
            if streaming:
                schema = {"type": "string"}
                if streaming == "application/octet-stream":
                    schema["format"] = "binary"
                successful["content"] = {streaming: {"schema": schema}}
            else:
                schema = (_model_schema(adapter, components, f"Output{index}", "serialization", pydantic_schemas)
                          if adapter is not None else {})
                successful["content"] = {"application/json": {"schema": schema}}
        responses = {str(status): successful}
        for code, definition in extra.items():
            responses[str(code)] = {**responses.get(str(code), {}), **definition}
        if (bodies or form or parameters) and not any(code in responses for code in ("422", "4XX", "default")):
            responses["422"] = {"description": validation_description, "content": {
                "application/json": {"schema": {"$ref": _REF.format(model="HTTPValidationError")}},
            }}
            for name, schema in _VALIDATION_SCHEMAS.items():
                components.setdefault(name, schema)
        operation["responses"] = responses
        paths.setdefault(path, {})[method.lower()] = operation

    schema_info = {key: value for key, value in info.items() if key != "description" or value}
    result = {"openapi": "3.1.0", "info": schema_info, "paths": paths}
    if components or security_schemes:
        result["components"] = {}
        if components:
            result["components"]["schemas"] = components
        if security_schemes:
            result["components"]["securitySchemes"] = security_schemes
    return result


def swagger(title, schema_url, language="zh-CN"):
    from ._docs_ui import render_docs_html

    return render_docs_html(title, schema_url, language)
