"""Compile selected OpenAPI operations to pinned, managed HTTP tool declarations."""

import copy
import re

from .errors import ValidationError
from .http_tool_path import path_input_schema, path_segment, split_path
from .http_tools import validate_deep_object_schema
from .schema_validation import copy_input_schema, is_valid
from .types import canonical

_METHODS = ("get", "put", "post", "delete", "options", "head", "patch", "trace")
_WRITE_METHODS = {"post", "put", "patch", "delete"}
_WRITE_EFFECTS = ("idempotent_write", "unqueryable_write")
_HEADER_KEY_ARGUMENT = "_relf_effect_key"
_SCALARS = ("string", "integer", "number", "boolean")
_TOOL_NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")
_SCHEMA_MAPS = ("properties", "patternProperties", "$defs", "dependentSchemas")
_SCHEMA_LISTS = ("allOf", "anyOf", "oneOf", "prefixItems")
_SCHEMA_CHILDREN = (
    "items",
    "additionalProperties",
    "propertyNames",
    "contains",
    "not",
    "if",
    "then",
    "else",
    "unevaluatedItems",
    "unevaluatedProperties",
)
_SCHEMA_BRANCHES = frozenset(_SCHEMA_MAPS + _SCHEMA_LISTS + _SCHEMA_CHILDREN)


class _Document:
    def __init__(self, document):
        self.document = document
        self.schema_nodes = 0
        self.schema_bytes = 0

    def _charge_schema(self, value):
        self.schema_bytes += len(canonical(value).encode("utf-8"))
        if self.schema_bytes > 1_048_576:
            raise ValidationError("OpenAPI schema expansion exceeds the byte limit")

    def resolve(self, value, kind, ancestry=()):
        while type(value) is dict and "$ref" in value:
            ref = value["$ref"]
            parts = ref.split("/") if type(ref) is str else []
            if (
                set(value) != {"$ref"}
                or len(parts) != 4
                or parts[:3] != ["#", "components", kind]
                or ref in ancestry
                or len(ancestry) >= 32
            ):
                raise ValidationError("OpenAPI requires a bounded local component reference")
            try:
                value = self.document["components"][kind][parts[-1]]
            except (KeyError, TypeError):
                raise ValidationError("OpenAPI component reference cannot be resolved") from None
            ancestry = (*ancestry, ref)
        return value, ancestry

    def schema(self, value, *, ancestry=(), depth=0, writing=False):
        self.schema_nodes += 1
        if self.schema_nodes > 4096 or depth > 32:
            raise ValidationError("OpenAPI schema expansion exceeds the limit")
        value, ancestry = self.resolve(value, "schemas", ancestry)
        if type(value) is bool:
            return value
        if type(value) is not dict:
            raise ValidationError("OpenAPI media and parameter schemas must be declared")
        if {"$id", "$schema", "$dynamicRef", "$recursiveRef"} & value.keys():
            raise ValidationError("OpenAPI schema declares an unsupported reference scope")
        if writing and value.get("readOnly") is True:
            raise ValidationError("OpenAPI request body cannot expose a readOnly field")

        def child(schema):
            return self.schema(schema, ancestry=ancestry, depth=depth + 1, writing=writing)

        self._charge_schema({key: val for key, val in value.items() if key not in _SCHEMA_BRANCHES})
        result = dict(value)
        nullable = result.pop("nullable", False)
        if type(nullable) is not bool or (nullable and type(result.get("type")) is not str):
            raise ValidationError("OpenAPI nullable requires an explicit schema type")
        if nullable:
            result["type"] = [result["type"], "null"]
        for key in _SCHEMA_MAPS:
            if key in result:
                if type(result[key]) is not dict:
                    raise ValidationError("OpenAPI schema expects a child mapping")
                self._charge_schema(sorted(result[key]))
                result[key] = {name: child(schema) for name, schema in result[key].items()}
        for key in _SCHEMA_LISTS:
            if key in result:
                if type(result[key]) is not list:
                    raise ValidationError("OpenAPI schema expects a child list")
                result[key] = [child(schema) for schema in result[key]]
        for key in _SCHEMA_CHILDREN:
            if key in result:
                result[key] = child(result[key])
        return result

    def parameters(self, values):
        if type(values) is not list or len(values) > 128:
            raise ValidationError("OpenAPI parameters require a bounded list")
        result = {}
        for entry in values:
            parameter, _ = self.resolve(entry, "parameters")
            if (
                type(parameter) is not dict
                or type(parameter.get("name")) is not str
                or parameter.get("in") not in ("path", "query", "header")
                or type(parameter.get("required", False)) is not bool
                or "content" in parameter
            ):
                raise ValidationError(
                    "OpenAPI import supports schema-based path, query and selected header parameters"
                )
            location, name = parameter["in"], parameter["name"]
            key = location, name.lower() if location == "header" else name
            if key in result:
                raise ValidationError(f"OpenAPI {location} parameter is declared more than once")
            result[key] = parameter
        return result


def _endpoint(path, values, schemas, exposed):
    segments = split_path(path)
    if {slot for _, slot in segments if slot is not None} != schemas.keys():
        raise ValidationError("OpenAPI path bindings do not match the template")
    if (
        type(values) is not dict
        or values.keys() & exposed
        or (values.keys() | exposed) != schemas.keys()
    ):
        raise ValidationError("OpenAPI path slots require a fixed binding or explicit caller input")
    bound = {}
    for name, value in values.items():
        if not is_valid(value, schemas[name]):
            raise ValidationError("OpenAPI path binding differs from its declared schema")
        bound[name] = path_segment(value)
    return "/" + "/".join(bound.get(slot, literal) for literal, slot in segments)


def _query_schema(parameter, schema):
    style = parameter.get("style", "form")
    if style == "deepObject":
        if (
            parameter.get("explode") is not True
            or parameter.get("allowReserved", False) is not False
        ):
            raise ValidationError("OpenAPI deepObject requires explode=true and encoded values")
        schema.setdefault("additionalProperties", False)
        validate_deep_object_schema(schema)
        minimum = schema.get("minProperties", 0)
        if type(minimum) is int and minimum == 0:
            schema["minProperties"] = 1
        if "description" in parameter and "description" not in schema:
            schema["description"] = parameter["description"]
        return schema
    if (
        style != "form"
        or parameter.get("explode", True) is not True
        or parameter.get("allowReserved", False) is not False
    ):
        raise ValidationError("OpenAPI query parameters require standard form serialization")
    if schema.get("type") == "array":
        items = schema.get("items")
        if type(items) is not dict or items.get("type") not in _SCALARS:
            raise ValidationError("OpenAPI query arrays require scalar items")
        minimum = schema.get("minItems", 0)
        if type(minimum) is int and minimum == 0:
            schema["minItems"] = 1
    elif schema.get("type") not in _SCALARS:
        raise ValidationError("OpenAPI query values require scalar types or scalar arrays")
    if "description" in parameter and "description" not in schema:
        schema["description"] = parameter["description"]
    return schema


def _json_schema(document, value, message, *, writing=False):
    content = value.get("content") if type(value) is dict else None
    media = content.get("application/json") if type(content) is dict else None
    if type(media) is not dict or "schema" not in media:
        raise ValidationError(message)
    return document.schema(media["schema"], writing=writing)


def _write_body(document, operation):
    value, _ = document.resolve(operation.get("requestBody"), "requestBodies")
    schema = _json_schema(
        document, value, "OpenAPI write requires an application/json body schema", writing=True
    )
    if (
        type(schema) is not dict
        or schema.get("type") != "object"
        or schema.keys()
        - {"type", "properties", "required", "additionalProperties", "title", "description"}
        or type(schema.get("additionalProperties", False)) is not bool
    ):
        raise ValidationError(
            "OpenAPI write requires an explicit object body without root composition"
        )
    schema = copy_input_schema(schema, label="OpenAPI request body")
    if not set(schema.get("required", ())) <= schema.get("properties", {}).keys():
        raise ValidationError("OpenAPI write body requires named properties")
    return schema


def _output(document, operation, *, writing):
    responses = operation.get("responses")
    if not writing:
        response = responses.get("200") if type(responses) is dict else None
        value, _ = document.resolve(response, "responses")
        return _json_schema(
            document, value, "OpenAPI GET requires a 200 application/json response schema"
        ), {}
    if type(responses) is not dict:
        raise ValidationError("OpenAPI write requires declared synchronous success responses")
    codes = sorted(
        key for key in responses if type(key) is str and re.fullmatch(r"2(?:[0-9]{2}|[xX]{2})", key)
    )
    if not codes or set(codes) - {"200", "201", "204"} or ("204" in codes and len(codes) != 1):
        raise ValidationError("OpenAPI write requires JSON 200/201 responses or a standalone 204")
    options = {"success_statuses": [int(code) for code in codes]}
    if codes == ["204"]:
        value, _ = document.resolve(responses["204"], "responses")
        if type(value) is not dict or value.get("content", {}) != {}:
            raise ValidationError("OpenAPI write 204 response must have an empty body")
        return {"type": "null"}, {**options, "allow_empty_204": True}
    schemas = [
        _json_schema(
            document,
            document.resolve(responses[code], "responses")[0],
            "OpenAPI write requires a JSON schema for each declared success response",
        )
        for code in codes
    ]
    if len({canonical(schema) for schema in schemas}) != 1:
        raise ValidationError("OpenAPI write JSON success responses must share one schema")
    return schemas[0], options


def _effect_header(selected, effect, properties, exposed, parameters, document):
    if "effect_key_header" not in selected:
        return None
    binding = selected["effect_key_header"]
    if (
        effect != "idempotent_write"
        or "effect_key_argument" in selected
        or type(binding) is not dict
        or binding.keys() != {"name", "format"}
        or type(binding["name"]) is not str
        or binding["format"] not in ("raw", "structured")
        or _HEADER_KEY_ARGUMENT in properties
        or _HEADER_KEY_ARGUMENT in exposed
    ):
        raise ValidationError("OpenAPI effect header requires its own reserved idempotent binding")
    name = binding["name"].lower()
    parameter = parameters.pop(("header", name), None)
    if (
        parameter is None
        or parameter.get("style", "simple") != "simple"
        or parameter.get("explode", False) is not False
        or "allowReserved" in parameter
    ):
        raise ValidationError("OpenAPI effect header requires a declared simple header parameter")
    schema = document.schema(parameter.get("schema"))
    if (
        type(schema) is not dict
        or schema.get("type") != "string"
        or schema.keys() - {"type", "title", "description", "default", "example", "examples"}
    ):
        raise ValidationError("OpenAPI effect header requires an unconstrained string schema")
    return {"name": name, "argument": _HEADER_KEY_ARGUMENT, "format": binding["format"]}


def _tool(document, name, selected, path, item, operation, method, base_url, version, prefix):
    writing = method in _WRITE_METHODS
    if (
        type(selected) is not dict
        or set(selected)
        - {
            "path_arguments",
            "path_inputs",
            "effect",
            "effect_key_argument",
            "effect_key_header",
            "requires_approval",
            "cost",
        }
        or "$ref" in item
    ):
        raise ValidationError("OpenAPI import requires an explicit operation policy and path")
    effect = selected.get("effect")
    effect_key = selected.get("effect_key_argument")
    if writing:
        if effect not in _WRITE_EFFECTS or (
            effect == "idempotent_write"
            and "effect_key_header" not in selected
            and (type(effect_key) is not str or not effect_key)
        ):
            raise ValidationError(
                "OpenAPI write requires an explicit effect and idempotent effect key"
            )
        if method == "delete":
            if "requestBody" in operation or "effect_key_argument" in selected:
                raise ValidationError(
                    "OpenAPI DELETE requires no request body and uses a header for an effect key"
                )
            body = {}
        else:
            body = _write_body(document, operation)
    else:
        if (
            effect != "read_only"
            or "requestBody" in operation
            or {"effect_key_argument", "effect_key_header"} & selected.keys()
        ):
            raise ValidationError(
                "OpenAPI import requires a bodyless GET and explicit read_only policy"
            )
        body = {}
    path_inputs = selected.get("path_inputs", [])
    if (
        type(path_inputs) is not list
        or any(type(name) is not str for name in path_inputs)
        or len(path_inputs) != len(set(path_inputs))
    ):
        raise ValidationError("OpenAPI path_inputs requires unique declared path names")
    exposed = set(path_inputs)
    parameters = {
        **document.parameters(item.get("parameters", [])),
        **document.parameters(operation.get("parameters", [])),
    }
    path_schemas, query_parameters = {}, {}
    properties = body.get("properties", {})
    required = body.get("required", [])
    effect_header = _effect_header(selected, effect, properties, exposed, parameters, document)
    if effect_key is not None and (type(effect_key) is not str or effect_key not in properties):
        raise ValidationError("OpenAPI effect key must name an original body property")
    for (location, key), parameter in sorted(parameters.items()):
        if location == "header":
            raise ValidationError(
                "OpenAPI import only supports the explicitly selected effect header"
            )
        schema = document.schema(parameter.get("schema"))
        if type(schema) is not dict:
            raise ValidationError("OpenAPI parameter requires a typed schema")
        if location == "path":
            if parameter.get("required") is not True or schema.get("type") not in _SCALARS:
                raise ValidationError("OpenAPI path parameters require a scalar required schema")
            if key in exposed and parameter.get("style", "simple") != "simple":
                raise ValidationError(
                    "Exposed OpenAPI path parameters require simple serialization"
                )
            path_schemas[key] = copy_input_schema(schema, label="OpenAPI path argument")
        else:
            if (
                key in properties
                or key in exposed
                or (effect_header is not None and key == effect_header["argument"])
            ):
                raise ValidationError(
                    "OpenAPI query, path, body and effect arguments must be distinct"
                )
            properties[key] = _query_schema(parameter, schema)
            query_parameters[key] = (
                {"name": key, "style": "deepObject"}
                if parameter.get("style") == "deepObject"
                else key
            )
            if parameter.get("required", False):
                required.append(key)
    endpoint = _endpoint(path, selected.get("path_arguments", {}), path_schemas, exposed)
    if properties.keys() & exposed:
        raise ValidationError("OpenAPI path inputs and other arguments must have distinct names")
    for key in sorted(exposed):
        properties[key] = path_input_schema(path_schemas[key])
        required.append(key)
    if effect_header is not None:
        effect_key = effect_header["argument"]
        properties[effect_key] = {"type": "string"}
        required.append(effect_key)
    output_schema, response_options = _output(document, operation, writing=writing)
    return {
        "descriptor": {
            "name": name,
            "description": operation.get("summary") or operation.get("description") or name,
            "input_schema": {
                "type": "object",
                "properties": properties,
                "required": required,
                "additionalProperties": False,
                **{key: body[key] for key in ("title", "description") if key in body},
            },
            "output_schema": output_schema,
        },
        "url": base_url.rstrip("/") + endpoint,
        "version": version,
        "method": method.upper(),
        **({"query_parameters": query_parameters} if query_parameters or not writing else {}),
        **({"path_parameters": {key: key for key in sorted(exposed)}} if exposed else {}),
        **({"effect_key_header": effect_header} if effect_header is not None else {}),
        **response_options,
        "prefix": prefix,
        "policy": {
            "version": version,
            "effect": effect,
            "requires_approval": selected.get("requires_approval", True),
            **({"effect_key_argument": effect_key} if effect_key is not None else {}),
            **({"cost": selected["cost"]} if "cost" in selected else {}),
        },
    }


def compile_openapi_http(document, *, base_url, operations, version, prefix="", headers=None):
    """Return the built-in http-json configuration for explicitly selected operations."""
    from .http_tool_factories import validate

    if (
        type(document) is not dict
        or type(document.get("paths")) is not dict
        or type(document.get("openapi")) is not str
        or not re.fullmatch(r"3\.[01]\.\d+", document["openapi"])
        or type(base_url) is not str
        or type(prefix) is not str
        or type(operations) is not dict
        or not 1 <= len(operations) <= 64
        or any(
            type(name) is not str or not _TOOL_NAME.fullmatch(prefix + name) for name in operations
        )
    ):
        raise ValidationError(
            "OpenAPI import requires a 3.0/3.1 document and selected HTTP operations"
        )
    try:
        length = len(canonical(document).encode("utf-8"))
    except (UnicodeError, RecursionError):
        raise ValidationError("OpenAPI document requires bounded UTF-8 JSON") from None
    if length > 1_048_576:
        raise ValidationError("OpenAPI document exceeds the byte limit")

    matches = {}
    for path, item in document["paths"].items():
        if type(path) is not str or type(item) is not dict:
            raise ValidationError("OpenAPI paths require named path objects")
        for method in _METHODS:
            operation = item.get(method)
            name = operation.get("operationId") if type(operation) is dict else None
            if type(name) is str and name in operations:
                if name in matches or (method != "get" and method not in _WRITE_METHODS):
                    raise ValidationError(
                        "OpenAPI selection requires unique supported operation IDs"
                    )
                matches[name] = path, item, operation, method
    if matches.keys() != operations.keys():
        raise ValidationError("OpenAPI document does not define every selected operation")
    source = _Document(document)
    tools = [
        _tool(source, name, operations[name], *matches[name], base_url, version, prefix)
        for name in sorted(operations)
    ]
    if headers is not None:
        for tool in tools:
            tool["headers"] = headers
    result = {"tools": tools}
    validate(result)
    return copy.deepcopy(result)


def openapi_http_config(config):
    required = {"document", "base_url", "operations", "version"}
    if (
        type(config) is not dict
        or not required <= config.keys()
        or config.keys()
        - required
        - {
            "prefix",
            "headers",
        }
    ):
        raise ValidationError(
            "OpenAPI declaration requires document, base_url, operations and version"
        )
    return compile_openapi_http(**config)


async def _build(config, context):
    from .http_tool_factories import build

    return await build(openapi_http_config(config), context)


def _validate(config):
    openapi_http_config(config)


def register_openapi_http_tools(registry):
    registry.register_async("tools", "openapi-http", _build, validator=_validate)
