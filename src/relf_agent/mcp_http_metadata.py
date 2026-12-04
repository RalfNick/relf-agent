"""Per-request metadata and pinned parameter headers for MCP 2026-07-28."""

import base64
import re

from .errors import ValidationError
from .tool_sources import ToolSourceError

_PARAMETER_HEADER = "Mcp-Param-"
_TOKEN = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_PRIMITIVES = frozenset({"string", "boolean", "integer"})
_SAFE_INTEGER = 2**53 - 1
_OTHER_SCHEMA_MAPS = (
    "$defs",
    "definitions",
    "patternProperties",
    "dependencies",
    "dependentSchemas",
)
_OTHER_SUBSCHEMAS = (
    "additionalItems",
    "additionalProperties",
    "allOf",
    "anyOf",
    "contains",
    "contentSchema",
    "else",
    "if",
    "items",
    "not",
    "oneOf",
    "prefixItems",
    "propertyNames",
    "then",
    "unevaluatedItems",
    "unevaluatedProperties",
)


class InvalidHeaderAnnotation(ValidationError):
    """A catalog entry cannot safely be used by the HTTP binding."""


def protocol_headers_conflict(headers):
    return any(
        name in {"mcp-method", "mcp-name"} or name.startswith(_PARAMETER_HEADER.lower())
        for name in headers
    )


def _header_value(value):
    sentinel = value.startswith("=?base64?") and value.endswith("?=")
    if value == value.strip() and not sentinel and re.fullmatch(r"[\x09\x20-\x7e]*", value):
        return value
    return "=?base64?" + base64.b64encode(value.encode("utf-8")).decode("ascii") + "?="


def method_headers(method, params):
    headers = {"Mcp-Method": method}
    if method in {"tools/call", "resources/read", "prompts/get"}:
        headers["Mcp-Name"] = _header_value(params["uri" if method == "resources/read" else "name"])
    return headers


def _other_subschemas(schema):
    for key in _OTHER_SCHEMA_MAPS:
        if isinstance(mapping := schema.get(key), dict):
            yield from mapping.values()
    for key in _OTHER_SUBSCHEMAS:
        if key in schema:
            value = schema[key]
            if isinstance(value, list):
                yield from value
            else:
                yield value


def header_annotations(schema):
    pending = [((), schema)]
    annotations, seen = [], set()
    while pending:
        path, node = pending.pop()
        if not isinstance(node, dict):
            continue
        if "x-mcp-header" in node:
            name = node["x-mcp-header"]
            declared = node.get("type")
            types = {declared} if isinstance(declared, str) else set()
            if isinstance(declared, list) and all(isinstance(item, str) for item in declared):
                types.update(declared)
            if (
                not path
                or not isinstance(name, str)
                or _TOKEN.fullmatch(name) is None
                or name.lower() in seen
                or not types & _PRIMITIVES
                or not types <= _PRIMITIVES | {"null"}
            ):
                raise InvalidHeaderAnnotation("MCP tool declares an invalid parameter header")
            seen.add(name.lower())
            annotations.append((path, _PARAMETER_HEADER + name, types))
        if isinstance(properties := node.get("properties"), dict):
            pending.extend(
                ((None if path is None else (*path, key)), value)
                for key, value in properties.items()
            )
        pending.extend((None, sub) for sub in _other_subschemas(node))
    return annotations


def tool_parameter_headers(schema, arguments):
    headers = {}
    for path, name, types in header_annotations(schema):
        value = arguments
        for key in path:
            value = value.get(key) if isinstance(value, dict) else None
        if value is None:
            continue
        if "boolean" in types and type(value) is bool:
            headers[name] = "true" if value else "false"
        elif "string" in types and isinstance(value, str):
            headers[name] = _header_value(value)
        elif "integer" in types and (
            type(value) is int or type(value) is float and value.is_integer()
        ):
            if not -_SAFE_INTEGER <= value <= _SAFE_INTEGER:
                raise ToolSourceError("MCP parameter header requires a safe integer")
            headers[name] = str(int(value))
        else:
            raise ToolSourceError("MCP parameter header differs from its pinned Schema")
    return headers
