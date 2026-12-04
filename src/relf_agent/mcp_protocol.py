"""Shared rules for MCP request metadata and declared schemas."""

from .tool_sources import ToolSourceError

PROTOCOL_VERSION = "2026-07-28"


def request_parameters(params, *, client_version, capabilities=None):
    return {
        **params,
        "_meta": {
            **params.get("_meta", {}),
            "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
            "io.modelcontextprotocol/clientInfo": {"name": "relf-agent", "version": client_version},
            "io.modelcontextprotocol/clientCapabilities": capabilities or {},
        },
    }


def require_complete_result(result):
    if result.get("resultType") != "complete":
        raise ToolSourceError("MCP 2026-07-28 requires a complete result")


def require_local_schema_references(schema):
    # A remote catalog cannot grant another network destination to jsonschema.
    # Keep fragment references, including $defs/anchors, within admitted data.
    pending = [schema]
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            for key, item in value.items():
                if key in {"$ref", "$dynamicRef"} and (
                    type(item) is not str or not item.startswith("#")
                ):
                    raise ToolSourceError("MCP tool schemas require local references")
                pending.append(item)
        elif isinstance(value, list):
            pending.extend(value)
