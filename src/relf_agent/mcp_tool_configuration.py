"""Shared policy and entry composition for declared MCP transports."""

from .errors import ValidationError
from .mcp import MCPToolSource
from .mcp_content import MCPContentSource, validate_content_policy
from .tool_sources import DECLARATIVE_POLICY_FIELDS, ToolPolicy, register_tool_source


def policy_bindings(entry, label):
    prefix = entry.get("prefix", "")
    if type(prefix) is not str:
        raise ValidationError(f"{label} prefix requires a string")
    selected = entry["policies"]
    if (
        type(selected) is not dict
        or not 1 <= len(selected) <= 256
        or any(type(name) is not str or not name.strip() for name in selected)
    ):
        raise ValidationError(f"{label} requires one to256 explicitly selected tool policies")
    policies = {}
    for name, fields in selected.items():
        if type(fields) is not dict or set(fields) - DECLARATIVE_POLICY_FIELDS:
            raise ValidationError(f"{label} policies require basic declarative fields")
        try:
            policies[name] = ToolPolicy(**fields)
        except TypeError:
            raise ValidationError(f"{label} tool policy is incomplete") from None
    content = entry.get("content", {})
    if type(content) is not dict or content.keys() - policies.keys():
        raise ValidationError("Select MCP content entries with explicit tool policies")
    for name in content:
        validate_content_policy(policies[name])
    return policies, prefix, content


async def register_entries(registry, wire, policies, prefix, content):
    tools = {name: policy for name, policy in policies.items() if name not in content}
    if tools:
        await register_tool_source(registry, MCPToolSource(wire), policies=tools, prefix=prefix)
    if content:
        await register_tool_source(
            registry,
            MCPContentSource(wire, entries=content),
            policies={name: policies[name] for name in content},
            prefix=prefix,
        )
