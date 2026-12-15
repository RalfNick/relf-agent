"""Declarative MCP stdio assembly with scoped child environment and cleanup."""

import os
import re

from .errors import ValidationError
from .mcp_content import MCPContentSource
from .mcp_stdio import MCPStdioTransport
from .mcp_tool_configuration import policy_bindings, register_entries
from .tools import ToolRegistry

_REQUIRED = {"command", "version", "policies"}
_OPTIONS = {"cwd", "timeout", "protocol_version", "report_progress"}
_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z_0-9]*")


def _entry(value):
    if (
        type(value) is not dict
        or not _REQUIRED <= value.keys()
        or value.keys() - _REQUIRED - _OPTIONS - {"prefix", "content", "env_from"}
    ):
        raise ValidationError("MCP stdio declaration requires fixed command, version and policies")
    cwd = value.get("cwd")
    if "cwd" in value and (type(cwd) is not str or not cwd.strip() or "\x00" in cwd):
        raise ValidationError("MCP stdio declared cwd must be a nonempty text path")
    env_from = value.get("env_from", {})
    if (
        type(env_from) is not dict
        or len(env_from) > 64
        or any(
            type(name) is not str or not _ENV_NAME.fullmatch(name)
            for pair in env_from.items()
            for name in pair
        )
    ):
        raise ValidationError("MCP stdio env_from requires a mapping of environment variable names")
    policies, prefix, content = policy_bindings(value, "MCP stdio")
    options = {name: value[name] for name in _OPTIONS if name in value}
    wire = MCPStdioTransport(value["command"], version=value["version"], **options)
    if content:
        MCPContentSource(wire, entries=content)
    return policies, prefix, options, content, env_from


def validate(config):
    if (
        type(config) is not dict
        or set(config) != {"servers"}
        or type(config["servers"]) is not list
        or not 1 <= len(config["servers"]) <= 32
    ):
        raise ValidationError("MCP stdio config requires one to32 explicit servers")
    names = set()
    for value in config["servers"]:
        policies, prefix, _, _, _ = _entry(value)
        local = {prefix + name for name in policies}
        if names & local:
            raise ValidationError("MCP stdio declarations duplicate a local tool name")
        names.update(local)


async def build(config, context):
    registry = ToolRegistry()
    for entry in config["servers"]:
        policies, prefix, options, content, env_from = _entry(entry)
        if env_from:
            env = {"PATH": os.environ.get("PATH", "")}
            for local, source in env_from.items():
                if source not in os.environ:
                    raise ValidationError(f"MCP stdio environment variable {source} is missing")
                env[local] = os.environ[source]
            options["env"] = env
        options["cwd"] = context.path(options["cwd"]) if "cwd" in options else context.base_dir
        wire = context.own_async(
            MCPStdioTransport(entry["command"], version=entry["version"], **options)
        )
        await register_entries(registry, wire, policies, prefix, content)
    return registry


def register_mcp_stdio(registry):
    registry.register_async("tools", "mcp-stdio", build, validator=validate)
