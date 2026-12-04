"""Explicit MCP HTTP discovery through the original async ownership ledger."""

from .errors import ValidationError
from .mcp_content import MCPContentSource
from .mcp_http import MCPHTTPTransport
from .mcp_oauth import MCPClientCredentials
from .mcp_tool_configuration import policy_bindings, register_entries

OPTIONS = frozenset(
    {
        "headers",
        "protocol_version",
        "timeout",
        "max_message_bytes",
        "max_operation_bytes",
        "resume_streams",
        "persistent_session",
        "report_progress",
        "oauth_client_credentials",
    }
)


def _entry(value):
    if (
        type(value) is not dict
        or set(value) - OPTIONS - {"url", "version", "policies", "prefix", "content"}
        or not {"url", "version", "policies"}.issubset(value)
    ):
        raise ValidationError("MCP HTTP declaration requires fixed URL, version and policies")
    policies, prefix, content = policy_bindings(value, "MCP HTTP")
    options = {field: value[field] for field in OPTIONS if field in value}
    if "oauth_client_credentials" in options:
        settings = options["oauth_client_credentials"]
        if type(settings) is not dict:
            raise ValidationError("MCP OAuth declaration requires a configuration object")
        try:
            options["oauth_client_credentials"] = MCPClientCredentials(**settings)
        except TypeError:
            raise ValidationError("MCP OAuth declaration has invalid credential fields") from None
    transport = MCPHTTPTransport(value["url"], version=value["version"], **options)
    if content:
        MCPContentSource(transport, entries=content)
    return policies, prefix, options, content


def validate(config):
    if (
        type(config) is not dict
        or set(config) != {"servers"}
        or type(config["servers"]) is not list
        or not 1 <= len(config["servers"]) <= 32
    ):
        raise ValidationError("MCP HTTP config requires one to32 explicit servers")
    names = set()
    for value in config["servers"]:
        policies, prefix, _, _ = _entry(value)
        local = {prefix + name for name in policies}
        if names & local:
            raise ValidationError("MCP HTTP declarations duplicate a local tool name")
        names.update(local)


async def build(config, context):
    from .tools import ToolRegistry

    registry = ToolRegistry()
    for value in config["servers"]:
        policies, prefix, options, content = _entry(value)
        if options.get("persistent_session") or options.get("oauth_client_credentials") is not None:
            options["session_scope"] = context.scope
        wire = context.own_async(
            MCPHTTPTransport(value["url"], version=value["version"], **options)
        )
        await register_entries(registry, wire, policies, prefix, content)
    return registry


def register_mcp_http(registry):
    registry.register_async("tools", "mcp-http", build, validator=validate)
