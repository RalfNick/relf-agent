"""Explicit Profile composition of independently registered tool sources."""

from .errors import DefinitionMismatch, ValidationError
from .runtime_config import component_declaration
from .tool_output_policy import ToolOutputPolicy
from .tools import ToolRegistry
from .workflow import decode_binding

ADAPTER = "bundle"
_CODING_ADAPTERS = {
    "codex-coding",
    "codex-coding-connected",
    "codex-coding-postgres",
    "codex-coding-connected-postgres",
}


def bundle_sources(declaration):
    config = declaration["config"]
    if set(config) - {"sources", "output_policies"}:
        raise ValidationError("Unknown tool bundle configuration fields")
    sources = config.get("sources")
    if type(sources) is not list or not 1 <= len(sources) <= 32:
        raise ValidationError("Tool bundle requires one to thirty-two source declarations")
    components = [component_declaration(source) for source in sources]
    if any(source["adapter"] == ADAPTER for source in components):
        raise ValidationError("Tool bundles cannot nest")
    if any(source["adapter"] in _CODING_ADAPTERS for source in components):
        raise ValidationError("Managed Codex tools require their dedicated Profile declaration")
    return components


def _output_policies(config):
    declared = config.get("output_policies", {})
    if type(declared) is not dict:
        raise ValidationError("Tool bundle output_policies must be an object keyed by tool name")
    policies = {}
    for name, options in declared.items():
        if not isinstance(name, str) or not name.strip():
            raise ValidationError("Tool bundle output policies require a tool name")
        if type(options) is not dict or set(options) - {"schema", "projection", "on_reject"}:
            raise ValidationError("Invalid tool bundle output policy fields")
        projection = options.get("projection")
        policies[name] = ToolOutputPolicy(
            schema=options.get("schema"),
            projection=None if projection is None else decode_binding(projection),
            on_reject=options.get("on_reject", "fail"),
        )
    return policies


def declared_tool_names(declaration):
    """Extract the statically known names without invoking a tool factory."""
    config = declaration["config"]
    if declaration["adapter"] == "openapi-http":
        from .openapi_tools import openapi_http_config

        config = openapi_http_config(config)
        kind = "tools"
    elif declaration["adapter"] in {"http-json", "cli-json"}:
        kind = "tools"
    elif declaration["adapter"] == "mcp-http":
        kind = "servers"
    elif declaration["adapter"] == "a2a":
        kind = "peers"
    else:
        return set()
    entries = config.get(kind)
    if type(entries) is not list:
        return set()
    names = set()
    for entry in entries:
        if type(entry) is not dict or type(entry.get("prefix", "")) is not str:
            continue
        prefix = entry.get("prefix", "")
        if kind == "servers":
            policies = entry.get("policies")
            if type(policies) is dict:
                names.update(prefix + name for name in policies)
        else:
            name = entry.get("name")
            descriptor = entry.get("descriptor")
            if name is None and type(descriptor) is dict:
                name = descriptor.get("name")
            if type(name) is str:
                names.add(prefix + name)
    return names


def prepare_tool_bundle(registry, declaration):
    from .runtime_builder import _prepare_bundle

    sources = bundle_sources(declaration)
    policies = _output_policies(declaration["config"])
    names = set()
    for source in sources:
        selected = declared_tool_names(source)
        if names & selected:
            raise DefinitionMismatch(f"Tool already registered: {min(names & selected)}")
        names.update(selected)

    def combine(values):
        tools = ToolRegistry.combine(*values)
        for name, policy in policies.items():
            tools.project_output(name, policy)
        return tools

    return _prepare_bundle(registry, "tools", sources, combine, "Tool bundle source factory")
