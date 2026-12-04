"""Fixed HTTP JSON declarations through the original async ownership ledger."""

from .errors import ValidationError
from .http_tools import HTTPToolSource
from .tool_sources import (
    DECLARATIVE_POLICY_FIELDS,
    ToolDescriptor,
    ToolPolicy,
    _caller_schema,
    register_tool_source,
)
from .tools import ToolRegistry, ToolSpec

SOURCE_FIELDS = frozenset(
    {
        "headers",
        "timeout",
        "max_input_bytes",
        "max_output_bytes",
        "method",
        "query_parameters",
        "path_parameters",
        "allow_empty_204",
        "success_statuses",
        "effect_key_header",
    }
)


def _entry(value):
    if (
        type(value) is not dict
        or set(value) - SOURCE_FIELDS - {"descriptor", "url", "version", "policy", "prefix"}
        or not {"descriptor", "url", "version", "policy"}.issubset(value)
    ):
        raise ValidationError("HTTP declaration requires descriptor, url, version and policy")
    if (
        type(value["descriptor"]) is not dict
        or type(value["policy"]) is not dict
        or set(value["policy"]) - DECLARATIVE_POLICY_FIELDS
    ):
        raise ValidationError("HTTP declaration requires explicit descriptor and policy fields")
    prefix = value.get("prefix", "")
    if type(prefix) is not str:
        raise ValidationError("HTTP tool prefix must be a string")
    try:
        descriptor, policy = ToolDescriptor(**value["descriptor"]), ToolPolicy(**value["policy"])
    except (TypeError, KeyError):
        raise ValidationError("HTTP descriptor or policy fields are incomplete") from None
    options = {field: value[field] for field in SOURCE_FIELDS if field in value}
    source = HTTPToolSource(descriptor, value["url"], version=value["version"], **options)
    source.validate_tool_policy(descriptor, policy)
    ToolSpec(
        prefix + descriptor.name,
        descriptor.description,
        _caller_schema(descriptor, policy),
        policy.version,
        policy.effect,
        policy.requires_approval,
        policy.cost,
        approval_rejection=policy.approval_rejection,
    )
    return descriptor, policy, prefix, options


def validate(config):
    if (
        type(config) is not dict
        or set(config) != {"tools"}
        or type(config["tools"]) is not list
        or not 1 <= len(config["tools"]) <= 256
    ):
        raise ValidationError("HTTP tools config requires one to256 explicit declarations")
    names = set()
    for value in config["tools"]:
        descriptor, _, prefix, _ = _entry(value)
        name = prefix + descriptor.name
        if name in names:
            raise ValidationError("HTTP declarations duplicate a local tool name")
        names.add(name)


async def build(config, context):
    registry = ToolRegistry()
    for value in config["tools"]:
        descriptor, policy, prefix, options = _entry(value)
        source = context.own_async(
            HTTPToolSource(descriptor, value["url"], version=value["version"], **options)
        )
        await register_tool_source(
            registry, source, policies={descriptor.name: policy}, prefix=prefix
        )
    return registry


def register_http_tools(registry):
    registry.register_async("tools", "http-json", build, validator=validate)
