"""MCP resources and prompts with explicit host-owned tool registrations."""

import copy
import json
import re

from .errors import DefinitionMismatch, ValidationError
from .mcp_elicitation import FORM_METHODS, validate_form_binding
from .ports import is_async_callable
from .schema_validation import is_valid
from .tool_sources import ToolDescriptor, ToolSourceError, _identity
from .types import canonical

CATALOGS = {
    "resources/list": ("resources", "uri"),
    "resources/templates/list": ("resourceTemplates", "uriTemplate"),
    "prompts/list": ("prompts", "name"),
}
CONTENT_METHODS = frozenset({*CATALOGS, "resources/read", "prompts/get"})


def _text(value):
    return (
        isinstance(value, str) and bool(value.strip()) and all(char.isprintable() for char in value)
    )


def _uri(value):
    return _text(value) and re.fullmatch(r"[A-Za-z][A-Za-z0-9+.-]*:[^\s]+", value) is not None


def require_capability(capabilities, method):
    capability = method.split("/", 1)[0]
    if not isinstance(capabilities, dict) or not isinstance(capabilities.get(capability), dict):
        raise ToolSourceError(f"MCP peer does not advertise its {capability} capability")


def validate_content_request(method, params, expected_tool=None):
    if type(params) is not dict or expected_tool is not None:
        raise ValidationError("MCP content requests require their own declared arguments")
    if method in CATALOGS:
        if params:
            raise ValidationError("MCP content discovery starts with empty parameters")
    elif method == "resources/read":
        if set(params) != {"uri"} or not _uri(params["uri"]):
            raise ValidationError("MCP resource reads require one absolute URI")
    else:
        arguments = params.get("arguments", {})
        if (
            set(params) - {"name", "arguments"}
            or not _text(params.get("name"))
            or type(arguments) is not dict
            or any(not _text(key) or not isinstance(value, str) for key, value in arguments.items())
        ):
            raise ValidationError("MCP prompt retrieval requires a name and string arguments")


def discover_content(request, method):
    field, key = CATALOGS[method]
    entries, names, seen, cursor = [], set(), set(), None
    for _ in range(32):
        page = request(method, {} if cursor is None else {"cursor": cursor})
        _extend_catalog(entries, names, page, field, key)
        cursor = page.get("nextCursor")
        if cursor is None:
            return {field: entries}
        if not isinstance(cursor, str) or not cursor or cursor in seen:
            raise ToolSourceError("MCP content catalog returned an invalid or repeated cursor")
        seen.add(cursor)
    raise ToolSourceError("MCP content discovery exceeded its page limit")


def _extend_catalog(entries, names, page, field, key):
    if not isinstance(page, dict) or not isinstance(page.get(field), list):
        raise ToolSourceError("MCP content catalog returned an invalid page")
    for entry in page[field]:
        name = entry.get(key) if isinstance(entry, dict) else None
        if not _text(name) or name in names or len(entries) == 256:
            raise ToolSourceError(
                "MCP content catalog has invalid or duplicate entries or exceeds its limit"
            )
        names.add(name)
        entries.append(entry)


def _descriptor(alias, spec):
    if not _text(alias) or not isinstance(spec, dict):
        raise ValidationError("MCP content requires named entries")
    if "uri" in spec:
        validate_content_request("resources/read", spec)
        return ToolDescriptor(
            alias,
            "Read the configured MCP resource",
            {
                "type": "object",
                "additionalProperties": False,
            },
        )
    if set(spec) - {"prompt", "arguments", "required"} or not _text(spec.get("prompt")):
        raise ValidationError("MCP content requires a resource URI or named prompt")
    names, required = spec.get("arguments", []), spec.get("required", [])
    for fields in (names, required):
        if (
            type(fields) is not list
            or any(not _text(name) for name in fields)
            or len(set(fields)) != len(fields)
        ):
            raise ValidationError("MCP prompt argument lists require distinct string names")
    if not set(required).issubset(names):
        raise ValidationError("MCP required prompt arguments must be declared")
    return ToolDescriptor(
        alias,
        "Get the configured MCP prompt as data",
        {
            "type": "object",
            "properties": {name: {"type": "string"} for name in names},
            "required": required,
            "additionalProperties": False,
        },
    )


def validate_content_policy(policy):
    if policy.effect != "read_only" or policy.effect_key_argument is not None:
        raise ValidationError("MCP content tools require a read-only policy")


class MCPContentSource:
    """Read server content or expose explicit entries through ToolSource."""

    def __init__(self, transport, *, entries=None, elicitation=None):
        _identity(transport)
        if not is_async_callable(getattr(transport, "request", None)):
            raise ValidationError("MCP transport requires an async request method")
        entries = {} if entries is None else entries
        if not isinstance(entries, dict) or len(entries) > 256:
            raise ValidationError("MCP content requires up to 256 explicit entries")
        self._descriptors = {alias: _descriptor(alias, spec) for alias, spec in entries.items()}
        self._entries = canonical(entries)
        validate_form_binding(transport, elicitation)
        self.transport = transport
        self._elicitation = elicitation

    @property
    def identity(self):
        return {
            "kind": "mcp-content-source",
            "version": "1",
            "transport": _identity(self.transport),
            "entries": json.loads(self._entries),
            **(
                {"elicitation": self._elicitation.identity} if self._elicitation is not None else {}
            ),
        }

    async def _request(self, method, params, *, context=None):
        validate_content_request(method, params)
        if self._elicitation is not None and method in FORM_METHODS:
            result = await self.transport.request_with_elicitation(
                method, params, elicitation=self._elicitation, context=context
            )
        else:
            result = await self.transport.request(method, params)
        canonical(result)
        if not isinstance(result, dict):
            raise ToolSourceError("MCP content response must be an object")
        return copy.deepcopy(result)

    async def _list(self, method):
        page = await self._request(method, {})
        if page.get("nextCursor") is not None:
            raise ToolSourceError("MCP content transport must drain its original catalog pages")
        entries = []
        _extend_catalog(entries, set(), page, *CATALOGS[method])
        return tuple(entries)

    async def list_resources(self):
        return await self._list("resources/list")

    async def list_resource_templates(self):
        return await self._list("resources/templates/list")

    async def list_prompts(self):
        return await self._list("prompts/list")

    async def read_resource(self, uri):
        return await self._read_resource(uri, None)

    async def _read_resource(self, uri, context):
        result = await self._request("resources/read", {"uri": uri}, context=context)
        contents = result.get("contents")
        if not isinstance(contents, list) or any(
            not isinstance(item, dict)
            or not _uri(item.get("uri"))
            or len(item.keys() & {"text", "blob"}) != 1
            or not isinstance(item.get("text", item.get("blob")), str)
            for item in contents
        ):
            raise ToolSourceError("MCP resource response contains invalid contents")
        return result

    async def get_prompt(self, name, arguments=None):
        return await self._get_prompt(name, arguments, None)

    async def _get_prompt(self, name, arguments, context):
        params = {"name": name}
        if arguments is not None:
            params["arguments"] = arguments
        result = await self._request("prompts/get", params, context=context)
        messages = result.get("messages")
        if not isinstance(messages, list):
            raise ToolSourceError("MCP prompt response requires a list of messages")
        for item in messages:
            content = item.get("content") if isinstance(item, dict) else None
            if (
                not isinstance(content, dict)
                or item.get("role") not in ("user", "assistant")
                or not _text(content.get("type"))
                or (content["type"] == "text" and not isinstance(content.get("text"), str))
            ):
                raise ToolSourceError("MCP prompt response contains an invalid message")
        return result

    async def list_tools(self):
        return tuple(self._descriptors.values())

    def validate_tool_policy(self, descriptor, policy):
        validate_content_policy(policy)

    async def call_tool(self, descriptor, arguments, context):
        if not isinstance(descriptor, ToolDescriptor) or descriptor != self._descriptors.get(
            descriptor.name
        ):
            raise DefinitionMismatch("MCP content tool differs from its configured descriptor")
        if not is_valid(arguments, descriptor.input_schema):
            raise ValidationError("MCP content tool arguments differ from the configured Schema")
        from .mcp_http import MCPHTTPTransport

        if isinstance(self.transport, MCPHTTPTransport):
            self.transport._check_tool_scope(context)
        spec = json.loads(self._entries)[descriptor.name]
        if "prompt" in spec:
            return await self._get_prompt(spec["prompt"], arguments, context)
        result = await self._read_resource(spec["uri"], context)
        if any(item["uri"] != spec["uri"] for item in result["contents"]):
            raise ToolSourceError("MCP content tool returned content outside its configured URI")
        return result
