"""MCP tool normalization; transport and execution authority are independent."""

import copy
from typing import Protocol

from .errors import ValidationError
from .mcp_elicitation import validate_form_binding, validate_form_tool_policy
from .mcp_form_checkpoint import MCPFormCheckpoint, require_manual_policy
from .ports import is_async_callable
from .schema_validation import is_valid
from .tool_sources import ToolDescriptor, ToolSourceError, _identity
from .types import canonical


class MCPTransport(Protocol):
    identity: dict

    async def request(
        self, method: str, params: dict, *, expected_tool: dict | None = None
    ) -> dict: ...


def mcp_descriptor(value):
    if not isinstance(value, dict):
        raise ValidationError("MCP tool descriptor must be an object")
    try:
        return ToolDescriptor(
            value["name"],
            value.get("description", ""),
            value["inputSchema"],
            value.get("outputSchema"),
        )
    except KeyError as exc:
        raise ValidationError("MCP tool descriptor is incomplete") from exc


async def list_mcp_tools(transport):
    items, cursor, seen = [], None, set()
    for _ in range(32):
        result = await transport.request("tools/list", {} if cursor is None else {"cursor": cursor})
        canonical(result)
        if not isinstance(result, dict) or not isinstance(result.get("tools"), list):
            raise ValidationError("MCP tools/list returned an invalid page")
        items.extend(mcp_descriptor(value) for value in result["tools"])
        if len(items) > 256 or len({item.name for item in items}) != len(items):
            raise ValidationError("MCP discovery exceeded its limit or duplicated names")
        cursor = result.get("nextCursor")
        if cursor is None:
            return tuple(items)
        if not isinstance(cursor, str) or not cursor or cursor in seen:
            raise ValidationError("MCP discovery returned an invalid/repeated cursor")
        seen.add(cursor)
    raise ValidationError("MCP discovery exceeded 32 pages")


class MCPToolSource:
    def __init__(self, transport, *, elicitation=None, durable_forms=None):
        _identity(transport)
        if not is_async_callable(getattr(transport, "request", None)):
            raise ValidationError("MCP transport requires an async request method")
        validate_form_binding(transport, elicitation)
        if durable_forms is not None:
            from .mcp_http import MCPHTTPTransport
            from .mcp_protocol import PROTOCOL_VERSION

            require_manual_policy(durable_forms)
            if (
                elicitation is not None
                or type(transport) is not MCPHTTPTransport
                or transport.identity.get("protocol_version") != PROTOCOL_VERSION
            ):
                raise ValidationError(
                    "Managed MCP forms require modern HTTP and a single form mode"
                )
        self.transport = transport
        self._elicitation = elicitation
        self._durable_forms = durable_forms

    @property
    def identity(self):
        identity = {
            "kind": "mcp-tool-source",
            "version": "1",
            "transport": _identity(self.transport),
        }
        if self._elicitation is not None:
            identity["elicitation"] = self._elicitation.identity
        if self._durable_forms is not None:
            identity["durable_forms"] = self._durable_forms.identity
        return identity

    def validate_tool_policy(self, descriptor, policy):
        if self._elicitation is not None or self._durable_forms is not None:
            validate_form_tool_policy(policy)

    async def list_tools(self):
        return await list_mcp_tools(self.transport)

    async def call_tool(self, descriptor, arguments, context):
        if self._durable_forms is not None:
            raise ValidationError("Managed MCP forms require an execution authority")
        if not isinstance(descriptor, ToolDescriptor) or not isinstance(arguments, dict):
            raise ValidationError("MCP call requires a pinned descriptor and JSON arguments")
        canonical(arguments)
        if not is_valid(arguments, descriptor.input_schema):
            raise ValidationError("MCP arguments differ from the pinned Schema")
        from .mcp_http import MCPHTTPTransport

        if isinstance(self.transport, MCPHTTPTransport):
            self.transport._check_tool_scope(context)
        params = {"name": descriptor.name, "arguments": copy.deepcopy(arguments)}
        if self._elicitation is None:
            result = await self.transport.request(
                "tools/call", params, expected_tool=descriptor.to_dict()
            )
        else:
            result = await self.transport.request_with_elicitation(
                "tools/call",
                params,
                expected_tool=descriptor.to_dict(),
                elicitation=self._elicitation,
                context=context,
            )
        return self._result(descriptor, result)

    async def _form_round(self, descriptor, arguments, context, checkpoint, answers):
        if not is_valid(arguments, descriptor.input_schema):
            raise ValidationError("MCP arguments differ from the pinned Schema")
        params = {"name": descriptor.name, "arguments": copy.deepcopy(arguments)}
        fixed = {
            "forms": self._durable_forms,
            "context": context,
            "expected_tool": descriptor.to_dict(),
        }
        if checkpoint is None:
            result = await self.transport.begin_form_request("tools/call", params, **fixed)
        else:
            result = await self.transport.continue_form_request(
                "tools/call", params, checkpoint=checkpoint, answers=answers, **fixed
            )
        if type(result) is MCPFormCheckpoint:
            return result
        if result.keys() & {"requestState", "inputRequests"}:
            raise ToolSourceError("Completed MCP result carries unexpected input evidence")
        return self._result(descriptor, result)

    @staticmethod
    def _result(descriptor, result):
        canonical(result)
        if not isinstance(result, dict) or not isinstance(result.get("content"), list):
            raise ToolSourceError("MCP call returned an invalid content envelope")
        if type(result.get("isError", False)) is not bool or result.get("isError", False):
            raise ToolSourceError("MCP tool reported an error")
        for block in result["content"]:
            if not isinstance(block, dict) or not isinstance(block.get("type"), str):
                raise ToolSourceError("MCP call returned an invalid content block")
            if block["type"] == "text" and not isinstance(block.get("text"), str):
                raise ToolSourceError("MCP text block is invalid")
        structured = result.get("structuredContent")
        if descriptor.output_schema is not None and (
            not isinstance(structured, dict) or not is_valid(structured, descriptor.output_schema)
        ):
            raise ToolSourceError("MCP structured output differs from the pinned Schema")
        return copy.deepcopy(result)
