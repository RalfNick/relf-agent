"""MCP 2026-07-28 over real loopback HTTP and the existing managed tool path."""

import asyncio
import base64
from contextlib import aclosing

import pytest

import relf_agent as api
from relf_agent.errors import DefinitionMismatch, ValidationError

from .mcp_http_fixture import descriptor, peer
from .test_cli_tools import context
from .test_mcp_http import business_calls, transport
from .test_mcp_http_configuration import config

REVISION = "2026-07-28"


@pytest.mark.parametrize("mode", ["json", "sse", "pagination"])
def test_modern_posts_use_request_metadata_without_session_messages(mode):
    with peer(f"modern-{mode}") as (url, calls, _, _):

        async def run():
            async with aclosing(transport(url, protocol_version=REVISION)) as wire:
                assert wire.identity["protocol_version"] == REVISION
                source = api.MCPToolSource(wire)
                (tool,) = await source.list_tools()
                assert tool == descriptor()
                result = await source.call_tool(tool, {"value": 7}, context())
                assert result["structuredContent"] == {"value": 7}

        asyncio.run(run())
        assert {item["verb"] for item in calls} == {"POST"}
        assert {item["message"]["method"] for item in calls} == {"tools/list", "tools/call"}
        assert len(business_calls(calls)) == 1
        for item in calls:
            message, headers = item["message"], item["headers"]
            assert headers["Mcp-Method"] == message["method"]
            assert headers["MCP-Protocol-Version"] == REVISION
            assert "MCP-Session-Id" not in headers
            assert message["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] == REVISION
        assert business_calls(calls)[0]["headers"]["Mcp-Name"] == "read"


@pytest.mark.parametrize("region", ["欧 洲", " line\r\nvalue ", "=?base64?literal?=", None])
def test_modern_mirrors_only_valid_pinned_primitive_parameters(region):
    with peer("modern-headers") as (url, calls, _, _):

        async def run():
            async with aclosing(transport(url, protocol_version=REVISION)) as wire:
                source = api.MCPToolSource(wire)
                (tool,) = await source.list_tools()
                assert tool.name == "read"
                args = {"value": 7, "routing": {"region": region, "simulate": False}}
                assert (await source.call_tool(tool, args, context()))["structuredContent"] == args
                with pytest.raises(api.ToolSourceError, match="safe integer"):
                    await source.call_tool(tool, {"value": 2**53}, context())
                with pytest.raises(DefinitionMismatch):
                    await source.call_tool(descriptor(), {"value": 9}, context())

        asyncio.run(run())
        (request,) = business_calls(calls)
        headers = request["headers"]
        assert headers["Mcp-Param-Total"] == "7" and headers["Mcp-Param-Simulate"] == "false"
        assert "Mcp-Param-Absent" not in headers
        if region is None:
            assert "Mcp-Param-Region" not in headers
        else:
            expected = base64.b64encode(region.encode()).decode()
            assert headers["Mcp-Param-Region"] == f"=?base64?{expected}?="


@pytest.mark.parametrize(
    "mode", ["404", "input-required", "ping", "sse-eof", "header-mismatch", "version-rejected"]
)
def test_modern_fails_closed_without_followup_business_post(mode):
    with peer(f"modern-{mode}") as (url, calls, _, _):

        async def run():
            async with aclosing(transport(url, protocol_version=REVISION)) as wire:
                source = api.MCPToolSource(wire)
                with pytest.raises(api.ToolSourceError) as error:
                    await source.call_tool(descriptor(), {"value": 7}, context())
                assert "private" not in str(error.value)

        asyncio.run(run())
        assert {item["verb"] for item in calls} == {"POST"}
        expected = 0 if mode in {"sse-eof", "version-rejected"} else 1
        assert len(business_calls(calls)) == expected
        assert {item["message"]["method"] for item in calls} <= {"tools/list", "tools/call"}


def test_modern_content_routes_using_named_parameters():
    with peer("modern-json") as (url, calls, _, _):

        async def run():
            async with aclosing(transport(url, protocol_version=REVISION)) as wire:
                resource = await wire.request("resources/read", {"uri": "memo:记录"})
                assert resource["contents"][0]["text"] == "receipt"
                prompt = await wire.request("prompts/get", {"name": "review"})
                assert prompt["messages"][0]["content"]["text"] == "receipt"

        asyncio.run(run())
        for item, name in zip(calls, ["=?base64?bWVtbzrorrDlvZU=?=", "review"], strict=True):
            assert item["headers"]["Mcp-Name"] == name


@pytest.mark.parametrize(
    "options",
    [
        {"protocol_version": "unknown"},
        {"protocol_version": REVISION, "persistent_session": True},
        {"protocol_version": REVISION, "resume_streams": True},
        {"protocol_version": REVISION, "headers": {"mCp-NaMe": "override"}},
        {"protocol_version": REVISION, "headers": {"Mcp-Param-Account": "override"}},
    ],
)
def test_modern_invalid_options_fail_at_profile_preflight(options):
    declaration = config("http://127.0.0.1:1/mcp")
    declaration["servers"][0].update(options)
    with pytest.raises(ValidationError, match="protocol|stateless|headers"):
        api.ComponentRegistry().prepare("tools", {"adapter": "mcp-http", "config": declaration})


def test_modern_profile_can_be_prepared_without_contacting_peer():
    declaration = config("http://127.0.0.1:1/mcp")
    declaration["servers"][0]["protocol_version"] = REVISION
    api.ComponentRegistry().prepare("tools", {"adapter": "mcp-http", "config": declaration})
