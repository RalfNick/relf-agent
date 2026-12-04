"""Host-controlled forms preserve the original request and execution authority."""

import asyncio
import json
import sys
from contextlib import aclosing, contextmanager
from pathlib import Path

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError

from .mcp_form_fixture import STATE, URI, peer
from .test_mcp import context

REVISION = "2026-07-28"


def stdio_for(root, mode, *, revision=REVISION):
    argv = [sys.executable, str(Path(__file__).with_name("mcp_form_fixture.py")), str(root), mode]
    return r.MCPStdioTransport(argv, version="fixture", protocol_version=revision, timeout=4)


@contextmanager
def wire_for(root, carrier, mode):
    if carrier == "stdio":
        yield stdio_for(root, mode)
    else:
        with peer(root, mode) as url:
            yield r.MCPHTTPTransport(url, version="fixture", protocol_version=REVISION, timeout=4)


def operations(root):
    path = root / "operations.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def policy(handler, *, max_rounds=4):
    return r.MCPFormElicitation(
        handler, version="fixture", allowed_fields=("region", "zone"), max_rounds=max_rounds
    )


async def reply(form, invocation):
    return {"action": "accept", "content": {form["key"]: "west"}}


def test_mcp_form_policy_must_be_explicit_and_async():
    with pytest.raises(ValidationError):
        r.MCPFormElicitation(lambda form, context: {}, version="fixture", allowed_fields=["zone"])


@pytest.mark.parametrize("carrier", ["http", "stdio"])
def test_mcp_forms_keep_the_original_arguments_and_get_fresh_wire_ids(tmp_path, carrier):
    seen = []
    invocation = context()

    async def handle(form, scope):
        assert scope == invocation
        assert set(form) == {"key", "message", "schema"}
        seen.append(form["key"])
        return await reply(form, scope)

    async def run():
        with wire_for(tmp_path, carrier, "twice") as wire:
            async with aclosing(wire):
                source = r.MCPToolSource(wire, elicitation=policy(handle))
                (tool,) = await source.list_tools()
                result = await source.call_tool(tool, {"value": 7}, invocation)
                assert result["structuredContent"] == {"value": 7}
                assert "requestState" not in result and "inputRequests" not in result

    asyncio.run(run())
    rows = operations(tmp_path)
    assert seen == ["region", "zone"]
    assert len({row["id"] for row in rows}) == len(rows) == 3
    assert all(row["params"]["arguments"] == {"value": 7} for row in rows)
    assert [row["params"].get("requestState") for row in rows] == [None, STATE + "0", STATE + "1"]
    assert all(
        row["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"]
        == {"elicitation": {"form": {}}}
        for row in rows
    )
    if carrier == "stdio":
        assert len({row["pid"] for row in rows}) == 1


@pytest.mark.parametrize("carrier", ["http", "stdio"])
@pytest.mark.parametrize("method", ["resources/read", "prompts/get"])
def test_mcp_forms_work_for_pinned_content_calls(tmp_path, carrier, method):
    async def run():
        with wire_for(tmp_path, carrier, "one") as wire:
            async with aclosing(wire):
                source = r.MCPContentSource(wire, elicitation=policy(reply))
                if method == "resources/read":
                    result = await source.read_resource(URI)
                    assert result["contents"][0]["text"] == "receipt"
                else:
                    result = await source.get_prompt("review")
                    assert result["messages"][0]["content"]["text"] == "receipt"

    asyncio.run(run())
    assert [row["method"] for row in operations(tmp_path)] == [method, method]


@pytest.mark.parametrize("carrier", ["http", "stdio"])
@pytest.mark.parametrize(
    "mode",
    [
        "unknown-field",
        "unsafe-schema",
        "unsupported-array",
        "unsupported-pattern",
        "mixed",
        "url",
        "state-only",
        "disabled",
    ],
)
def test_mcp_forms_refuse_unapproved_input_before_asking_or_resending(tmp_path, carrier, mode):
    async def handler(form, owner):
        pytest.fail("unsolicited form reached the host")

    async def run():
        with wire_for(tmp_path, carrier, mode) as wire:
            async with aclosing(wire):
                source = r.MCPToolSource(
                    wire, elicitation=None if mode == "disabled" else policy(handler)
                )
                (tool,) = await source.list_tools()
                with pytest.raises(r.ToolSourceError):
                    await source.call_tool(tool, {"value": 7}, context())

    asyncio.run(run())
    assert len(operations(tmp_path)) == 1


@pytest.mark.parametrize("mode", ["decline", "cancel-form", "wrong-value", "loop", "drift"])
def test_mcp_forms_validate_host_replies_and_remain_bounded(tmp_path, mode):
    async def handler(form, owner):
        if mode in {"decline", "cancel-form"}:
            return {"action": "decline" if mode == "decline" else "cancel"}
        if mode == "wrong-value":
            return {"action": "accept", "content": {form["key"]: "wrong-value"}}
        if mode == "drift":
            (tmp_path / "drift").touch()
        return await reply(form, owner)

    async def run():
        with wire_for(tmp_path, "stdio", mode) as wire:
            async with aclosing(wire):
                source = r.MCPToolSource(wire, elicitation=policy(handler, max_rounds=1))
                (tool,) = await source.list_tools()
                if mode in {"decline", "cancel-form"}:
                    assert (await source.call_tool(tool, {"value": 7}, context()))[
                        "structuredContent"
                    ] == {"value": 7}
                else:
                    error = DefinitionMismatch if mode == "drift" else r.ToolSourceError
                    with pytest.raises(error):
                        await source.call_tool(tool, {"value": 7}, context())

    asyncio.run(run())
    assert len(operations(tmp_path)) == (1 if mode in {"wrong-value", "drift"} else 2)


@pytest.mark.parametrize("carrier", ["http", "stdio"])
def test_mcp_form_cancel_waits_for_host_cleanup_and_suppresses_resubmission(tmp_path, carrier):
    async def run():
        showing, cancelled, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def form(form, owner):
            showing.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
                await finished.wait()

        with wire_for(tmp_path, carrier, "one") as wire:
            async with aclosing(wire):
                source = r.MCPToolSource(wire, elicitation=policy(form))
                (tool,) = await source.list_tools()
                task = asyncio.create_task(source.call_tool(tool, {"value": 7}, context()))
                await asyncio.wait_for(showing.wait(), 3)
                close = asyncio.create_task(wire.aclose())
                try:
                    await asyncio.wait_for(cancelled.wait(), 3)
                    assert not close.done()
                    assert len(operations(tmp_path)) == 1
                finally:
                    finished.set()
                    await close
                with pytest.raises(r.ToolSourceError):
                    await task

    asyncio.run(asyncio.wait_for(run(), 9))
    assert len(operations(tmp_path)) == 1


@pytest.mark.parametrize(
    "declared",
    [
        r.ToolPolicy("fixture", effect="unqueryable_write"),
        r.ToolPolicy(
            "fixture",
            effect="idempotent_write",
            effect_key_argument="effect_key",
            requires_approval=False,
        ),
    ],
)
def test_mcp_forms_reject_unapproved_or_unkeyed_writes_at_registration(tmp_path, declared):
    async def run():
        async with aclosing(stdio_for(tmp_path, "write")) as wire:
            source = r.MCPToolSource(wire, elicitation=policy(reply))
            registry = r.ToolRegistry()
            with pytest.raises(ValidationError, match="approved, keyed"):
                await r.register_tool_source(registry, source, policies={"apply": declared})

    asyncio.run(run())
    assert not operations(tmp_path)


def test_mcp_form_accepts_titled_multi_select_enums(tmp_path):
    async def answer(form, owner):
        return {"action": "accept", "content": {form["key"]: ["west"]}}

    async def run():
        async with aclosing(stdio_for(tmp_path, "multiselect")) as wire:
            source = r.MCPToolSource(wire, elicitation=policy(answer))
            (tool,) = await source.list_tools()
            result = await source.call_tool(tool, {"value": 7}, context())
            assert result["structuredContent"] == {"value": 7}

    asyncio.run(run())
    assert len(operations(tmp_path)) == 2


def test_mcp_form_checks_declared_date_format_before_continue(tmp_path):
    async def run():
        async with aclosing(stdio_for(tmp_path, "date")) as wire:
            source = r.MCPToolSource(wire, elicitation=policy(reply))
            (tool,) = await source.list_tools()
            with pytest.raises(r.ToolSourceError, match="reply does not satisfy"):
                await source.call_tool(tool, {"value": 7}, context())

    asyncio.run(run())
    assert len(operations(tmp_path)) == 1
