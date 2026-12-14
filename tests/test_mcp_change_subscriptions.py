"""MCP 2026-07-28 change streams preserve tool and transport boundaries."""

import asyncio
import os
import sys
from contextlib import aclosing, contextmanager
from pathlib import Path

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .mcp_subscription_fixture import URI, http_peer

REVISION = "2026-07-28"


@contextmanager
def transport(root, kind, mode="complete"):
    if kind == "http":
        with http_peer(root, mode) as url:
            yield r.MCPHTTPTransport(url, version="fixture", protocol_version=REVISION, timeout=2)
    else:
        command = [
            sys.executable,
            str(Path(__file__).with_name("mcp_subscription_fixture.py")),
            str(root),
            mode,
        ]
        yield r.MCPStdioTransport(command, version="fixture", protocol_version=REVISION, timeout=2)


def test_legacy_mcp_cannot_open_modern_subscription():
    async def run():
        async with aclosing(
            r.MCPHTTPTransport("http://127.0.0.1:1/mcp", version="fixture")
        ) as wire:
            with pytest.raises(ValidationError, match="2026-07-28"):
                async with wire.subscribe_changes(tools=True):
                    pytest.fail("legacy subscription opened")

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["http", "stdio"])
@pytest.mark.parametrize("mode", ["complete", "partial", "empty"])
def test_mcp_subscription_validates_acknowledged_subset_and_graceful_end(tmp_path, kind, mode):
    async def run():
        with transport(tmp_path, kind, mode) as wire:
            async with (
                aclosing(wire),
                wire.subscribe_changes(
                    tools=True, prompts=True, resources=True, resource_uris=[URI]
                ) as changes,
            ):
                requested = {
                    "toolsListChanged": True,
                    "promptsListChanged": True,
                    "resourcesListChanged": True,
                    "resourceSubscriptions": [URI],
                }
                expected = (
                    requested
                    if mode == "complete"
                    else ({"toolsListChanged": True} if mode == "partial" else {})
                )
                assert changes.accepted == expected
                events = [event async for event in changes]
                if mode == "complete":
                    assert events == [
                        {"kind": "tools_list_changed"},
                        {"kind": "prompts_list_changed"},
                        {"kind": "resources_list_changed"},
                        {"kind": "resource_updated", "uri": URI},
                    ]
                elif mode == "partial":
                    assert events == [{"kind": "tools_list_changed"}]
                else:
                    assert not events

    asyncio.run(asyncio.wait_for(run(), 8))


@pytest.mark.parametrize("kind", ["http", "stdio"])
@pytest.mark.parametrize(
    "mode", ["before-ack", "repeat-ack", "wrong-id", "wrong-uri", "extra", "abrupt"]
)
def test_mcp_subscription_rejects_unvalidated_messages_or_disconnect(tmp_path, kind, mode):
    async def run():
        with transport(tmp_path, kind, mode) as wire:
            async with aclosing(wire):
                with pytest.raises(r.ToolSourceError):
                    async with wire.subscribe_changes(tools=True, resource_uris=[URI]) as changes:
                        async for _ in changes:
                            pass

    asyncio.run(asyncio.wait_for(run(), 8))


@pytest.mark.parametrize("kind", ["http", "stdio"])
@pytest.mark.parametrize("mode", ["hold", "flood"])
def test_mcp_subscription_transport_close_drains_even_a_full_queue(tmp_path, kind, mode):
    async def run():
        with transport(tmp_path, kind, mode) as wire:
            async with aclosing(wire), wire.subscribe_changes(tools=True) as changes:
                assert await anext(changes) == {"kind": "tools_list_changed"}
                await asyncio.wait_for(wire.aclose(), 2)
                async with asyncio.timeout(2):
                    if kind == "http":
                        while not (tmp_path / "disconnected").exists():  # noqa: ASYNC110 -- socket peer signal
                            await asyncio.sleep(0.01)
                    else:
                        if mode == "hold":
                            assert (tmp_path / "cancelled").read_text() == (
                                tmp_path / "listen-id"
                            ).read_text()
                        for pid in (tmp_path / "pids").read_text().splitlines():
                            with pytest.raises(ProcessLookupError):
                                os.kill(int(pid), 0)
            with pytest.raises(r.ToolSourceError, match="closing or closed"):
                async with wire.subscribe_changes(tools=True):
                    pytest.fail("closed subscription opened")

    asyncio.run(asyncio.wait_for(run(), 8))


@pytest.mark.parametrize("kind", ["http", "stdio"])
def test_mcp_catalog_change_does_not_replace_an_approved_tool(tmp_path, kind):
    async def run():
        with transport(tmp_path, kind) as wire:
            async with aclosing(wire):
                source = r.MCPToolSource(wire)
                tools = r.ToolRegistry()
                await r.register_tool_source(
                    tools,
                    source,
                    policies={
                        "read": r.ToolPolicy("pinned", effect="read_only", requires_approval=True)
                    },
                )
                graph = r.GraphWorkflowSpec(
                    "read", [r.GraphNode("read", tool="read")], output=r.ValueRef("read")
                )
                with r.LocalEngine(
                    r.SQLiteStore(tmp_path / "run.sqlite"), providers={}, tools=tools
                ) as engine:
                    handle = engine.submit(graph, {}, command_id="same")
                    waiting = await engine.drive(handle.run_id)
                    assert waiting.state == "waiting_approval"
                    (pending,) = waiting.pending
                    engine.approve(
                        handle.run_id, pending["action_id"], pending["digest"], command_id="approve"
                    )
                    (tmp_path / "changed").touch()
                    async with wire.subscribe_changes(tools=True) as changes:
                        assert await anext(changes) == {"kind": "tools_list_changed"}
                    (reloaded,) = await source.list_tools()
                    assert reloaded.description == "New description"
                    result = await engine.drive(handle.run_id)
                    assert result.state == "waiting_reconciliation", result
                    (action,) = result.actions
                    assert action["id"] == pending["action_id"]
                    assert action["status"] == "outcome_unknown"

    asyncio.run(asyncio.wait_for(run(), 8))
    assert not (tmp_path / "called").exists()


@pytest.mark.parametrize("kind", ["http", "stdio"])
def test_mcp_subscription_missing_ack_times_out_and_releases_peer(tmp_path, kind):
    async def run():
        with transport(tmp_path, kind, "silent") as wire:
            async with aclosing(wire):
                with pytest.raises(r.ToolSourceError, match="timed out"):
                    async with wire.subscribe_changes(tools=True):
                        pytest.fail("unacknowledged subscription opened")
                if kind == "stdio":
                    assert (tmp_path / "cancelled").read_text() == (
                        tmp_path / "listen-id"
                    ).read_text()

    asyncio.run(asyncio.wait_for(run(), 8))
