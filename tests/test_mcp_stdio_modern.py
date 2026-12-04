"""Modern MCP stdio startup, cancellation and installation-facing profile behavior."""

import asyncio
import json
import sys
from contextlib import aclosing
from pathlib import Path

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.stream_reporting import attempt_scope
from relf_agent.tools import ThreadExecutionTracker, current_thread_tracker

from .test_mcp import context, gone

REVISION = "2026-07-28"


def command(root, mode):
    return [
        sys.executable,
        str(Path(__file__).with_name("mcp_modern_stdio_fixture.py")),
        mode,
        str(root),
    ]


def options(root, mode, *, write=False):
    return {
        "servers": [
            {
                "command": command(root, mode),
                "version": "fixture-v1",
                "protocol_version": REVISION,
                "prefix": "mcp_",
                "policies": {
                    "write" if write else "read": {
                        "version": "fixture-policy",
                        "effect": "idempotent_write" if write else "read_only",
                        "requires_approval": write,
                        **({"effect_key_argument": "effect_key"} if write else {}),
                    }
                },
            }
        ]
    }


def transport(root, mode, **kw):
    return r.MCPStdioTransport(
        command(root, mode), version="fixture-v1", protocol_version=REVISION, **kw
    )


def messages(root):
    return [json.loads(line) for line in (root / "wire.jsonl").read_text().splitlines()]


def test_modern_stdio_profile_preflight_does_not_start_process(tmp_path):
    config = options(tmp_path, "pagination")
    r.ComponentRegistry().prepare("tools", {"adapter": "mcp-stdio", "config": config})
    assert not (tmp_path / "pid").exists()


def test_modern_stdio_discovers_per_process_and_adopts_original_progress(tmp_path):
    async def run():
        async with aclosing(transport(tmp_path, "pagination", report_progress=True)) as wire:
            assert wire.identity["protocol_version"] == REVISION
            source = r.MCPToolSource(wire)
            tool, second = await source.list_tools()
            assert (tool.name, second.name) == ("read", "other")
            updates = []

            async def record(value):
                updates.append(value["payload"])
                (tmp_path / "progress-seen").touch()

            with attempt_scope(
                r.StreamUpdatePolicy().identity, "tool", "action", "attempt", record
            ):
                result = await source.call_tool(tool, {"value": 7}, context())
            assert result["structuredContent"] == {"value": 7}
            assert updates == [{"progress": 1, "total": 2}]
            request = messages(tmp_path)[-1]
            assert request["params"]["_meta"]["progressToken"]

    asyncio.run(run())
    assert [item["method"] for item in messages(tmp_path)] == [
        "server/discover",
        "tools/list",
        "tools/list",
        "server/discover",
        "tools/list",
        "tools/list",
        "tools/call",
    ]
    gone(tmp_path)


@pytest.mark.parametrize("mode", ["unsupported", "unadvertised"])
def test_modern_stdio_preflight_refuses_invalid_peer_before_catalog_or_write(tmp_path, mode):
    async def run():
        async with aclosing(transport(tmp_path, mode)) as wire:
            with pytest.raises(r.ToolSourceError):
                await r.MCPToolSource(wire).list_tools()

    asyncio.run(run())
    assert [item["method"] for item in messages(tmp_path)] == ["server/discover"]
    gone(tmp_path)


@pytest.mark.parametrize("mode", ["drift", "duplicate", "input-required", "standalone"])
def test_modern_stdio_rejects_drift_or_non_final_response_without_resend(tmp_path, mode):
    async def run():
        async with (
            aclosing(transport(tmp_path / "original", "normal")) as original,
            aclosing(transport(tmp_path, mode)) as candidate,
        ):
            (tool,) = await r.MCPToolSource(original).list_tools()
            expected = DefinitionMismatch if mode == "drift" else r.ToolSourceError
            with pytest.raises(expected):
                await r.MCPToolSource(candidate).call_tool(tool, {"value": 7}, context())

    asyncio.run(run())
    assert sum(item["method"] == "tools/call" for item in messages(tmp_path)) == int(
        mode != "drift"
    )
    assert all("method" in item for item in messages(tmp_path))
    gone(tmp_path)


@pytest.mark.parametrize("stop", ["cancel", "timeout", "close"])
def test_modern_stdio_cancellation_uses_original_request_and_waits_for_real_exit(tmp_path, stop):
    async def run():
        wire = transport(tmp_path, "wait", timeout=1 if stop == "timeout" else 5)
        source = r.MCPToolSource(wire)
        (tool,) = await source.list_tools()
        owner = ThreadExecutionTracker()
        token = current_thread_tracker.set(owner)
        try:
            running = asyncio.create_task(source.call_tool(tool, {"value": 7}, context()))
        finally:
            current_thread_tracker.reset(token)
        try:
            async with asyncio.timeout(3):
                while not (tmp_path / "started").exists():  # noqa: ASYNC110 -- subprocess file signal
                    await asyncio.sleep(0.01)
            if stop == "cancel":
                running.cancel()
            if stop == "close":
                await wire.aclose()
                gone(tmp_path)
                await owner.drain()
                assert not owner.has_active
            expected = asyncio.CancelledError if stop == "cancel" else r.ToolSourceError
            with pytest.raises(expected):
                await running
            await wire.wait_for_calls()
            assert (tmp_path / "cancelled").read_text() == (tmp_path / "started").read_text()
        finally:
            await wire.aclose()
        with pytest.raises(r.ToolSourceError, match="closing or closed"):
            await source.list_tools()

    asyncio.run(asyncio.wait_for(run(), 10))
    gone(tmp_path)


def test_stdio_profile_resolves_only_explicit_host_environment(tmp_path, monkeypatch):
    root = tmp_path / "peer"
    config = options(root, "environment")
    config["servers"][0]["env_from"] = {"SERVER_VALUE": "RELF_MCP_VALUE"}
    monkeypatch.setenv("RELF_MCP_VALUE", "fixture-only")
    monkeypatch.setenv("RELF_MCP_UNUSED", "must-not-be-inherited")

    async def run():
        profile = r.RuntimeProfile(
            "stdio",
            "1",
            {"default": {"adapter": "offline-echo"}},
            {"tools": {"adapter": "mcp-stdio", "config": config}},
        )
        async with await r.RuntimeBuilder().abuild(profile, tmp_path / "run.sqlite") as runtime:
            flow = r.GraphWorkflowSpec(
                "read", [r.GraphNode("read", tool="mcp_read")], output=r.ValueRef("read")
            )
            result = await runtime.drive(
                runtime.submit(flow, {"value": 7}, command_id="same").run_id
            )
            assert result.state == "succeeded", result
            assert result.result["structuredContent"] == {
                "value": 7,
                "explicit": True,
                "leaked": False,
            }

    asyncio.run(run())
    gone(root)


def test_stdio_profile_rejects_undeclared_or_missing_environment_before_spawn(
    tmp_path, monkeypatch
):
    config = options(tmp_path, "environment")
    config["servers"][0]["env_from"] = {"SERVER_VALUE": "RELF_MCP_MISSING"}
    monkeypatch.delenv("RELF_MCP_MISSING", raising=False)
    profile = r.RuntimeProfile(
        "stdio",
        "1",
        {"default": {"adapter": "offline-echo"}},
        {"tools": {"adapter": "mcp-stdio", "config": config}},
    )

    async def run():
        with pytest.raises(ValidationError, match="RELF_MCP_MISSING"):
            await r.RuntimeBuilder().abuild(profile, tmp_path / "run.sqlite")

    asyncio.run(run())
    assert not (tmp_path / "pid").exists()


def test_stdio_profile_reads_selected_resource_as_managed_tool(tmp_path):
    root = tmp_path / "peer"
    config = options(root, "normal")
    config["servers"][0].update(
        content={"note": {"uri": "memo:receipt"}},
        policies={"note": {"version": "1", "effect": "read_only", "requires_approval": False}},
    )

    async def run():
        profile = r.RuntimeProfile(
            "stdio",
            "1",
            {"default": {"adapter": "offline-echo"}},
            {"tools": {"adapter": "mcp-stdio", "config": config}},
        )
        async with await r.RuntimeBuilder().abuild(profile, tmp_path / "run.sqlite") as runtime:
            flow = r.GraphWorkflowSpec(
                "note", [r.GraphNode("note", tool="mcp_note")], output=r.ValueRef("note")
            )
            result = await runtime.drive(runtime.submit(flow, {}, command_id="same").run_id)
            assert result.state == "succeeded", result
            assert result.result["contents"][0]["text"] == "fixture-resource"

    asyncio.run(run())
    assert [item["method"] for item in messages(root)] == ["server/discover", "resources/read"]


def test_modern_stdio_local_effect_recovery_keeps_the_original_key(tmp_path):
    import sqlite3
    from contextlib import closing

    root = tmp_path / "peer"
    config = options(root, "write-lost", write=True)
    profile = r.RuntimeProfile(
        "stdio",
        "1",
        {"default": {"adapter": "offline-echo"}},
        {"tools": {"adapter": "mcp-stdio", "config": config}},
    )
    flow = r.GraphWorkflowSpec(
        "write", [r.GraphNode("write", tool="mcp_write")], output=r.ValueRef("write")
    )

    async def run():
        async with await r.RuntimeBuilder().abuild(profile, tmp_path / "run.sqlite") as runtime:
            handle = runtime.submit(flow, {"value": 7}, command_id="same")
            first = await runtime.drive(handle.run_id)
            assert first.state == "waiting_approval"
            (pending,) = first.pending
        async with await r.RuntimeBuilder().abuild(profile, tmp_path / "run.sqlite") as runtime:
            assert runtime.submit(flow, {"value": 7}, command_id="same") == handle
            args = handle.run_id, pending["action_id"], pending["digest"]
            receipt = runtime.approve(*args, command_id="approve")
            assert runtime.approve(*args, command_id="approve") == receipt
            assert (await runtime.drive(handle.run_id)).state == "waiting_reconciliation"
        async with await r.RuntimeBuilder().abuild(profile, tmp_path / "run.sqlite") as runtime:
            done = await runtime.drive(handle.run_id)
            assert done.state == "succeeded", done
            assert done.result["structuredContent"] == {"value": 7}

    asyncio.run(run())
    calls = [
        item["params"]["arguments"] for item in messages(root) if item["method"] == "tools/call"
    ]
    assert len(calls) == 2 and calls[0] == calls[1]
    with closing(sqlite3.connect(root / "business.sqlite")) as db:
        assert db.execute("SELECT key,value FROM effects").fetchall() == [
            (calls[0]["effect_key"], 7)
        ]
    gone(root)


def test_modern_stdio_declared_schema_cannot_require_external_resolution(tmp_path):
    async def run():
        async with aclosing(transport(tmp_path, "external-schema")) as wire:
            with pytest.raises(r.ToolSourceError, match="local references"):
                await r.MCPToolSource(wire).list_tools()

    asyncio.run(run())
    assert not (tmp_path / "called").exists()
    gone(tmp_path)
