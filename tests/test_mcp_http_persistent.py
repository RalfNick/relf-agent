"""Runtime-owned MCP HTTP sessions retain server state on successfully completed operations."""

import asyncio
import threading
from dataclasses import replace

import pytest

from relf_agent import MCPToolSource, Scope, ToolSourceError
from relf_agent.errors import AuthorizationDenied, DefinitionMismatch, ValidationError

from .mcp_http_fixture import descriptor, peer
from .test_cli_tools import context
from .test_mcp_http import business_calls, transport


def initializations(calls):
    return [c for c in calls if (c["message"] or {}).get("method") == "initialize"]


def test_negotiated_session_is_reused_with_one_scope_and_unique_increasing_rpc_ids():
    with peer("persistent-state") as (url, calls, _, _):
        scope = Scope("workspace-a", "principal-a")

        async def run():
            wire = transport(url, persistent_session=True, session_scope=scope)
            source = MCPToolSource(wire)
            allowed = replace(context(), scope=scope)
            other = replace(context(), scope=Scope("workspace-a", "principal-b"))
            try:
                assert await source.list_tools() == (descriptor(),)
                one = await source.call_tool(descriptor(), {"value": 1}, allowed)
                recorded = len(calls)
                with pytest.raises(AuthorizationDenied):
                    await source.call_tool(descriptor(), {"value": 2}, other)
                assert len(calls) == recorded
                two = await source.call_tool(descriptor(), {"value": 2}, allowed)
                assert [value["structuredContent"]["session_count"] for value in (one, two)] == [
                    1,
                    2,
                ]
                assert all(c["verb"] != "DELETE" for c in calls)
                assert "MCP-Session-Id" not in repr(wire.identity)
            finally:
                await asyncio.gather(wire.aclose(), wire.aclose())
            with pytest.raises(ToolSourceError, match="closing"):
                await source.list_tools()

        asyncio.run(run())
        assert len(initializations(calls)) == 1
        assert len(business_calls(calls)) == 2
        assert sum(c["verb"] == "DELETE" for c in calls) == 1
        assert {c["headers"]["MCP-Session-Id"] for c in calls if c not in initializations(calls)}
        assert (
            len({c["headers"]["MCP-Session-Id"] for c in calls if c not in initializations(calls)})
            == 1
        )
        ids = [c["message"]["id"] for c in calls if type((c["message"] or {}).get("id")) is int]
        assert ids == sorted(set(ids))


def test_expired_session_is_retired_without_replaying_current_request():
    with peer("persistent-expiry") as (url, calls, _, _):

        async def run():
            wire = transport(url, persistent_session=True)
            source = MCPToolSource(wire)
            try:
                await source.list_tools()
                with pytest.raises(ToolSourceError) as error:
                    await source.call_tool(descriptor(), {"value": 7}, context())
                assert "private-" not in str(error.value)
                assert len(initializations(calls)) == 1
                assert len(business_calls(calls)) == 1
                result = await source.call_tool(descriptor(), {"value": 8}, context())
                assert result["structuredContent"] == {"value": 8}
            finally:
                await wire.aclose()

        asyncio.run(run())
        first, second = business_calls(calls)
        assert first["headers"]["MCP-Session-Id"] != second["headers"]["MCP-Session-Id"]
        assert len(initializations(calls)) == 2


@pytest.mark.parametrize("mode", ["persistent-drift", "persistent-no-id"])
def test_session_never_bypasses_session_or_pinned_schema_validation(mode):
    with peer(mode) as (url, calls, _, _):

        async def run():
            wire = transport(url, persistent_session=True)
            source = MCPToolSource(wire)
            try:
                if mode == "persistent-drift":
                    await source.list_tools()
                    with pytest.raises(DefinitionMismatch):
                        await source.call_tool(descriptor(), {"value": 1}, context())
                else:
                    with pytest.raises(ToolSourceError, match="session identifier"):
                        await source.list_tools()
            finally:
                await wire.aclose()

        asyncio.run(run())
        assert not business_calls(calls)
        assert len(initializations(calls)) == 1


def test_cancelled_queued_call_and_interrupted_close_track_actual_session_ownership(monkeypatch):
    import relf_agent.mcp_http_session as sessions

    with peer("hang") as (url, calls, started, release):
        queued = threading.Event()
        close_started, close_release = threading.Event(), threading.Event()
        original_close = sessions.Session.close

        def held_close(session):
            close_started.set()
            assert close_release.wait(5)
            return original_close(session)

        monkeypatch.setattr(sessions.Session, "close", held_close)

        async def run():
            wire = transport(url, persistent_session=True)
            source = MCPToolSource(wire)
            original_execute = wire._execute

            def observed_execute(token, method, params, expected, stopped):
                if params.get("arguments", {}).get("value") == 2:
                    queued.set()
                return original_execute(token, method, params, expected, stopped)

            monkeypatch.setattr(wire, "_execute", observed_execute)
            first = asyncio.create_task(source.call_tool(descriptor(), {"value": 1}, context()))
            second = closing = completion = None
            try:
                assert await asyncio.to_thread(started.wait, 3)
                second = asyncio.create_task(
                    source.call_tool(descriptor(), {"value": 2}, context())
                )
                assert await asyncio.to_thread(queued.wait, 3)
                second.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await second
                release.set()
                assert (await first)["structuredContent"] == {"value": 1}
                closing = asyncio.create_task(wire.aclose())
                assert await asyncio.to_thread(close_started.wait, 3)
                closing.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await closing
                completion = asyncio.create_task(wire.aclose())
                await asyncio.sleep(0)
                assert not completion.done()
            finally:
                release.set()
                close_release.set()
                tasks = [task for task in (first, second, closing, completion) if task is not None]
                await asyncio.gather(*tasks, return_exceptions=True)
                await wire.aclose()
            assert completion is not None and completion.result() is None

        asyncio.run(run())
        assert len(business_calls(calls)) == 1
        assert len(initializations(calls)) == 1
        assert sum(c["verb"] == "DELETE" for c in calls) == 1


def test_persistent_session_identity_is_opt_in_and_scope_is_validated_before_opening():
    url = "http://127.0.0.1:1/mcp"
    default = transport(url)
    assert default.identity == transport(url, persistent_session=False).identity
    assert "persistent_session" not in default.identity
    one = transport(url, persistent_session=True, session_scope=Scope("a", "alice"))
    two = transport(url, persistent_session=True, session_scope=Scope("a", "bob"))
    assert one.identity != two.identity
    for options in ({"persistent_session": 1}, {"persistent_session": True, "session_scope": "a"}):
        with pytest.raises(ValidationError):
            transport(url, **options)
