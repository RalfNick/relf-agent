"""Resume the original MCP response without sending a second tool call."""

import asyncio
import sqlite3
import threading

import pytest

from relf_agent import (
    GraphNode,
    GraphWorkflowSpec,
    MCPToolSource,
    RuntimeBuilder,
    RuntimeProfile,
    ToolSourceError,
    ValueRef,
)
from relf_agent.errors import ValidationError

from .mcp_http_fixture import (
    OAUTH_SECRET,
    OAUTH_TOKEN,
    descriptor,
    oauth_declaration,
    peer,
    trust_loopback_tls,
)
from .test_cli_tools import context
from .test_mcp_http import business_calls, transport
from .test_mcp_http_configuration import config


@pytest.mark.parametrize("mode", ["resume-eof", "resume-disconnect", "resume-retry"])
def test_resumable_sse_reads_the_result_from_the_original_session(mode):
    with peer(mode) as (url, calls, _, _):

        async def run():
            wire = transport(url, resume_streams=True)
            try:
                assert wire.identity["resume_streams"] is True
                result = await MCPToolSource(wire).call_tool(descriptor(), {"value": 7}, context())
                assert result["structuredContent"] == {"value": 7}
            finally:
                await wire.aclose()

        asyncio.run(run())
        (request,) = business_calls(calls)
        (resumed,) = [c for c in calls if c["verb"] == "GET"]
        assert resumed["headers"]["Last-Event-ID"] == "resume-43"
        assert resumed["headers"]["MCP-Session-Id"] == request["headers"]["MCP-Session-Id"]
        assert [c["verb"] for c in calls][-3:] == ["POST", "GET", "DELETE"]


@pytest.mark.parametrize(
    ("mode", "enabled", "get_count"),
    [
        ("resume-eof", False, 0),
        ("resume-no-cursor", True, 0),
        ("resume-long-retry", True, 0),
        ("resume-invalid-cursor", True, 0),
        ("resume-incomplete-cursor", True, 0),
        ("resume-malformed-data", True, 0),
        ("resume-unlabelled-data", True, 0),
        ("resume-session-changed", True, 1),
        ("resume-unavailable", True, 1),
        ("resume-incorrect-rpc", True, 1),
        ("resume-get-ended", True, 1),
        ("resume-json", True, 1),
    ],
)
def test_failed_resume_never_resends_or_reinitializes_a_business_request(mode, enabled, get_count):
    with peer(mode) as (url, calls, _, _):

        async def run():
            wire = transport(url, resume_streams=enabled)
            try:
                with pytest.raises(ToolSourceError) as error:
                    await MCPToolSource(wire).call_tool(descriptor(), {"value": 7}, context())
                assert "private-" not in str(error.value)
            finally:
                await wire.aclose()

        asyncio.run(run())
        assert len(business_calls(calls)) == 1
        assert sum(c["verb"] == "GET" for c in calls) == get_count
        assert sum((c["message"] or {}).get("method") == "initialize" for c in calls) == 1


def test_cancelled_continuation_delay_never_opens_get(monkeypatch):
    from relf_agent.mcp_http_session import Session

    entered = threading.Event()
    resume = Session._resume

    def traced(session, *args):
        entered.set()
        return resume(session, *args)

    monkeypatch.setattr(Session, "_resume", traced)

    with peer("resume-cancel-retry") as (url, calls, _, _):

        async def run():
            wire = transport(url, resume_streams=True)
            task = asyncio.create_task(
                MCPToolSource(wire).call_tool(descriptor(), {"value": 7}, context())
            )
            try:
                reached_delay = await asyncio.to_thread(entered.wait, 3)
                assert reached_delay
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            finally:
                await wire.aclose()

        asyncio.run(run())
        assert len(business_calls(calls)) == 1
        assert not any(c["verb"] == "GET" for c in calls)


def test_legacy_transport_identity_is_unchanged_when_resume_is_disabled():
    url = "http://127.0.0.1:1/mcp"
    original = transport(url)
    assert original.identity == transport(url, resume_streams=False).identity
    assert "resume_streams" not in original.identity
    assert transport(url, resume_streams=True).identity != original.identity
    with pytest.raises(ValidationError):
        transport(url, resume_streams=1)


@pytest.mark.parametrize("persistent,oauth", [(False, False), (True, False), (True, True)])
def test_declared_resume_uses_original_approval_and_persists_one_write_after_reopen(
    tmp_path, persistent, oauth, monkeypatch
):
    tls = trust_loopback_tls(tmp_path, monkeypatch) if oauth else None
    with peer("resume-disconnect", write=True, root=tmp_path, oauth_tls=tls) as (url, calls, _, _):
        declared = config(url, write=True, effect="unqueryable_write")
        declared["servers"][0]["resume_streams"] = True
        declared["servers"][0]["persistent_session"] = persistent
        if oauth:
            declared["servers"][0]["oauth_client_credentials"] = oauth_declaration(url)
        profile = RuntimeProfile(
            "mcp-resume",
            "1",
            {"default": {"adapter": "offline-echo"}},
            {"tools": {"adapter": "mcp-http", "config": declared}},
        )
        flow = GraphWorkflowSpec(
            "write", [GraphNode("write", tool="mcp_write")], output=ValueRef("write")
        )
        path = tmp_path / "runs.sqlite"

        async def run():
            async with await RuntimeBuilder().abuild(profile, path) as runtime:
                h = runtime.submit(flow, {"value": 7}, command_id="same")
                paused = await runtime.drive(h.run_id)
                assert paused.state == "waiting_approval" and not business_calls(calls)
                (pending,) = paused.pending

            async with await RuntimeBuilder().abuild(profile, path) as runtime:
                assert runtime.submit(flow, {"value": 7}, command_id="same") == h
                args = (h.run_id, pending["action_id"], pending["digest"])
                receipt = runtime.approve(*args, command_id="approve")
                assert runtime.approve(*args, command_id="approve") == receipt
                done = await runtime.drive(h.run_id)
                assert done.state == "succeeded" and done.result["structuredContent"]["value"] == 7
                if oauth:
                    assert OAUTH_SECRET not in repr(done) and OAUTH_TOKEN not in repr(done)

        asyncio.run(run())
        assert len(business_calls(calls)) == 1
        assert sum(c["verb"] == "GET" for c in calls) == 1
        if oauth:
            assert sum(c["verb"] == "TOKEN" for c in calls) == 2
        with sqlite3.connect(tmp_path / "business.sqlite") as connection:
            assert connection.execute("SELECT count(*) FROM effects").fetchone()[0] == 1
