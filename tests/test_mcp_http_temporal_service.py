"""Actual MCP HTTP Activity, original durable journal and History recovery."""

import asyncio
import json
import os
import sqlite3
import uuid
from contextlib import closing

import pytest

from relf_agent import (
    AgentSpec,
    ComponentRegistry,
    ModelResponse,
    Scope,
    TemporalProfile,
    TemporalRuntimeBuilder,
    ToolCall,
)
from relf_agent.temporal import replay_temporal_history

from .mcp_http_fixture import OAUTH_SECRET, OAUTH_TOKEN, oauth_declaration, peer, trust_loopback_tls
from .test_mcp_http import business_calls
from .test_mcp_http_configuration import config

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)


class Provider:
    identity = {"kind": "mcp-http-activity-fixture", "version": "1"}

    async def complete(self, messages, tools):
        if any(item["role"] == "tool" for item in messages):
            return ModelResponse(output="done")
        return ModelResponse(
            tool_calls=[ToolCall(tools[0]["function"]["name"], {"value": 7}, call_id="apply")]
        )


@pytest.mark.parametrize(
    "mode,write",
    [
        ("sse", False),
        ("json", True),
        ("sse", True),
        ("write-lost", True),
        ("resume-disconnect", True),
        ("resume-unavailable", True),
        ("persistent-state", True),
        ("oauth-resume-disconnect", True),
        ("modern-sse", False),
        ("modern-write-lost", True),
    ],
)
def test_actual_mcp_http_approval_restart_effect_evidence_and_history(
    tmp_path, mode, write, monkeypatch
):
    if write and not os.getenv("RALF_TEST_POSTGRES_DSN"):
        pytest.skip("requires actual PostgreSQL EffectJournal")
    oauth = mode.startswith("oauth-")
    mode = mode.removeprefix("oauth-")
    tls = trust_loopback_tls(tmp_path, monkeypatch) if oauth else None
    with peer(mode, root=tmp_path, write=write, oauth_tls=tls) as (url, calls, _, _):

        async def run():
            from temporalio.client import Client

            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "mcp-http-" + uuid.uuid4().hex
            declared = config(url, write=write)
            if mode.startswith("modern-"):
                declared["servers"][0]["protocol_version"] = "2026-07-28"
            if mode.startswith("resume-"):
                declared["servers"][0]["resume_streams"] = True
            if mode == "persistent-state" or oauth:
                declared["servers"][0]["persistent_session"] = True
            if oauth:
                declared["servers"][0]["oauth_client_credentials"] = oauth_declaration(url)
            declared["servers"][0]["policies"]["write" if write else "read"][
                "requires_approval"
            ] = True
            components = {"tools": {"adapter": "mcp-http", "config": declared}}
            if write:
                components["effect_journal"] = {
                    "adapter": "postgres",
                    "config": {
                        "dsn_env": "RALF_TEST_POSTGRES_DSN",
                        "backend_id": "mcp-http-effects",
                        "initialize": True,
                    },
                }
            profile = TemporalProfile(
                "mcp-http", "1", {"default": {"adapter": "mcp-fixture"}}, components
            )
            registry = ComponentRegistry()
            registry.register("provider", "mcp-fixture", lambda config, context: Provider())
            original = None
            scope = Scope("mcp-http-service", queue)
            lost = mode in {"write-lost", "resume-unavailable", "modern-write-lost"}
            for index in range(3 if lost else 2):
                assembly = await TemporalRuntimeBuilder(registry).abuild(profile, scope=scope)
                try:
                    await assembly.start_worker(client, task_queue=queue)
                    engine = assembly.create_engine(client, task_queue=queue, activity_timeout=5)
                    handle = await engine.submit(
                        AgentSpec(
                            "query",
                            "Use declared tool",
                            tools=("mcp_write" if write else "mcp_read",),
                        ),
                        "query",
                        command_id="same",
                    )
                    if index == 0:
                        original = handle
                        status = await engine.drive(handle.run_id, wait_seconds=20)
                        assert status.state == "waiting_approval" and not business_calls(calls), (
                            status.error
                        )
                        pending = status.pending[0]
                    else:
                        assert handle == original
                        receipt = await engine.approve(
                            handle.run_id,
                            pending["action_id"],
                            pending["digest"],
                            command_id="approve",
                        )
                        assert (
                            await engine.approve(
                                handle.run_id,
                                pending["action_id"],
                                pending["digest"],
                                command_id="approve",
                            )
                            == receipt
                        )
                        status = await engine.drive(handle.run_id, wait_seconds=20)
                        if lost and index == 1:
                            assert status.state == "waiting_reconciliation", status
                            assert len(business_calls(calls)) == 1
                        elif lost:
                            # Original Temporal reconciliation never resends an
                            # unknown handler, including an idempotent one.
                            assert status.state == "waiting_reconciliation", status
                            action = next(item for item in status.actions if item["kind"] == "tool")
                            await engine.reconcile(
                                handle.run_id, action["id"], command_id="query", query=True
                            )
                            assert (
                                await engine.drive(handle.run_id, wait_seconds=20)
                            ).state == "waiting_reconciliation"
                            assert len(business_calls(calls)) == 1
                            with closing(
                                sqlite3.connect(tmp_path / "business.sqlite")
                            ) as connection:
                                output = json.loads(
                                    connection.execute(
                                        "SELECT result FROM effects WHERE key=?",
                                        (action["effect_key"],),
                                    ).fetchone()[0]
                                )
                            evidence = {
                                "content": [{"type": "text", "text": "confirmed"}],
                                "structuredContent": output,
                            }
                            receipt = await engine.reconcile(
                                handle.run_id,
                                action["id"],
                                evidence,
                                command_id="verified-business-receipt",
                            )
                            assert (
                                await engine.reconcile(
                                    handle.run_id,
                                    action["id"],
                                    evidence,
                                    command_id="verified-business-receipt",
                                )
                                == receipt
                            )
                            done = await engine.drive(handle.run_id, wait_seconds=20)
                            assert done.state == "succeeded" and done.result == "done", done
                        else:
                            assert status.state == "succeeded" and status.result == "done", status
                        if oauth:
                            assert OAUTH_TOKEN not in repr(status) and OAUTH_SECRET not in repr(
                                status
                            )
                        history = await client.get_workflow_handle(handle.run_id).fetch_history()
                        if mode.startswith("modern-"):
                            (tmp_path / "mcp-modern-history.json").write_text(history.to_json())
                        await replay_temporal_history(history, namespace=client.namespace)
                finally:
                    await assembly.aclose(wait_timeout=30)

        asyncio.run(run())
        requests = business_calls(calls)
        assert len(requests) == 1
        if oauth:
            assert sum(c["verb"] == "TOKEN" for c in calls) == 2
        if mode == "persistent-state":
            methods = [(c["message"] or {}).get("method") for c in calls]
            assert methods.count("initialize") == 2
            assert sum(c["verb"] == "DELETE" for c in calls) == 2
            assert (
                requests[0]["headers"]["MCP-Session-Id"]
                == [
                    c["headers"]["MCP-Session-Id"]
                    for c in calls
                    if (c["message"] or {}).get("method") == "notifications/initialized"
                ][-1]
            )
        if mode.startswith("resume-"):
            (resumed,) = [c for c in calls if c["verb"] == "GET"]
            assert resumed["headers"]["Last-Event-ID"] == "resume-43"
            assert resumed["headers"]["MCP-Session-Id"] == requests[0]["headers"]["MCP-Session-Id"]
        if write:
            assert (
                len({item["message"]["params"]["arguments"]["effect_key"] for item in requests})
                == 1
            )
            with closing(sqlite3.connect(tmp_path / "business.sqlite")) as connection:
                assert connection.execute("SELECT count(*) FROM effects").fetchone()[0] == 1
