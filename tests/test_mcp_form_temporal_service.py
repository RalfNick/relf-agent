"""Managed MCP forms continue the original approved Temporal Action."""

import asyncio
import os
import sqlite3
import uuid
from contextlib import closing

import pytest

import relf_agent as r
from relf_agent.temporal import replay_temporal_history

from .test_mcp_form_elicitation import REVISION, operations, policy, reply, stdio_for
from .test_mcp_http_temporal_service import Provider

pytestmark = pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)


def test_mcp_forms_preserve_approval_and_effect_key_across_temporal_workers(tmp_path):
    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "forms-" + uuid.uuid4().hex
        scope = r.Scope("mcp-form", queue)
        registry = r.ComponentRegistry()
        registry.register("provider", "fixture", lambda config, context: Provider())
        seen_actions = []

        async def answer(form, invocation):
            assert invocation.scope == scope
            seen_actions.append(invocation.action_id)
            return await reply(form, invocation)

        async def tools(config, context):
            transport = context.own_async(stdio_for(tmp_path, "write", revision=REVISION))
            tool_registry = r.ToolRegistry()
            await r.register_tool_source(
                tool_registry,
                r.MCPToolSource(transport, elicitation=policy(answer)),
                policies={
                    "apply": r.ToolPolicy(
                        "fixture", effect="idempotent_write", effect_key_argument="effect_key"
                    )
                },
            )
            return tool_registry

        registry.register_async("tools", "forms", tools)
        profile = r.TemporalProfile(
            "forms",
            "1",
            {"default": {"adapter": "fixture"}},
            {
                "tools": {"adapter": "forms"},
                "effect_journal": {
                    "adapter": "postgres",
                    "config": {
                        "dsn_env": "RALF_TEST_POSTGRES_DSN",
                        "backend_id": "mcp-form-write",
                        "initialize": True,
                    },
                },
            },
        )
        builder = r.TemporalRuntimeBuilder(registry)
        spec = r.AgentSpec("write", "Use the declared tool", tools=("apply",))
        original, pending = None, None
        for phase in ("admit", "approve"):
            assembly = await builder.abuild(profile, scope=scope)
            try:
                await assembly.start_worker(client, task_queue=queue)
                engine = assembly.create_engine(client, task_queue=queue, activity_timeout=10)
                handle = await engine.submit(spec, "write", command_id="same")
                if phase == "admit":
                    original = handle
                    status = await engine.drive(handle.run_id, wait_seconds=20)
                    assert status.state == "waiting_approval", status
                    (pending,) = status.pending
                    assert not operations(tmp_path) and not seen_actions
                    continue
                assert handle == original
                args = handle.run_id, pending["action_id"], pending["digest"]
                receipt = await engine.approve(*args, command_id="approve")
                assert await engine.approve(*args, command_id="approve") == receipt
                done = await engine.drive(handle.run_id, wait_seconds=20)
                assert done.state == "succeeded" and done.result == "done", done
                action = next(item for item in done.actions if item["kind"] == "tool")
                assert seen_actions == [pending["action_id"]]
                with closing(sqlite3.connect(tmp_path / "business.sqlite")) as db:
                    assert db.execute("SELECT key,value FROM effects").fetchall() == [
                        (action["effect_key"], 7)
                    ]
                rows = operations(tmp_path)
                assert len(rows) == 2
                assert all(
                    row["params"]["arguments"] == {"effect_key": action["effect_key"], "value": 7}
                    for row in rows
                )
                history = await client.get_workflow_handle(handle.run_id).fetch_history()
                (tmp_path / "mcp-form-write-history.json").write_text(history.to_json())
                await replay_temporal_history(history, namespace=client.namespace)
            finally:
                await assembly.aclose(wait_timeout=30)

    asyncio.run(run())
