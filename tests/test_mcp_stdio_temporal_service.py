"""Modern MCP stdio recovery on a real Temporal worker and PostgreSQL journal."""

import asyncio
import os
import sqlite3
import uuid
from contextlib import closing

import pytest

import relf_agent as r
from relf_agent.temporal import replay_temporal_history

from .test_mcp_http_temporal_service import Provider
from .test_mcp_stdio_modern import messages, options

pytestmark = pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)


def test_modern_stdio_temporal_recovers_lost_receipt_without_resending(tmp_path):
    root = tmp_path / "peer"
    config = options(root, "write-lost", write=True)
    profile = r.TemporalProfile(
        "stdio",
        "1",
        {"default": {"adapter": "mcp-fixture"}},
        {
            "tools": {"adapter": "mcp-stdio", "config": config},
            "effect_journal": {
                "adapter": "postgres",
                "config": {
                    "dsn_env": "RALF_TEST_POSTGRES_DSN",
                    "backend_id": "stdio",
                    "initialize": True,
                },
            },
        },
    )
    queue = "mcp-stdio-" + uuid.uuid4().hex
    scope = r.Scope("mcp-service", queue)
    spec = r.AgentSpec("write", "Use the declared tool", tools=("mcp_write",))

    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        registry = r.ComponentRegistry()
        registry.register("provider", "mcp-fixture", lambda config, context: Provider())
        builder = r.TemporalRuntimeBuilder(registry)
        original, pending, action = None, None, None
        for phase in ("admit", "send", "recover"):
            assembly = await builder.abuild(profile, scope=scope)
            try:
                await assembly.start_worker(client, task_queue=queue)
                engine = assembly.create_engine(client, task_queue=queue, activity_timeout=5)
                handle = await engine.submit(spec, "write", command_id="same")
                if phase == "admit":
                    original = handle
                    status = await engine.drive(handle.run_id, wait_seconds=20)
                    assert status.state == "waiting_approval" and not (root / "called").exists()
                    (pending,) = status.pending
                elif phase == "send":
                    assert handle == original
                    args = handle.run_id, pending["action_id"], pending["digest"]
                    receipt = await engine.approve(*args, command_id="approve")
                    assert await engine.approve(*args, command_id="approve") == receipt
                    status = await engine.drive(handle.run_id, wait_seconds=20)
                    assert status.state == "waiting_reconciliation", status
                    action = next(item for item in status.actions if item["kind"] == "tool")
                else:
                    assert handle == original
                    assert (
                        await engine.drive(handle.run_id, wait_seconds=20)
                    ).state == "waiting_reconciliation"
                    await engine.reconcile(
                        handle.run_id, action["id"], command_id="query", query=True
                    )
                    assert (
                        await engine.drive(handle.run_id, wait_seconds=20)
                    ).state == "waiting_reconciliation"
                    with closing(sqlite3.connect(root / "business.sqlite")) as db:
                        assert db.execute("SELECT key,value FROM effects").fetchall() == [
                            (action["effect_key"], 7)
                        ]
                    await engine.reconcile(
                        handle.run_id,
                        action["id"],
                        {
                            "content": [{"type": "text", "text": "confirmed"}],
                            "structuredContent": {"value": 7},
                        },
                        command_id="verified-effect",
                    )
                    done = await engine.drive(handle.run_id, wait_seconds=20)
                    assert done.state == "succeeded" and done.result == "done", done
                    history = await client.get_workflow_handle(handle.run_id).fetch_history()
                    (tmp_path / "mcp-modern-stdio-history.json").write_text(history.to_json())
                    await replay_temporal_history(history, namespace=client.namespace)
            finally:
                await assembly.aclose(wait_timeout=30)

    asyncio.run(run())
    assert sum(item["method"] == "tools/call" for item in messages(root)) == 1
