"""MCP form replies stay with their original Temporal Workflow and Action."""

import asyncio
import json
import os
import sqlite3
import uuid
from contextlib import closing

import pytest

import relf_agent as r

from .mcp_form_fixture import STATE, peer
from .test_mcp_form_elicitation import REVISION, operations
from .test_mcp_http_temporal_service import Provider

pytestmark = pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)


@pytest.mark.parametrize("mode", ["write-twice", "write-continuation-lost", "write"])
def test_temporal_mcp_managed_forms_survive_worker_replacement(tmp_path, mode):
    async def run(url):
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "managed-forms-" + uuid.uuid4().hex
        scope = r.Scope("managed-forms", queue)
        factories = r.ComponentRegistry()
        factories.register("provider", "fixture", lambda config, context: Provider())

        async def tools(config, context):
            wire = context.own_async(
                r.MCPHTTPTransport(url, version="fixture", protocol_version=REVISION)
            )
            source = r.MCPToolSource(
                wire,
                durable_forms=r.MCPFormPolicy(version="fixture", allowed_fields=["region", "zone"]),
            )
            registry = r.ToolRegistry()
            await r.register_tool_source(
                registry,
                source,
                policies={
                    "apply": r.ToolPolicy(
                        "fixture", effect="idempotent_write", effect_key_argument="effect_key"
                    ),
                },
            )
            return registry

        factories.register_async("tools", "forms", tools)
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
                        "backend_id": "mcp-native-effects",
                        "initialize": True,
                    },
                },
            },
        )
        builder = r.TemporalRuntimeBuilder(factories)
        spec = r.AgentSpec("write", "Use the registered tool", tools=("apply",))
        original = first = last_receipt = None
        for phase in (
            ("approve", "reply", "finish") if mode == "write-twice" else ("approve", "finish")
        ):
            assembly = await builder.abuild(profile, scope=scope)
            try:
                await assembly.start_worker(client, task_queue=queue)
                engine = assembly.create_engine(client, task_queue=queue, activity_timeout=8)
                handle = await engine.submit(spec, "write", command_id="same", budget=3)
                run_id = handle.run_id
                if phase == "approve":
                    status = await engine.drive(run_id, wait_seconds=20)
                    assert status.state == "waiting_approval", status
                    (approval,) = status.pending
                    assert not operations(tmp_path)
                    await engine.approve(
                        run_id, approval["action_id"], approval["digest"], command_id="approve"
                    )
                    status = await engine.drive(run_id, wait_seconds=20)
                    assert status.state == "waiting_input", status
                    (first,) = status.pending
                    original = next(a for a in status.actions if a["kind"] == "tool")
                    assert first["source"]["kind"] == "mcp-form"
                    assert STATE not in json.dumps(status.actions)
                    assert len(operations(tmp_path)) == 1
                    if mode == "write-twice":
                        other = (await engine.submit(spec, "write", command_id="competing")).run_id
                        other_status = await engine.drive(other, wait_seconds=20)
                        assert other_status.state == "waiting_approval", other_status
                        (other_approval,) = other_status.pending
                        await engine.approve(
                            other,
                            other_approval["action_id"],
                            other_approval["digest"],
                            command_id="approve-competing",
                        )
                        other_status = await engine.drive(other, wait_seconds=20)
                        assert other_status.state == "waiting_reconciliation", other_status
                        assert other_status.error["code"] == "prior_effect_unknown"
                        assert len(operations(tmp_path)) == 1
                        await engine.cancel(other, command_id="cancel-competing")
                    continue
                status = await engine.drive(run_id, wait_seconds=20)
                assert status.state == "waiting_input", status
                (question,) = status.pending
                if mode == "write":
                    await engine.cancel(run_id, command_id="cancel-while-waiting")
                    status = await engine.drive(run_id, wait_seconds=20)
                    assert status.state == "cancelled" and not status.pending, status
                    assert (
                        next(a for a in status.actions if a["kind"] == "tool")["status"]
                        == "outcome_unknown"
                    )
                    assert len(operations(tmp_path)) == 1
                    continue
                key = "zone" if last_receipt is not None else "region"
                if last_receipt is None:
                    assert first == question
                invalid = await engine.send_input(
                    run_id,
                    question["pending_id"],
                    question["target_digest"],
                    {key: {"action": "other"}},
                    command_id="invalid-" + key,
                )
                assert (
                    invalid.apply_state == "rejected"
                    and invalid.outcome["reason"] == "invalid_input"
                )
                args = (
                    run_id,
                    question["pending_id"],
                    question["target_digest"],
                    {key: {"action": "accept", "content": {key: "west"}}},
                )
                receipt = await engine.send_input(*args, command_id=key)
                assert receipt.apply_state == "applied"
                assert await engine.send_input(*args, command_id=key) == receipt
                last_receipt = receipt
                status = await engine.drive(run_id, wait_seconds=20)
                if phase == "reply":
                    assert status.state == "waiting_input", status
                    assert status.pending[0]["pending_id"] != first["pending_id"]
                    continue
                if mode == "write-continuation-lost":
                    assert status.state == "waiting_reconciliation", status
                    await engine.reconcile(
                        run_id,
                        original["id"],
                        {
                            "content": [{"type": "text", "text": "applied"}],
                            "structuredContent": {"value": 7},
                        },
                        command_id="confirm",
                    )
                    status = await engine.drive(run_id, wait_seconds=20)
                assert status.state == "succeeded" and status.result == "done", status
                action = next(a for a in status.actions if a["kind"] == "tool")
                assert (action["id"], action["effect_key"]) == (
                    original["id"],
                    original["effect_key"],
                )
                assert [a["id"] for a in action["attempts"]] == [original["attempts"][0]["id"]]
                with closing(sqlite3.connect(tmp_path / "business.sqlite")) as db:
                    assert db.execute("SELECT key,value FROM effects").fetchall() == [
                        (original["effect_key"], 7)
                    ]
                assert len(operations(tmp_path)) == (3 if mode == "write-twice" else 2)
                history = await client.get_workflow_handle(run_id).fetch_history()
                wire_history = json.loads(history.to_json())
                scheduled = [
                    event["activityTaskScheduledEventAttributes"]["activityId"]
                    for event in wire_history["events"]
                    if event.get("activityTaskScheduledEventAttributes", {})
                    .get("activityType", {})
                    .get("name")
                    == "ralf.temporal.tool.v1"
                ]
                marker = original["attempts"][0]["id"] + ":mcp-form:"
                assert scheduled == [
                    marker + str(number) for number in range(len(operations(tmp_path)))
                ]
                (tmp_path / "mcp-managed-form-history.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=client.namespace)
            finally:
                await assembly.aclose(wait_timeout=30)

    with peer(tmp_path, mode) as url:
        asyncio.run(run(url))
