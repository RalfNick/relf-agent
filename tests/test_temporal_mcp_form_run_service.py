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
from .test_temporal_deployment_dispatch_service import _eventually

pytestmark = pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)


def _form_runtime(url):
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
    return r.TemporalRuntimeBuilder(factories), profile


@pytest.mark.parametrize(
    "mode",
    [
        "write-twice",
        "write-continuation-lost",
        "write-continuation-blocked",
        "write",
        "initial-denied",
    ],
)
def test_temporal_mcp_managed_forms_survive_worker_replacement(tmp_path, monkeypatch, mode):
    async def run(url):
        from temporalio.client import Client

        from relf_agent import temporal_mcp_form_activity

        approaching_admission, proceed = asyncio.Event(), asyncio.Event()
        if mode == "initial-denied":
            execute = temporal_mcp_form_activity.execute

            async def pause_before_admission(*args):
                approaching_admission.set()
                await proceed.wait()
                return await execute(*args)

            monkeypatch.setattr(temporal_mcp_form_activity, "execute", pause_before_admission)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "managed-forms-" + uuid.uuid4().hex
        scope = r.Scope("managed-forms", queue)
        builder, profile = _form_runtime(url)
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
                    if mode == "initial-denied":
                        try:
                            await asyncio.wait_for(approaching_admission.wait(), 10)
                            await engine.cancel(run_id, command_id="cancel-before-admission")
                        finally:
                            proceed.set()
                        diagnostics = await _eventually(
                            lambda e=engine, rid=run_id: e.diagnostics(rid),
                            lambda value: value.workflow["active_action"] is None,
                        )
                        assert diagnostics.workflow["quiescent"], diagnostics
                        assert diagnostics.snapshot.state == "cancelled"
                        action = next(
                            item for item in diagnostics.snapshot.actions if item["kind"] == "tool"
                        )
                        assert action["attempts"][0]["status"] == "not_dispatched"
                        assert diagnostics.budget["unknown"] == 0
                        assert not operations(tmp_path)
                        import psycopg

                        async with await psycopg.AsyncConnection.connect(
                            os.environ["RALF_TEST_POSTGRES_DSN"]
                        ) as connection:
                            rows = await connection.execute(
                                "SELECT count(*) FROM ralf_temporal_effects WHERE run_id = %s",
                                (run_id,),
                            )
                            assert await rows.fetchone() == (0,)
                        return
                    status = await engine.drive(run_id, wait_seconds=20)
                    assert status.state == "waiting_input", status.error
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
                    await engine.reconcile(
                        run_id, original["id"], {"applied": False}, command_id="confirm-cancelled"
                    )
                    diagnostics = await engine.diagnostics(run_id)
                    assert diagnostics.snapshot.state == "cancelled"
                    assert diagnostics.workflow["quiescent"]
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
                if mode in {"write-continuation-lost", "write-continuation-blocked"}:
                    activity_timed_out = mode == "write-continuation-blocked"
                    if activity_timed_out:
                        assert (tmp_path / "effect-committed").exists()
                        (tmp_path / "release-effect").touch()
                    assert status.state == "waiting_reconciliation", status
                    if activity_timed_out:
                        assert status.error["code"] == "activity_outcome_unknown"
                    diagnostics = await engine.diagnostics(run_id)
                    assert diagnostics.budget["unknown"] == 1
                    assert diagnostics.workflow["unknown_remote_execution"] is activity_timed_out
                    assert not diagnostics.workflow["quiescent"]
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
                    diagnostics = await engine.diagnostics(run_id)
                    assert diagnostics.workflow["quiescent"] is not activity_timed_out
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

    with peer(tmp_path, "write" if mode == "initial-denied" else mode) as url:
        asyncio.run(run(url))


def test_initial_mcp_form_activity_expires_before_history_claim(tmp_path):
    async def run(url):
        from temporalio.client import Client
        from temporalio.worker import Worker

        from relf_agent.temporal import TemporalEngine, _workflow_runner
        from relf_agent.temporal_workflow import (
            TemporalCommandRegistryWorkflow,
            TemporalRunWorkflow,
        )

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "managed-forms-" + uuid.uuid4().hex
        scope = r.Scope("managed-forms", queue)
        builder, profile = _form_runtime(url)
        spec = r.AgentSpec("write", "Use the registered tool", tools=("apply",))
        assembly = await builder.abuild(profile, scope=scope)
        release = assembly.release
        try:
            await assembly.start_worker(client, task_queue=queue)
            engine = assembly.create_engine(client, task_queue=queue, activity_timeout=2)
            run_id = (await engine.submit(spec, "write", command_id="same", budget=3)).run_id
            status = await engine.drive(run_id, wait_seconds=20)
            assert status.state == "waiting_approval", status
            (approval,) = status.pending
        finally:
            await assembly.aclose(wait_timeout=30)

        async with Worker(
            client,
            task_queue=queue,
            workflow_runner=_workflow_runner(),
            workflows=[TemporalCommandRegistryWorkflow, TemporalRunWorkflow],
        ):
            engine = TemporalEngine(
                client, task_queue=queue, scope=scope, release=release, activity_timeout=2
            )
            await engine.approve(
                run_id, approval["action_id"], approval["digest"], command_id="approve"
            )
            diagnostics = await _eventually(
                lambda: engine.diagnostics(run_id),
                lambda value: value.snapshot.state in {"failed", "waiting_reconciliation"},
            )
            history = await client.get_workflow_handle(run_id).fetch_history()
            (tmp_path / "mcp-unclaimed-timeout-history.json").write_text(history.to_json())
            timeouts = [
                event["activityTaskTimedOutEventAttributes"]["failure"]["timeoutFailureInfo"][
                    "timeoutType"
                ]
                for event in json.loads(history.to_json())["events"]
                if "activityTaskTimedOutEventAttributes" in event
            ]
            assert len(timeouts) == 1 and timeouts[0] in {
                "TIMEOUT_TYPE_SCHEDULE_TO_START",
                "TIMEOUT_TYPE_SCHEDULE_TO_CLOSE",
            }, timeouts
            assert diagnostics.snapshot.state == "failed"
            assert diagnostics.snapshot.error == {"code": "mcp_form_not_started"}
            action = next(item for item in diagnostics.snapshot.actions if item["kind"] == "tool")
            assert action["attempts"][0]["status"] == "not_dispatched"
            assert diagnostics.workflow["quiescent"]
            assert diagnostics.budget["unknown"] == 0
            assert not operations(tmp_path)
            await r.replay_temporal_history(history, namespace=client.namespace)

    with peer(tmp_path, "write") as url:
        asyncio.run(run(url))
