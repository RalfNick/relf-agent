"""Prove the original verifier Action survives an actual Worker process exit."""

import asyncio
import os
import signal
import sqlite3
import uuid
from contextlib import closing

import pytest

import relf_agent as r
from relf_agent.errors import CapacityExceeded
from relf_agent.spec_codec import decode_spec
from relf_agent.temporal_state import TOOL_ACTIVITY

from .temporal_executor_verifier_worker import REPAIR, make_runtime
from .temporal_workflow_nodes_worker import close_runtime
from .test_graph_shared_state import pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_scoped_capacity_service import discover_owned_descendants
from .test_temporal_workflow_nodes_service import Workers, calls, replay_all

MODULE = "tests.temporal_executor_verifier_worker"


async def root_capacity(engine, held):
    return await _eventually(
        engine.root_capacity,
        lambda capacity: (
            capacity is not None
            and (capacity.held_root_runs, capacity.configured_limit) == (held, 1)
        ),
    )


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize(
    "mode",
    [
        "running",
        "reply-lost",
        "reply-lost-replan",
        "deployment-running",
        "deployment-inner-ended",
        "deployment-reply-lost",
        "deployment-reply-lost-replan",
    ],
)
def test_worker_loss_preserves_verifier_effect_and_end_boundaries(tmp_path, mode):
    async def exercise():
        from temporalio.client import Client, WorkflowExecutionStatus
        from temporalio.service import RPCError, RPCStatusCode

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "executor-verifier-loss-" + uuid.uuid4().hex
        execution, definition = make_runtime(tmp_path, mode, "controller", queue)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("executor-verifier-loss", queue),
            release=execution.orchestration_release,
            activity_timeout=10,
        )
        owned = {engine.command_registry_id}
        deployment = mode.startswith("deployment-")
        window = mode.removeprefix("deployment-")
        reply_lost = window != "running"
        replanning = window == "reply-lost-replan"
        outer_ended = window.startswith("reply-lost")
        peers = Workers(client, queue, tmp_path, mode, execution.orchestration_release, None)
        try:
            original = await peers.start("initial", module=MODULE)
            async with r.Runtime.from_temporal(engine) as runtime:

                async def submit():
                    return await runtime.submit(
                        definition, {"quantity": 3}, budget=20, command_id="submit"
                    )

                task = await submit()
                root = task.ref.run_id
                owned.add(root)
                pending = await pause(task, 35)
                child = r.RunRef.from_dict(pending["ref"]).run_id
                owned.add(child)
                if deployment:
                    await root_capacity(engine, 1)
                action_id = pending["action_id"]
                args = (child, action_id, pending["digest"])
                approval = await engine.approve(*args, command_id="approved")

                async def entered():
                    return calls(tmp_path)

                await _eventually(
                    entered, lambda entries: any(x["kind"] == "execute" for x in entries)
                )
                if reply_lost:
                    assert await asyncio.wait_for(original.wait(), 20) == 77
                else:
                    await peers.kill(original)
                    assert original.returncode == -signal.SIGKILL
                replacement = await peers.start("replacement", module=MODULE)

                recovered = await submit()
                assert recovered.receipt == task.receipt and recovered.ref == task.ref
                assert await engine.approve(*args, command_id="approved") == approval
                unknown = await _eventually(
                    lambda: engine.diagnostics(child),
                    lambda info: info.snapshot.state == "waiting_reconciliation",
                )
                (original_action,) = unknown.snapshot.actions
                (original_execution,) = unknown.workflow["tool_executions"]
                assert original_action["id"] == action_id
                assert original_action["status"] == "outcome_unknown"
                assert unknown.budget["unknown"] == 2
                assert original_execution["execution_stopped"] is reply_lost
                if deployment:
                    closure = await engine._view(child, "deployment_closure")
                    (tool_call,) = (
                        call
                        for call in closure["calls"].values()
                        if call["identity"]["activity_name"] == TOOL_ACTIVITY
                    )
                    assert tool_call["allowed"] and tool_call["stopped"] is outer_ended
                    assert tool_call["end_proof"] == (
                        tool_call["identity"] if outer_ended else None
                    )
                    await root_capacity(engine, 1)
                parent = await engine._view(root, "diagnostics")
                stage = parent["parent_completion_stages"]["r0"]
                assert stage["status"] == "child_pending" and stage["adopted_verdict"] is None
                assert not parent["workflow"]["quiescent"]

                query = (child, action_id)
                command = {"command_id": "recover-observation", "query": True}
                receipt = await engine.reconcile(*query, **command)
                assert await engine.reconcile(*query, **command) == receipt
                expected_calls = [(original.pid, action_id, 0)]
                if replanning:
                    (revised,) = await _eventually(
                        recovered.pending,
                        lambda items: any(
                            item["kind"] == "approval" and item["action_id"] != action_id
                            for item in items
                        ),
                        seconds=35,
                    )
                    revised_run = r.RunRef.from_dict(revised["ref"]).run_id
                    revised_id = revised["action_id"]
                    assert revised_run != child and revised_id != action_id
                    owned.add(revised_run)
                    await engine.approve(
                        revised_run, revised_id, revised["digest"], command_id="approved-revision"
                    )
                    expected_calls.append((replacement.pid, revised_id, 1))
                if reply_lost:
                    final = (await recovered.wait(wait_timeout=45, terminal_only=True)).snapshot
                    assert final.state == "succeeded" and final.result == {"total": 6}, final
                    stages = (await engine._view(root, "diagnostics"))["parent_completion_stages"]
                    assert {
                        key: stage["adopted_verdict"]["status"] for key, stage in stages.items()
                    } == ({"r0": "replan", "r1": "accept"} if replanning else {"r0": "accept"})
                    inspection = await recovered.parent_completion()
                    assert [
                        (item.revision, item.decision, list(item.evidence_ids))
                        for item in inspection.revisions
                    ] == [
                        (
                            int(key[1:]),
                            stage["adopted_verdict"]["status"],
                            stage["adopted_verdict"]["evidence_ids"],
                        )
                        for key, stage in sorted(stages.items())
                    ]
                    if replanning:
                        evidence = [stage["source"]["receipts"] for stage in stages.values()]
                        assert [len(items) for items in evidence] == [1, 1]
                        assert evidence[0][0]["id"] != evidence[1][0]["id"]
                        plans = [row for row in calls(tmp_path) if row["kind"] == "plan"]
                        assert [row["revision"] for row in plans] == [0, 1]
                        assert plans[0]["feedback"] is None
                        assert plans[1]["feedback"]["feedback"] == REPAIR
                else:
                    observed = await _eventually(
                        lambda: engine.diagnostics(child),
                        lambda info: not info.workflow["reconciliation_pending"],
                    )
                    assert observed.snapshot.state == "waiting_reconciliation"
                    assert not observed.workflow["remote_stop_confirmed"]
                    cancellation = await recovered.cancel(command_id="cancel")
                    assert await recovered.cancel(command_id="cancel") == cancellation
                    final = (await recovered.wait(wait_timeout=45, terminal_only=True)).snapshot
                    assert final.state == "cancelled" and final.result is None, final
                    parent = await engine._view(root, "diagnostics")
                    assert not parent["workflow"]["quiescent"]
                    assert parent["parent_completion_stages"]["r0"]["adopted_verdict"] is None

                restored = await engine.diagnostics(child)
                (action,) = restored.snapshot.actions
                assert action["id"] == original_action["id"]
                assert action["effect_key"] == original_action["effect_key"]
                assert [x["id"] for x in action["attempts"]] == [
                    x["id"] for x in original_action["attempts"]
                ]
                assert [
                    (row["pid"], row["action_id"], row["revision"])
                    for row in calls(tmp_path)
                    if row["kind"] == "execute"
                ] == expected_calls
                with closing(sqlite3.connect(tmp_path / "effects.sqlite")) as db:
                    state, source = db.execute(
                        "SELECT state,source FROM effects WHERE effect_key=?",
                        (action["effect_key"],),
                    ).fetchone()
                assert (state, source) == (
                    ("adopted", "node-executor") if reply_lost else ("dispatched", None)
                )
                if deployment and outer_ended:
                    await root_capacity(engine, 0)
                    closure = await engine._view(root, "deployment_closure")
                    assert closure["seal"]["terminal_state"] == "succeeded"
                    assert (await submit()).receipt == task.receipt
                    next_task = await runtime.submit(
                        decode_spec(definition.members["calculation"]),
                        {"task": {"quantity": 3}},
                        budget=20,
                        command_id="next-after-retirement",
                    )
                    assert next_task.ref.run_id != root
                    owned.add(next_task.ref.run_id)
                    next_result = (
                        await next_task.wait(wait_timeout=45, terminal_only=True)
                    ).snapshot
                    assert next_result.state == "succeeded" and next_result.result == {"total": 6}
                    await root_capacity(engine, 0)
                elif deployment:
                    await root_capacity(engine, 1)
                    root_closure = await engine._view(root, "deployment_closure")
                    leaf_closure = await engine._view(child, "deployment_closure")
                    assert root_closure["seal"] is None and leaf_closure["seal"] is None
                    assert "actual_call_not_stopped" in leaf_closure["reasons"]
                    if reply_lost:
                        assert "tool_not_stopped" not in leaf_closure["reasons"]
                    else:
                        assert "tool_not_stopped" in leaf_closure["reasons"]
                    with pytest.raises(CapacityExceeded):
                        await runtime.submit(
                            definition, {"quantity": 3}, budget=20, command_id="capacity-held"
                        )
                await replay_all(engine, owned, tmp_path)
        finally:
            await peers.close()
            await execution.close_deployment_execution(wait_timeout=10)
            await close_runtime(execution)
            await discover_owned_descendants(client, owned)
            for run_id in sorted(owned):
                handle = client.get_workflow_handle(run_id)
                try:
                    if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:
                        await handle.terminate(reason="owned verifier Worker-loss test cleanup")
                except RPCError as exc:
                    if exc.status != RPCStatusCode.NOT_FOUND:
                        raise
            await engine.aclose()

    asyncio.run(asyncio.wait_for(exercise(), 150))
