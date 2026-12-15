"""Verify the page barrier at actual PostgreSQL and Temporal Worker cuts."""

import asyncio
import json
import os
import uuid
from dataclasses import asdict

import pytest

import relf_agent as r

from . import test_redis_memory_adapter as redis_helpers
from .temporal_record_operator_worker import make_runtime
from .test_temporal_scoped_capacity_service import discover_owned_descendants
from .test_temporal_workflow_nodes_service import Workers, calls, replay_all, until

MODULE = "tests.temporal_record_operator_worker"
redis_service = redis_helpers.redis_service


async def business_rows(sink, scope):
    result = await sink.connection.execute(
        "SELECT record_id,value_json FROM ralf_stream_records "
        "WHERE workspace=%s AND principal=%s AND projection=%s ORDER BY record_id",
        (scope.workspace, scope.principal, scope.principal),
    )
    return [(record_id, json.loads(value)) for record_id, value in await result.fetchall()]


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_POSTGRES_DSN") or not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"),
    reason="requires real PostgreSQL and Temporal",
)
@pytest.mark.parametrize("mode", ["commit-crash", "receipt-crash"])
def test_write_recovery_preserves_original_page_and_actual_handler_end(
    tmp_path, redis_service, mode
):
    from redis.asyncio import Redis
    from temporalio.client import Client, WorkflowExecutionStatus
    from temporalio.service import RPCError, RPCStatusCode

    async def exercise():
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        queue = "record-operator-" + uuid.uuid4().hex
        scope = r.Scope("record-operator", queue)
        (tmp_path / "connect.json").write_text(
            json.dumps({"redis": redis_service, "scope": asdict(scope)})
        )
        async with Redis.from_url(redis_service) as redis:
            await redis.xadd("orders", {"value": "2"}, id="1-0")
            await redis.xadd("orders", {"value": "6"}, id="2-0")
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        async with make_runtime(tmp_path, mode, "controller", dsn) as (execution, definition, sink):
            engine = r.TemporalEngine(
                client,
                task_queue=queue,
                release=execution.orchestration_release,
                scope=scope,
                activity_timeout=15,
            )
            workers = Workers(client, queue, tmp_path, mode, execution.orchestration_release, dsn)
            owned = {engine.command_registry_id}
            try:
                initial = await workers.start("initial", module=MODULE)
                async with r.Runtime.from_temporal(engine) as host:
                    task = await host.submit(definition, {}, command_id="stream", budget=12)
                    owned.add(task.ref.run_id)
                    (pending,) = await until(task.pending, lambda items: len(items) == 1)
                    assert pending["kind"] == "approval"
                    child = pending["ref"]["run_id"]
                    action_id = pending["action_id"]
                    owned.add(child)
                    approval = await engine.approve(
                        child, action_id, pending["digest"], command_id="first"
                    )
                    assert await asyncio.wait_for(initial.wait(), 20) == 77
                    assert await business_rows(sink, scope) == [
                        ("1-0", {"record": "1-0", "amount": 24})
                    ]
                    assert [
                        row["cursor"] for row in calls(tmp_path) if row["kind"] == "source"
                    ] == [None]
                    await workers.start("replacement", module=MODULE)
                    same = await host.submit(definition, {}, command_id="stream", budget=12)
                    assert (same.ref, same.receipt) == (task.ref, task.receipt)
                    assert (
                        await engine.approve(
                            child, action_id, pending["digest"], command_id="first"
                        )
                        == approval
                    )
                    waiting = await until(
                        lambda: engine.diagnostics(child),
                        lambda info: info.snapshot.state == "waiting_reconciliation",
                    )
                    (action,) = waiting.snapshot.actions
                    key = action["effect_key"]
                    assert action["id"] == action_id and len(action["attempts"]) == 1
                    receipt = await engine.reconcile(
                        child, action_id, command_id="query", query=True
                    )
                    assert (
                        await engine.reconcile(child, action_id, command_id="query", query=True)
                        == receipt
                    )
                    if mode == "receipt-crash":
                        (second,) = await until(
                            same.pending,
                            lambda items: len(items) == 1 and items[0]["kind"] == "approval",
                        )
                        await engine.approve(
                            second["ref"]["run_id"],
                            second["action_id"],
                            second["digest"],
                            command_id="second",
                        )
                        result = (await same.wait(wait_timeout=35, terminal_only=True)).snapshot
                        assert result.state == "succeeded", result
                        assert result.result == dict(
                            windows=2, pages=2, records=2, closed=True, next_cursor=None
                        )
                    else:
                        observed = await until(
                            lambda: engine.diagnostics(child),
                            lambda info: (
                                info.snapshot.actions[0]["status"] == "completed"
                                and not info.workflow["reconciliation_pending"]
                            ),
                        )
                        assert (
                            observed.snapshot.actions[0]["receipt"]["source"]
                            == "postgres-record-sink"
                        )
                        assert observed.snapshot.state not in {"succeeded", "failed", "cancelled"}
                        assert not observed.workflow["remote_stop_confirmed"]
                        cancel = await same.cancel(command_id="cancel")
                        assert await same.cancel(command_id="cancel") == cancel
                        final = (await same.wait(wait_timeout=35, terminal_only=True)).snapshot
                        assert final.state == "cancelled" and final.result is None, final
                        parent = await same.diagnostics()
                        assert not parent.workflow["quiescent"]
                        assert parent.budget["reserved"] + parent.budget["unknown"] > 0
                    restored = (await engine.status(child)).actions[0]
                    assert restored["id"] == action_id and restored["effect_key"] == key
                    assert [a["id"] for a in restored["attempts"]] == [
                        a["id"] for a in action["attempts"]
                    ]
                    complete = mode == "receipt-crash"
                    assert await business_rows(sink, scope) == [
                        ("1-0", {"record": "1-0", "amount": 24}),
                        *([("2-0", {"record": "2-0", "amount": 32})] if complete else []),
                    ]
                    evidence = calls(tmp_path)
                    checkpoint = next(
                        row["cursor"] for row in evidence if row["kind"] == "source-receipt"
                    )
                    assert checkpoint.endswith(":1-0")
                    assert [row["cursor"] for row in evidence if row["kind"] == "source"] == (
                        [None, checkpoint] if complete else [None]
                    )
                    assert [row["record_id"] for row in evidence if row["kind"] == "insert"] == (
                        ["1-0", "2-0"] if complete else ["1-0"]
                    )
                    assert [
                        (row["record_id"], row["stage"])
                        for row in evidence
                        if row["kind"] == "stage"
                    ] == [
                        (record, stage)
                        for record in (["1-0", "2-0"] if complete else ["1-0"])
                        for stage in ("normalize", "format")
                    ]
                    assert [row["effect_key"] for row in evidence if row["kind"] == "query"] == (
                        [] if complete else [key]
                    )
                    await replay_all(engine, owned, tmp_path)
            finally:
                await workers.close()
                await engine.aclose()
                await discover_owned_descendants(client, owned)
                for run_id in owned:
                    handle = client.get_workflow_handle(run_id)
                    try:
                        if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:
                            await handle.terminate("owned record operator test cleanup")
                    except RPCError as exc:
                        if exc.status != RPCStatusCode.NOT_FOUND:
                            raise

    asyncio.run(asyncio.wait_for(exercise(), 145))
