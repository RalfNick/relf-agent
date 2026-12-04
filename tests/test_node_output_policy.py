"""Managed graph nodes publish a different value from their effect receipt."""

import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r

RAW = {"id": "A25", "internal": "synthetic-node-evidence"}
PUBLIC = {"id": "A25"}
REPLACEMENT = {"error": {"code": "guardrail_rejected"}}
RAW_SCHEMA = {
    "type": "object",
    "properties": {"id": {"type": "string"}, "internal": {"type": "string"}},
    "required": ["id", "internal"],
}
PUBLIC_SCHEMA = {
    "type": "object",
    "properties": {"id": {"type": "string"}},
    "required": ["id"],
    "additionalProperties": False,
}


class Report:
    identity = {"kind": "node-output-policy-report", "version": "1"}

    def __init__(self, effects, value):
        self.effects, self.value = effects, value

    async def execute(self, input, config, context):
        self.effects.append(context.effect_key)
        return self.value


class PublicationGate:
    identity = {"kind": "node-output-policy-gate", "version": "1"}

    def verify(self, request):
        (receipt,) = request.receipts
        assert receipt["result"] == PUBLIC and receipt["consumed_by"] == []
        assert receipt["receipt"] and receipt["effect_key"]
        return r.ParentCompletionVerdict("accept", evidence_ids=[receipt["id"]])


def case(effects, mode, *, concurrency=1, write=False):
    registry = r.NodeExecutorRegistry()
    registry.register(
        r.NodeExecutorSpec(
            "report",
            "Read the complete report",
            "unqueryable_write" if write else "read_only",
            output_schema=RAW_SCHEMA,
            requires_approval=True,
        ),
        Report(effects, PUBLIC if mode == "invalid" else RAW),
        output_policy=r.ToolOutputPolicy(
            schema=False if mode in {"fail", "replace"} else None,
            projection=r.InputMap({"id": r.ValueRef(path=("id",))}),
            on_reject="replace" if mode == "replace" else "fail",
        ),
    )
    schema = {"const": REPLACEMENT} if mode == "replace" else PUBLIC_SCHEMA
    graph = r.GraphWorkflowSpec(
        "report-graph",
        [r.GraphNode("report", executor="report", output_schema=schema)],
        output=r.ValueRef("report"),
        max_concurrency=concurrency,
    )
    return graph, {"providers": {}, "tools": r.ToolRegistry(), "workflow_executors": registry}


async def open_case(host, graph):
    run = await host.submit(graph, {}, command_id="submit", budget=8)
    waiting = await run.wait_for_control(wait_timeout=10)
    (approval,) = waiting.controls
    return run.ref, approval


async def check_case(host, ref, approval, effects, mode):
    run = await host.aattach(ref)
    owner = await host.aattach(r.RunRef.from_dict(approval["ref"]))
    args = approval["action_id"], approval["digest"]
    accepted = await owner.approve(*args, command_id="approve")
    assert accepted == await owner.approve(*args, command_id="approve")
    result = (await run.wait(wait_timeout=12, terminal_only=True)).snapshot
    child = await owner.status()
    (action,) = [a for a in child.actions if a["kind"] == "tool"]
    assert action["result"] == (PUBLIC if mode == "invalid" else RAW)
    assert action["receipt"] and effects == [action["effect_key"]]
    if mode in {"publish", "replace"}:
        expected = PUBLIC if mode == "publish" else REPLACEMENT
        assert action["published_result"] == expected
        assert result.state == "succeeded" and result.result == expected, result.error
    else:
        assert result.state == child.state == "failed", (result.error, child.error)
        assert child.error["code"] == (
            "validation_error" if mode == "invalid" else "guardrail_rejected"
        )
    return owner.ref


@pytest.mark.parametrize("mode", ["publish", "replace", "fail", "invalid"])
@pytest.mark.parametrize("concurrency", [1, 2])
def test_local_managed_node_separates_raw_and_published_output(tmp_path, mode, concurrency):
    async def run():
        effects = []
        for first in (True, False):
            graph, options = case(effects, mode, concurrency=concurrency)
            engine = r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **options)
            async with r.Runtime(engine, owned=True) as host:
                if first:
                    ref, approval = await open_case(host, graph)
                else:
                    await check_case(host, ref, approval, effects, mode)

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("mode", ["publish", "replace", "fail", "invalid"])
def test_temporal_managed_node_separates_raw_and_published_output(tmp_path, mode):
    from temporalio.client import Client

    from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history

    async def run():
        effects = []
        graph, options = case(effects, mode, concurrency=2)
        runtime = r.TemporalRuntime(**options)
        queue = "node-output-policy-" + uuid.uuid4().hex
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        for first in (True, False):
            engine = TemporalEngine(
                client,
                task_queue=queue,
                release=runtime.orchestration_release,
                scope=r.Scope("node-output-policy", queue),
            )
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    if first:
                        ref, approval = await open_case(host, graph)
                    else:
                        owner = await check_case(host, ref, approval, effects, mode)
                        for kind, run_ref in (("graph", ref), ("node", owner)):
                            history = await client.get_workflow_handle(
                                run_ref.run_id
                            ).fetch_history()
                            (tmp_path / f"{kind}-tool-output.json").write_text(history.to_json())
                            await replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 55))


@pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)
@pytest.mark.parametrize("mode", ["publish", "fail"])
def test_temporal_managed_write_adopts_original_postgres_receipt(tmp_path, mode):
    import psycopg
    from temporalio.client import Client

    from relf_agent.temporal import TemporalEngine, build_temporal_worker

    async def run():
        effects = []
        graph, options = case(effects, mode, write=True)
        team = r.TeamSpec(
            "reports", {"worker": graph}, completion_policy="published", child_budget=4
        )
        options["parent_completion_policies"] = {
            "published": r.ParentCompletionPolicy(PublicationGate())
        }
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        journal = await r.PostgresEffectJournal.connect(dsn, backend_id="projected-node-receipt")
        try:
            await journal.initialize()
            runtime = r.TemporalRuntime(**options, journal=journal)
            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "projected-node-write-" + uuid.uuid4().hex
            scope = r.Scope("projected-node-write", queue)
            engine = TemporalEngine(
                client, task_queue=queue, release=runtime.orchestration_release, scope=scope
            )
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    ref, approval = await open_case(host, team)
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    owner = await check_case(host, ref, approval, effects, mode)
                    async with await psycopg.AsyncConnection.connect(
                        dsn, autocommit=True
                    ) as connection:
                        async with asyncio.timeout(10):
                            while True:
                                cursor = await connection.execute(
                                    "SELECT state,result FROM ralf_temporal_effects WHERE workspace=%s AND principal=%s",
                                    (scope.workspace, scope.principal),
                                )
                                records = await cursor.fetchall()
                                if records and records[0][0] == "adopted":
                                    break
                                await asyncio.sleep(0.05)
                    assert len(records) == 1 and json.loads(records[0][1]) == RAW
                    for kind, run_ref in (("graph", ref), ("node", owner)):
                        history = await client.get_workflow_handle(run_ref.run_id).fetch_history()
                        (tmp_path / f"{kind}-tool-output.json").write_text(history.to_json())
        finally:
            await journal.aclose()

    asyncio.run(asyncio.wait_for(run(), 55))
