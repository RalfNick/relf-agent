"""The same ordinary Tool registration runs as a model-free graph node."""

import asyncio
import json
import os
import uuid
from dataclasses import replace

import pytest

import relf_agent as r

PUBLIC = {"count": 2}
RAW = {"count": 2, "internal": "synthetic-direct-tool-receipt"}


class Limit:
    identity = {"kind": "direct-graph-node-limit", "version": "1"}

    def validate_input(self, spec, arguments):
        if arguments["count"] > 3:
            raise r.GuardrailRejected("Synthetic batch is too large")


def case(effects, *, write=False, lose_reply=False):
    tools = r.ToolRegistry()

    @tools.tool(effect="unqueryable_write" if write else "read_only", requires_approval=True)
    async def inspect_stock(count: int = 2):
        effects.append(count)
        if lose_reply:
            raise OSError("synthetic lost tool reply")
        return {"count": count, "internal": RAW["internal"]}

    tools.guard("inspect_stock", Limit())
    tools.project_output(
        "inspect_stock",
        r.ToolOutputPolicy(projection=r.InputMap({"count": r.ValueRef(path=("count",))})),
    )
    spec = r.GraphWorkflowSpec(
        "stock-check",
        [
            r.GraphNode(
                "inspect",
                tool="inspect_stock",
                output_schema={
                    "type": "object",
                    "required": ["count"],
                    "properties": {"count": {"type": "integer"}},
                    "additionalProperties": False,
                },
            )
        ],
        output=r.ValueRef("inspect"),
    )
    return spec, tools


def test_temporal_registers_model_free_ordinary_graph_tools():
    from relf_agent.temporal_state import validate_request
    from relf_agent.types import submission_request

    spec, tools = case([])
    runtime = r.TemporalRuntime(providers={}, tools=tools, enable_workflow_tools=True)
    assert runtime.manifest["providers"] == {}
    validate_request(submission_request(spec, {}, budget=8), runtime.orchestration_release)


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("mode", ["approve", "deny", "invalid", "cancel"])
def test_temporal_direct_tool_preserves_original_guard_approval_and_output(tmp_path, mode):
    allowed = mode in {"approve", "cancel"}
    payload = {"count": 4} if mode == "deny" else {"count": "invalid"} if mode == "invalid" else {}
    from temporalio.client import Client

    from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history

    async def run():
        effects = []
        spec, tools = case(effects)
        runtime = r.TemporalRuntime(providers={}, tools=tools, enable_workflow_tools=True)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "direct-graph-tools-" + uuid.uuid4().hex
        scope = r.Scope("direct-graph-tools", queue)

        def engine():
            return TemporalEngine(
                client,
                task_queue=queue,
                scope=scope,
                release=runtime.orchestration_release,
                activity_timeout=4,
            )

        async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
            async with r.Runtime.from_temporal(engine()) as host:
                parent = await host.submit(spec, payload, command_id="submit", budget=8)
                result = await parent.wait_for_control(wait_timeout=10)
                ref = parent.ref
                if allowed:
                    (pending,) = result.controls
                    assert pending["arguments"] == {"count": 2} and not effects
                else:
                    assert not result.controls and result.snapshot.state == "failed" and not effects
        async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
            async with r.Runtime.from_temporal(engine()) as host:
                parent = await host.aattach(ref)
                if mode == "cancel":
                    await parent.cancel(command_id="cancel")
                    cancelled = (await parent.wait(wait_timeout=12, terminal_only=True)).snapshot
                    assert cancelled.state == "cancelled" and not effects
                elif allowed:
                    child = await host.aattach(r.RunRef.from_dict(pending["ref"]))
                    args = pending["action_id"], pending["digest"]
                    receipt = await child.approve(*args, command_id="approve")
                    assert await child.approve(*args, command_id="approve") == receipt
                    completed = (await parent.wait(wait_timeout=12, terminal_only=True)).snapshot
                    assert completed.state == "succeeded" and completed.result == PUBLIC
                    assert effects == [2]
                    (action,) = (await child.status()).actions
                    assert action["kind"] == "tool" and action["arguments"] == {"count": 2}
                    assert action["result"] == RAW and action["published_result"] == PUBLIC
                history = await client.get_workflow_handle(ref.run_id).fetch_history()
                (tmp_path / "direct-tool-parent.json").write_text(history.to_json())
                await replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 55))


def test_same_ordinary_tool_graph_runs_on_local_without_a_model(tmp_path):
    async def run():
        effects = []
        spec, tools = case(effects)
        with r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"), providers={}, tools=tools
        ) as engine:
            child = engine.submit(spec, {}, budget=8, command_id="submit")
            pending = (await engine.drive(child.run_id)).pending[0]
            assert pending["arguments"] == PUBLIC and not effects
            engine.approve(
                child.run_id, pending["action_id"], pending["digest"], command_id="approve"
            )
            result = await engine.drive(child.run_id)
            assert result.result == PUBLIC and result.actions[0]["result"] == RAW
            assert result.state == "succeeded" and effects == [2]

    asyncio.run(run())


def test_direct_tool_profile_preserves_model_free_support(tmp_path):
    components = r.ComponentRegistry()
    components.register("tools", "stock", lambda config, context: case([])[1])
    profile = r.TemporalProfile(
        "stock",
        "1",
        {},
        {"tools": {"adapter": "stock"}},
        execution={"enable_workflow_tools": True},
    )

    async def run():
        assembly = await r.TemporalRuntimeBuilder(components, base_dir=tmp_path).abuild(profile)
        try:
            assert assembly.release["providers"] == {}
            assert assembly.capabilities["workflow_direct_tools"] is True
            assert assembly.release["runtime_profile"] == profile.identity
            assert set(assembly.release["tools"]) == {"inspect_stock"}
        finally:
            await assembly.aclose()

    asyncio.run(run())


def test_explicit_temporal_policy_refuses_direct_tool_before_admission():
    from relf_agent.errors import ValidationError
    from relf_agent.temporal_state import validate_request
    from relf_agent.types import submission_request

    spec, tools = case([])
    runtime = r.TemporalRuntime(
        providers={},
        tools=tools,
        enable_workflow_tools=True,
        execution_policy=r.TemporalExecutionPolicy(allowed_tools=()),
    )
    with pytest.raises(ValidationError, match="Tool forbidden"):
        validate_request(submission_request(spec, {}, budget=8), runtime.orchestration_release)


class Gate:
    identity = {"kind": "direct-graph-tool-gate", "version": "1"}

    def verify(self, request):
        (receipt,) = request.receipts
        assert receipt["tool"] == "inspect_stock" and receipt["arguments"] == PUBLIC
        assert receipt["result"] == PUBLIC and receipt["consumed_by"] == []
        return r.ParentCompletionVerdict("accept", evidence_ids=[receipt["id"]])


@pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)
@pytest.mark.parametrize("lose_reply", [False, True])
def test_temporal_direct_graph_writes_through_original_postgres_receipt(tmp_path, lose_reply):
    import psycopg
    from temporalio.client import Client

    from relf_agent.temporal import TemporalEngine, build_temporal_worker

    async def run():
        effects = []
        graph, tools = case(effects, write=True, lose_reply=lose_reply)
        graph = r.GraphWorkflowSpec(
            graph.name,
            [replace(graph.nodes[0], input=r.ValueRef(path=("task",)))],
            output=r.ValueRef("inspect"),
        )
        team = r.TeamSpec(
            "inventory", {"stock": graph}, completion_policy="inspect", child_budget=4
        )
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        journal = await r.PostgresEffectJournal.connect(dsn, backend_id="direct-workflow-tools")
        try:
            await journal.initialize()
            runtime = r.TemporalRuntime(
                providers={},
                tools=tools,
                journal=journal,
                enable_workflow_tools=True,
                parent_completion_policies={"inspect": r.ParentCompletionPolicy(Gate())},
            )
            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "direct-graph-write-" + uuid.uuid4().hex
            scope = r.Scope("direct-graph-write", queue)
            engine = TemporalEngine(
                client,
                task_queue=queue,
                scope=scope,
                release=runtime.orchestration_release,
                activity_timeout=4,
            )
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    initial = await host.submit(team, {}, command_id="submit", budget=12)
                    ref = initial.ref
                    waiting = await initial.wait_for_control(wait_timeout=12)
                    (pending,) = waiting.controls
                    assert pending["arguments"] == PUBLIC and not effects
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    parent = await host.aattach(ref)
                    child = await host.aattach(r.RunRef.from_dict(pending["ref"]))
                    key = pending["action_id"]
                    approval = await child.approve(key, pending["digest"], command_id="approve")
                    assert (
                        await child.approve(key, pending["digest"], command_id="approve")
                        == approval
                    )
                    if lose_reply:
                        unknown = await child.wait(wait_timeout=12)
                        assert unknown.snapshot.state == "waiting_reconciliation"
                        confirmed = await child.reconcile(key, RAW, command_id="confirm")
                        assert await child.reconcile(key, RAW, command_id="confirm") == confirmed
                    final = (await parent.wait(wait_timeout=15, terminal_only=True)).snapshot
                    assert final.state == "succeeded" and final.result == PUBLIC, final.error
                    assert effects == [2]
                    (action,) = (await child.status()).actions
                    assert action["result"] == RAW and action["published_result"] == PUBLIC
                    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
                        cursor = await conn.execute(
                            "SELECT state,result FROM ralf_temporal_effects WHERE workspace=%s AND principal=%s",
                            (scope.workspace, scope.principal),
                        )
                        (record,) = await cursor.fetchall()
                        assert record[0] == "adopted" and json.loads(record[1]) == RAW
                    for kind, history_ref in (("team", ref), ("tool", child.ref)):
                        history = await client.get_workflow_handle(
                            history_ref.run_id
                        ).fetch_history()
                        (tmp_path / f"direct-tool-{kind}.json").write_text(history.to_json())
        finally:
            await journal.aclose()

    asyncio.run(asyncio.wait_for(run(), 65))
