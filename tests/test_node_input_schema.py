"""Node schemas constrain bound input before the original execution authority dispatches."""

import asyncio
import os
from contextlib import asynccontextmanager

import pytest
from jsonschema import Draft202012Validator

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.workflow import validate_selection
from relf_agent.workflow_scheduler import WorkflowBatch, validate_batch

from .test_workflow_input_schema import SCHEMA, Provider


@pytest.mark.parametrize(
    "target",
    [
        {"agent": r.AgentSpec("worker", "Process")},
        {"transform": "identity"},
        {"tool": "write"},
        {"executor": "apply"},
    ],
)
def test_node_schema_applies_after_binding_and_survives_plan_codec(target):
    schema = {"$defs": {"amount": {"type": "integer"}}, "$ref": "#/$defs/amount"}
    node = r.GraphNode("worker", input=r.ValueRef(path=("amount",)), input_schema=schema, **target)
    plan = r.StaticWorkflowCompiler().compile(r.GraphWorkflowSpec("typed", [node]))
    assert plan.to_dict()["nodes"][0]["input_schema"] == schema
    spec = r.GraphWorkflowSpec.from_plan(plan)
    assert r.StaticWorkflowCompiler().compile(spec).identity == plan.identity
    schema["$defs"]["amount"]["type"] = "string"
    states = {"worker": {"state": "pending"}}
    selected = r.StaticWorkflowInterpreter().select(plan, {"amount": 4}, states)
    assert selected.input == ({"input": 4, "config": {}} if "executor" in target else 4)
    with pytest.raises(ValidationError, match="node 'worker' input"):
        r.StaticWorkflowInterpreter().select(plan, {"amount": True}, states)


def test_custom_selectors_must_use_valid_bound_input():
    node = r.GraphNode("worker", transform="identity", input_schema=False)
    spec = r.GraphWorkflowSpec("typed", [node], max_concurrency=2)
    plan = r.StaticWorkflowCompiler().compile(spec)
    states = {"worker": {"state": "pending"}}
    forced = r.WorkflowSelection("worker", None)
    with pytest.raises(ValidationError, match="node 'worker' input"):
        validate_selection(plan, None, states, forced)
    with pytest.raises(ValidationError, match="node 'worker' input"):
        validate_batch(plan, None, states, 1, WorkflowBatch([forced]))


def test_local_compiler_cannot_drop_a_declared_input_schema(tmp_path):
    class Compiler:
        identity = {"kind": "drops-schema", "version": "1"}

        def compile(self, spec):
            plan = r.StaticWorkflowCompiler().compile(spec).to_dict()
            plan["nodes"][0].pop("input_schema")
            return r.ExecutionPlan(plan)

    node = r.GraphNode("worker", transform="identity", input_schema=False)
    spec = r.GraphWorkflowSpec("typed", [node])
    with (
        r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            providers={},
            tools=r.ToolRegistry(),
            workflow_compiler=Compiler(),
        ) as engine,
        pytest.raises(ValidationError, match="node.*input Schema"),
    ):
        engine.submit(spec, None, command_id="bad")


def test_skipped_node_does_not_validate_a_missing_or_invalid_input():
    guarded = r.GraphNode(
        "worker",
        transform="identity",
        when=r.BranchCondition(r.ValueRef(), "enter"),
        input=r.ValueRef(path=("missing",)),
        input_schema=False,
    )
    plan = r.StaticWorkflowCompiler().compile(r.GraphWorkflowSpec("typed", [guarded]))
    selected = r.StaticWorkflowInterpreter().select(plan, "skip", {"worker": {"state": "pending"}})
    assert selected.done and selected.skipped == ("worker",)


def proposal(schema=SCHEMA):
    return r.DAGProposal(
        [r.DAGNode("work", "worker", input=r.ValueRef(path=("payload",)), input_schema=schema)],
        output=r.ValueRef("work"),
    )


def test_model_dag_input_schemas_are_explicitly_enabled_via_sdk_and_profile():
    off = r.ModelDAGPlanner()
    assert off.identity == r.ModelDAGPlanner(node_input_schemas=False).identity
    on = r.ModelDAGPlanner(node_input_schemas=True)
    value = proposal().to_dict()
    assert r.DAGProposal.from_dict(value).to_dict() == value
    assert not Draft202012Validator(off.agent.output_schema).is_valid(value)
    assert Draft202012Validator(on.agent.output_schema).is_valid(value)
    assert "input_schema" in on.agent.instructions
    factory, config = r.ComponentRegistry().prepare(
        "planners", {"adapter": "dag-model", "config": {"node_input_schemas": True}}
    )
    assert factory(config, None)["dag-model"].identity == on.identity
    with pytest.raises(ValidationError, match="boolean"):
        r.ModelDAGPlanner(node_input_schemas=1)


class Planner:
    identity = {"kind": "typed-node-fixture", "version": "1"}

    async def plan(self, request, caller):
        return proposal()


def dynamic_definition():
    return r.DynamicWorkflowSpec(
        "typed-dag",
        {"worker": r.AgentSpec("worker", "Complete the task")},
        planner="typed",
        plan_mode="dag",
    )


def test_local_dynamic_rejects_invalid_bound_input_before_member_dispatch(tmp_path):
    provider = Provider()
    with r.LocalEngine(
        r.SQLiteStore(tmp_path / "runs.sqlite"),
        providers={"default": provider},
        tools=r.ToolRegistry(),
        planners={"typed": Planner()},
    ) as engine:
        spec = dynamic_definition()
        bad = engine.submit(spec, {"payload": {"amount": True}}, command_id="bad")
        done = asyncio.run(engine.drive(bad.run_id))
        assert done.state == "failed" and done.error["code"] == "validation_error"
        assert provider.calls == 0
        good = engine.submit(spec, {"payload": {"amount": 1}}, command_id="good")
        result = asyncio.run(engine.drive(good.run_id))
        assert result.state == "succeeded" and result.result == "done"
        assert provider.calls == 1


def test_temporal_dag_does_not_reserve_child_for_invalid_input():
    from .test_temporal_composites import state

    parent = state(dynamic_definition())
    invalid = r.DAGNode("work", "worker", input=r.Literal({"amount": True}), input_schema=SCHEMA)
    parent.accept_selection(r.DAGProposal([invalid]).to_dict())
    with pytest.raises(ValidationError, match="node 'work' input"):
        parent.next_calls()
    assert not parent.children and parent.budget["reserved"] == 0


def test_temporal_dag_keeps_dispatched_node_schema_fixed():
    from .test_temporal_composites import state

    parent = state(dynamic_definition())
    node = r.DAGNode("work", "worker", input=r.Literal({"amount": 1}), input_schema=SCHEMA)
    parent.accept_selection(r.DAGProposal([node]).to_dict())
    (call,) = parent.next_calls()
    updated = {**node.to_dict(), "input_schema": True}
    with pytest.raises(ValidationError, match="dispatched"):
        parent.patch(r.DAGProposal([r.DAGNode.from_dict(updated)]).to_dict(), 0)
    assert parent.next_calls() == [call]
    assert parent.plan_revision == 0


def managed_graph(max_concurrency):
    from relf_agent.workflow_executors import IdentityNodeExecutor

    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec(
            "echo", "Return business input", effect="read_only", requires_approval=True
        ),
        IdentityNodeExecutor(),
    )
    checked = r.GraphNode(
        "checked", executor="echo", input=r.ValueRef(path=("payload",)), input_schema=SCHEMA
    )
    return (
        r.GraphWorkflowSpec(
            "typed-nodes", [checked], output=r.ValueRef("checked"), max_concurrency=max_concurrency
        ),
        nodes,
    )


@pytest.mark.parametrize("concurrency", [1, 2])
def test_local_node_schema_retains_original_approval_and_receipt_after_reopen(
    tmp_path, concurrency
):
    spec, nodes = managed_graph(concurrency)
    path = tmp_path / "runs.sqlite"

    def engine():
        return r.LocalEngine(
            r.SQLiteStore(path), providers={}, tools=r.ToolRegistry(), workflow_executors=nodes
        )

    with engine() as host:
        bad = host.submit(spec, {"payload": {"amount": True}}, command_id="bad")
        rejected = asyncio.run(host.drive(bad.run_id))
        assert rejected.state == "failed" and not rejected.pending and not rejected.actions
        start = host.submit(spec, {"payload": {"amount": 1}}, command_id="good")
        first = asyncio.run(host.drive(start.run_id))
        (pending,) = first.pending
    with engine() as host:
        assert host.submit(spec, {"payload": {"amount": 1}}, command_id="good") == start
        args = start.run_id, pending["action_id"], pending["digest"]
        assert host.approve(*args, command_id="approve") == host.approve(
            *args, command_id="approve"
        )
        done = asyncio.run(host.drive(start.run_id))
        assert (done.state, done.result) == ("succeeded", {"amount": 1})


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize(
    ("backend", "dynamic", "stage"),
    [
        ("ordinary", False, "schema"),
        ("ordinary", False, "binding"),
        ("ordinary", True, "schema"),
        ("deployment", False, "schema"),
    ],
)
def test_temporal_node_schema_rejects_before_child_and_survives_worker_restart(
    tmp_path, backend, dynamic, stage
):
    from .test_graph_shared_state import pause
    from .test_temporal_deployment_public_service import SQLiteEffectEvidence, public_system
    from .test_temporal_workflow_node_sessions import host

    spec, nodes = managed_graph(1)
    options = {"providers": {}, "tools": r.ToolRegistry(), "workflow_executors": nodes}

    class PlanningProvider:
        identity = {"kind": "test-model-node-input-schema", "version": "1"}
        calls = 0

        async def complete(self, messages, tools):
            assert not tools and "input_schema" in messages[0]["content"]
            self.calls += 1
            return r.ModelResponse(output=proposal().to_dict())

    provider = PlanningProvider()
    if dynamic:
        member = r.GraphWorkflowSpec(
            "member",
            [r.GraphNode("checked", executor="echo", input_schema=SCHEMA)],
            output=r.ValueRef("checked"),
        )
        spec = r.DynamicWorkflowSpec(
            "typed-model",
            {"worker": member},
            planner="dag-model",
            plan_mode="dag",
            child_budget=2,
        )
        options.update(
            providers={"planner": provider},
            planners={"dag-model": r.ModelDAGPlanner(provider="planner", node_input_schemas=True)},
        )

    @asynccontextmanager
    async def running():
        if backend == "ordinary":
            async with host(tmp_path, backend, options) as (client, engine, worker, _):
                yield client, engine, worker, None
        else:
            settings = {
                **options,
                "enable_deployment_workflow_nodes": True,
                "journal": SQLiteEffectEvidence(tmp_path / "evidence.sqlite"),
            }
            async with public_system(tmp_path, options=settings) as system:
                yield system.client, system.facade(timeout=10), system.worker, system

    async def exercise():
        async with running() as (client, engine, worker, system):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                bad_value = {} if stage == "binding" else {"payload": {"amount": True}}
                bad = await runtime.submit(spec, bad_value, command_id="bad")
                if system:
                    system.targets.add(bad.ref.run_id)
                rejected = (await bad.wait(wait_timeout=35, terminal_only=True)).snapshot
                assert rejected.state == "failed" and not rejected.pending
                node_id = "work" if dynamic else "checked"
                failure = {
                    "code": "validation_error",
                    "node_input": {"node_id": node_id, "stage": stage},
                }
                assert rejected.error == failure
                assert (await bad.diagnostics()).budget["reserved"] == 0
                if system:
                    await system.count(0)
                good = await runtime.submit(spec, {"payload": {"amount": 8}}, command_id="good")
                if system:
                    system.targets.add(good.ref.run_id)
                pending = await pause(good, 35)
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                failed = await runtime.aattach(bad.ref)
                assert (await failed.diagnostics()).snapshot.error == failure
                (observed,) = await failed.failure_trace()
                assert (observed.node_id, observed.stage) == (node_id, stage)
                errors = [
                    event.data for event in await failed.events() if event.kind == "parent_failed"
                ]
                assert errors == [failure]
                assert (
                    await runtime.submit(spec, {"payload": {"amount": 8}}, command_id="good")
                ).receipt == good.receipt
                attached = await runtime.aattach(good.ref)
                owner = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
                args = pending["action_id"], pending["digest"]
                assert await owner.approve(*args, command_id="approve") == await owner.approve(
                    *args, command_id="approve"
                )
                done = (await attached.wait(wait_timeout=35, terminal_only=True)).snapshot
                assert (done.state, done.result) == ("succeeded", {"amount": 8}), done
                assert provider.calls == (2 if dynamic else 0)
                for label, run in (("denied", bad), ("typed", attached)):
                    history = await client.get_workflow_handle(run.ref.run_id).fetch_history()
                    (tmp_path / (label + "-node-input.json")).write_text(
                        history.to_json(), encoding="utf-8"
                    )
                    await r.replay_temporal_history(history, namespace=client.namespace)
                if system:
                    await system.count(0)

    asyncio.run(asyncio.wait_for(exercise(), 170))
