"""Model-backed ordered bindings use the existing proposal and recovery paths."""

import asyncio
import os

import pytest
from jsonschema import Draft202012Validator

import relf_agent as r
from relf_agent.errors import ValidationError


def proposal():
    return r.DAGProposal(
        (
            r.DAGNode("a", "left", input=r.Literal("left")),
            r.DAGNode("b", "right", input=r.Literal("right")),
            r.DAGNode(
                "join",
                "collect",
                depends_on=("a", "b"),
                input=r.InputList((r.ValueRef("b"), r.InputMap({"left": r.ValueRef("a")}))),
            ),
        ),
        output=r.InputList((r.ValueRef("join"), r.Literal(None))),
        output_schema={"type": "array"},
    ).to_dict()


def test_array_schema_is_opt_in_and_validates_nested_binding_shape():
    enabled = r.ModelDAGPlanner(array_bindings=True)
    assert r.ModelDAGPlanner().identity == r.ModelDAGPlanner(array_bindings=False).identity
    assert enabled.identity != r.ModelDAGPlanner().identity
    assert "kind:array" in enabled.agent.instructions
    default = Draft202012Validator(r.ModelDAGPlanner().agent.output_schema)
    selected = Draft202012Validator(enabled.agent.output_schema)
    value = proposal()
    assert not default.is_valid(value)
    assert selected.is_valid(value)
    value["nodes"][-1]["input"]["items"][1]["fields"]["left"] = {"kind": "array"}
    assert not selected.is_valid(value)
    value["nodes"][-1]["input"]["items"][1]["fields"]["left"] = {
        "kind": "array",
        "items": [{"kind": "literal", "value": 0}] * 257,
    }
    assert not selected.is_valid(value)


def test_existing_profile_factory_can_select_array_model_planner():
    factory, config = r.ComponentRegistry().prepare(
        "planners", {"adapter": "dag-model", "config": {"array_bindings": True}}
    )
    assert (
        factory(config, None)["dag-model"].identity
        == r.ModelDAGPlanner(array_bindings=True).identity
    )
    with pytest.raises(ValidationError, match="boolean"):
        r.ModelDAGPlanner(array_bindings=1)


class ScriptedPlanner:
    identity = {"kind": "test-array-planning", "version": "1"}

    def __init__(self):
        self.calls = 0

    async def complete(self, messages, tools):
        assert tools == []
        assert "kind:array" in messages[0]["content"]
        self.calls += 1
        return r.ModelResponse(output=proposal())


def registry():
    from relf_agent.workflow_executors import IdentityNodeExecutor

    nodes = r.NodeExecutorRegistry()
    for name in ("echo", "approval"):
        nodes.register(
            r.NodeExecutorSpec(
                name, "Echo input", effect="read_only", requires_approval=name == "approval"
            ),
            IdentityNodeExecutor(),
        )
    return nodes


def options(provider):
    return {
        "providers": {"default": provider},
        "tools": r.ToolRegistry(),
        "workflow_executors": registry(),
        "planners": {"dag-model": r.ModelDAGPlanner(array_bindings=True)},
    }


def workflow():
    members = {
        name: r.GraphWorkflowSpec(
            name,
            (r.GraphNode("echo", executor="approval" if name == "collect" else "echo"),),
            output=r.ValueRef("echo"),
        )
        for name in ("left", "right", "collect")
    }
    return r.DynamicWorkflowSpec(
        "array-planning",
        members,
        planner="dag-model",
        plan_mode="dag",
        child_budget=2,
        max_steps=4,
        max_revisions=1,
        max_concurrency=2,
    )


def test_local_adopts_model_array_plan_and_recovers_without_replanning(tmp_path):
    from .test_graph_shared_state import pause

    provider = ScriptedPlanner()
    flow = workflow()

    def host():
        return r.Runtime(
            r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **options(provider)),
            owned=True,
        )

    async def run():
        async with host() as runtime:
            original = await runtime.submit(flow, "collect", command_id="run", budget=12)
            item = await pause(original, 10)
            assert provider.calls == 1
        async with host() as runtime:
            resumed = await runtime.submit(flow, "collect", command_id="run", budget=12)
            assert (resumed.ref, resumed.receipt) == (original.ref, original.receipt)
            assert await resumed.pending() == [item]
            owner = await runtime.aattach(r.RunRef.from_dict(item["ref"]))
            args = item["action_id"], item["digest"]
            receipt = await owner.approve(*args, command_id="approve")
            assert await owner.approve(*args, command_id="approve") == receipt
            finished = await resumed.wait(wait_timeout=10, terminal_only=True)
            assert finished.snapshot.state == "succeeded", finished
            assert finished.snapshot.result == [["right", {"left": "left"}], None]
            assert provider.calls == 1

    asyncio.run(asyncio.wait_for(run(), 30))


def test_real_temporal_model_array_proposal_recovers_original_child_approval(tmp_path):
    from .test_graph_shared_state import pause
    from .test_temporal_workflow_node_sessions import host

    if not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires a real local Temporal service")
    provider = ScriptedPlanner()

    async def run():
        flow = workflow()
        async with host(tmp_path, "plain", options(provider)) as (client, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                original = await runtime.submit(flow, "collect", command_id="run", budget=12)
                pending = await pause(original, 35)
                assert provider.calls == 1
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                resumed = await runtime.submit(flow, "collect", command_id="run", budget=12)
                assert (resumed.ref, resumed.receipt) == (original.ref, original.receipt)
                assert await resumed.pending() == [pending]
                owner = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
                args = pending["action_id"], pending["digest"]
                receipt = await owner.approve(*args, command_id="approve")
                assert await owner.approve(*args, command_id="approve") == receipt
                finished = await resumed.wait(wait_timeout=35, terminal_only=True)
                assert finished.snapshot.state == "succeeded", finished
                assert finished.snapshot.result == [["right", {"left": "left"}], None]
                assert provider.calls == 1
                for name, ref in (("root", resumed.ref), ("node", owner.ref)):
                    history = await client.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json(), encoding="utf-8")
                    await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 120))


def test_temporal_array_fan_out_adopts_declared_result(tmp_path):
    from .test_temporal_workflow_node_sessions import host

    if not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires a real local Temporal service")
    worker = workflow().members["left"]
    flow = r.DynamicWorkflowSpec(
        "array-fan-out",
        {"worker": r.GraphWorkflowSpec.from_dict(worker)},
        planner="array-fan-out",
        plan_mode="dag",
        child_budget=2,
        max_steps=1,
    )
    execution = {
        "providers": {},
        "tools": r.ToolRegistry(),
        "workflow_executors": registry(),
        "planners": {"array-fan-out": r.ListFanOutDAGPlanner()},
    }

    async def run():
        async with host(tmp_path, "plain", execution) as (client, engine, start, _):
            async with start(), r.Runtime.from_temporal(engine) as runtime:
                original = await runtime.submit(flow, [3], command_id="batch", budget=4)
                finished = await original.wait(wait_timeout=35, terminal_only=True)
                assert finished.snapshot.state == "succeeded", finished
                assert finished.snapshot.result == [3]
                history = await client.get_workflow_handle(original.ref.run_id).fetch_history()
                (tmp_path / "root.json").write_text(history.to_json(), encoding="utf-8")
                await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 70))
