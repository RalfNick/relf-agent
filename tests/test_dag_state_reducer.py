"""Host-pinned Python state reduction in the original dynamic DAG authority."""

import asyncio
import json
import os
from uuid import uuid4

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_managed_state_reducer import _FOLDS, reducer_nodes

INITIAL = {"score": {"score": 0, "trace": []}}
SEEDED = {"score": {"score": 2, "trace": ["seed"]}}
EXPECTED = {"score": {"score": 16, "trace": ["seed", 3, 2]}}


def state():
    return r.GraphState({"score": "replace"}, INITIAL, overwrite_fields=("score",))


class Provider:
    def __init__(self, name, output):
        self.output = output
        self.identity = {"kind": "dag-reducer-fixture", "version": "1", "name": name}

    async def complete(self, messages, tools):
        return r.ModelResponse(self.output)


def providers():
    return {
        "seed": Provider("seed", SEEDED),
        "low": Provider("low", {"score": 2}),
        "high": Provider("high", {"score": 3}),
    }


def flow():
    return r.DynamicWorkflowSpec(
        "dynamic-scorer",
        {
            **{
                name: r.AgentSpec(name, "Supply a score.", provider=name)
                for name in ("seed", "low", "high")
            },
            "score-reducer": r.state_reducer_member(
                executor="score-reducer", field="score", name="scorer"
            ),
        },
        plan_mode="dag",
        planner="score-plan",
        state=state(),
        child_budget=8,
        max_concurrency=2,
    )


def proposal(sources=("high", "low")):
    return r.DAGProposal(
        [
            r.DAGNode("seed", "seed", writes_state=True),
            r.DAGNode("low", "low", depends_on=("seed",)),
            r.DAGNode("high", "high", depends_on=("seed",)),
            r.state_reducer_dag_node(
                "fold", member="score-reducer", field="score", sources=sources
            ),
        ],
        output=r.ValueRef("$state"),
    )


class Planner:
    identity = {"kind": "score-plan", "version": "1"}

    async def plan(self, request, caller):
        assert "score-reducer" in request.members
        assert request.constraints["graph_state"] == state().to_dict()
        return proposal()


def components():
    return {
        "providers": providers(),
        "tools": r.ToolRegistry(),
        "workflow_executors": reducer_nodes(),
        "planners": {"score-plan": Planner()},
    }


def portable_tools():
    return reducer_nodes().manifests(["__relf_node__:score-reducer"])


def test_member_and_proposal_round_trip_and_bind_original_state():
    definition, plan = flow(), proposal()
    assert r.DynamicWorkflowSpec.from_dict(definition.to_dict()).to_dict() == definition.to_dict()
    rebuilt = r.DAGProposal.from_dict(plan.to_dict())
    assert rebuilt.to_dict() == plan.to_dict()
    assert rebuilt.graph(state=state(), members=definition.members, tools=portable_tools())


@pytest.mark.parametrize("changed", ["initial", "overwrite", "receiver", "sources", "write_flag"])
def test_reducer_plan_cannot_forge_grant_or_pass_substituted_input(changed):
    wire = proposal().to_dict()
    declared_state = state()
    fold = wire["nodes"][-1]
    if changed == "initial":
        declared_state = r.GraphState({"score": "replace"}, overwrite_fields=("score",))
    elif changed == "overwrite":
        declared_state = r.GraphState({"score": "replace"}, INITIAL)
    elif changed == "receiver":
        fold["input"]["fields"]["current"] = {"kind": "literal", "value": {"score": 100}}
    elif changed == "sources":
        fold["input"]["fields"]["updates"]["items"].reverse()
    else:
        fold.pop("writes_state")
    with pytest.raises(ValidationError, match="DAG state reducer"):
        r.DAGProposal.from_dict(wire).graph(
            state=declared_state, members=flow().members, tools=portable_tools()
        )


def test_marked_reducer_must_publish_its_original_patch():
    members = flow().members
    members["score-reducer"]["output"] = {
        "kind": "ref",
        "source": "$state",
        "path": [],
        "required": True,
        "default": None,
    }
    with pytest.raises(ValidationError, match="reducer member definition"):
        proposal().graph(state=state(), members=members, tools=portable_tools())


def test_old_unmarked_members_keep_their_generic_dag_binding():
    members = flow().members
    members["score-reducer"].pop("state_reducer_member_protocol", None)
    wire = proposal().to_dict()
    fold = wire["nodes"][-1]
    fold["input"]["fields"]["current"] = {"kind": "literal", "value": {"score": 100}}
    graph = r.DAGProposal.from_dict(wire).graph(
        state=state(), members=members, tools=portable_tools()
    )
    assert graph.nodes[-1].input.fields["current"] == r.Literal({"score": 100})


async def check_resume(host, handle, pending, *, wait_seconds):
    with pytest.raises(ValidationError):
        await handle.patch_plan(
            proposal(("low", "high")), expected_plan_revision=0, command_id="change-order"
        )
    child = await host.aattach(r.RunRef.from_dict(pending["ref"]))
    args = pending["action_id"], pending["digest"]
    receipt = await child.approve(*args, command_id="approve-score")
    assert receipt == await child.approve(*args, command_id="approve-score")
    snapshot = (await handle.wait(wait_timeout=wait_seconds, terminal_only=True)).snapshot
    assert snapshot.state == "succeeded", snapshot
    assert snapshot.result == EXPECTED
    assert (await handle.node_checkpoint("fold", plan_revision=0)).graph_state == EXPECTED
    assert _FOLDS == [(["seed"], 3), (["seed", 3], 2)]
    return child.ref.run_id


def test_local_dag_reducer_uses_original_outer_state_on_reopen(tmp_path):
    _FOLDS.clear()

    def host():
        return r.Runtime(
            r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **components()), owned=True
        )

    async def run():
        async with host() as original:
            handle = await original.create_agent(flow()).submit({}, budget=48, command_id="score")
            control = await handle.wait_for_control(wait_timeout=15)
            assert len(control.controls) == 1, control.snapshot.error
            pending = control.controls[0]
            ref = handle.ref
            assert not _FOLDS
        async with host() as replacement:
            await check_resume(
                replacement, await replacement.aattach(ref), pending, wait_seconds=15
            )

    asyncio.run(asyncio.wait_for(run(), 45))


def test_model_proposal_uses_same_host_declared_reducer(tmp_path):
    _FOLDS.clear()

    class PlanningProvider:
        identity = {"kind": "reducer-planning-fixture", "version": "1"}

        async def complete(self, messages, tools):
            request = json.loads(
                next(item["content"] for item in messages if item["role"] == "user")
            )
            assert request["capabilities"]["score-reducer"]["kind"] == "graph"
            assert request["constraints"]["graph_state"] == state().to_dict()
            return r.ModelResponse(proposal().to_dict())

    selected = components()
    selected["providers"]["planner"] = PlanningProvider()
    selected["planners"]["score-plan"] = r.ModelDAGPlanner(
        provider="planner", state_updates=True, array_bindings=True
    )

    async def run():
        engine = r.LocalEngine(r.SQLiteStore(tmp_path / "plan.sqlite"), **selected)
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(flow()).submit({}, budget=48, command_id="score")
            paused = await handle.wait_for_control(wait_timeout=15)
            (pending,) = paused.controls
            assert not _FOLDS
            await check_resume(host, handle, pending, wait_seconds=15)

    asyncio.run(asyncio.wait_for(run(), 45))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_dag_reducer_applies_only_captured_result_after_worker_change(tmp_path):
    from temporalio.client import Client

    _FOLDS.clear()

    async def run():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = f"dynamic-reducer-{uuid4().hex}"
        original = r.TemporalRuntime(**components())

        def engine():
            return r.TemporalEngine(
                client,
                task_queue=queue,
                scope=r.Scope("reducer-dag", queue),
                release=original.orchestration_release,
                activity_timeout=10,
            )

        async with r.build_temporal_worker(client, task_queue=queue, runtime=original):
            async with r.Runtime.from_temporal(engine()) as host:
                handle = await host.create_agent(flow()).submit({}, budget=48, command_id="score")
                control = await handle.wait_for_control(wait_timeout=30)
                assert len(control.controls) == 1, control.snapshot.error
                pending = control.controls[0]
                ref = handle.ref
                assert not _FOLDS
        replacement = r.TemporalRuntime(**components())
        async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
            async with r.Runtime.from_temporal(engine()) as host:
                handle = await host.aattach(ref)
                child = await check_resume(host, handle, pending, wait_seconds=30)
                info = await handle.diagnostics()
                (fold,) = (
                    row for row in info.workflow["children"] if row["member"] == "score-reducer"
                )
                for index, run_id in enumerate((handle.ref.run_id, fold["run_id"], child)):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"history-{index}.json").write_text(
                        history.to_json(), encoding="utf-8"
                    )
                    await r.replay_temporal_history(history, namespace=client.namespace)
                assert _FOLDS == [(["seed"], 3), (["seed", 3], 2)]

    asyncio.run(asyncio.wait_for(run(), 100))
