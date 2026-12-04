import asyncio
import json
import os
import uuid
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import (
    AuthorizationDenied,
    DefinitionMismatch,
    IdempotencyConflict,
    NotFound,
    ValidationError,
)
from relf_agent.types import canonical, digest

from .test_graph_shared_state import (
    FINAL,
    MERGED,
    START,
    StateProvider,
    approve,
    fixture,
    graph_state,
    integration_graph,
    pause,
)


def proposal(*, reordered=False, patched=False):
    writers = [
        r.DAGNode(name, name, input=r.ValueRef("$state"), writes_state=True)
        for name in ("left", "right")
    ]
    if reordered:
        writers.reverse()
    output = r.ValueRef("join")
    if patched:
        output = r.InputMap({"state": r.ValueRef("$state"), "observed": r.ValueRef("join")})
    return r.DAGProposal(
        [
            *writers,
            r.DAGNode("join", "join", depends_on=("left", "right"), input=r.ValueRef("$state")),
        ],
        output=output,
    )


class StatePlanner:
    identity = {"kind": "state-planner", "version": "1"}

    async def plan(self, request, caller):
        assert request.constraints["graph_state"] == graph_state().to_dict()
        return proposal()


class PlanningProvider:
    identity = {"kind": "planning-fixture", "version": "1"}

    def __init__(self, requests):
        self.requests = requests

    async def complete(self, messages, tools):
        assert not tools
        request = json.loads(next(m["content"] for m in messages if m["role"] == "user"))
        self.requests.append(request)
        assert request["constraints"]["graph_state"] == graph_state().to_dict()
        return r.ModelResponse(proposal().to_dict())


def definition(planner="state-planner"):
    return r.DynamicWorkflowSpec(
        "state-dag",
        {node.id: node.agent for node in integration_graph().nodes},
        plan_mode="dag",
        planner=planner,
        state=graph_state(),
        max_concurrency=2,
    )


async def check_patch_checkpoint(handle, host):
    first = await handle.plan_checkpoint(0)
    assert first.source == "patch"
    assert first.progress.plan_revision == 0
    assert first.proposal_digest == digest(proposal().to_dict())
    assert first.graph_state == {"notes": ["start", "right"], "total": 3}
    assert first.result_digests == {"right": digest({"notes": ["right"], "total": 3})}
    nodes = {node.node_id: node for node in first.progress.nodes}
    assert nodes["left"].owner_run_id and nodes["left"].state == "waiting_approval"
    assert nodes["right"].state == "completed" and nodes["join"].state == "pending"
    forged = replace(handle.ref, release_digest="0" * 64)
    with pytest.raises(DefinitionMismatch):
        await r.AgentRun(host, forged).plan_checkpoint(0)
    with pytest.raises(DefinitionMismatch):
        await r.AgentRun(host, forged).node_checkpoint("right", plan_revision=0)
    with pytest.raises(NotFound):
        await handle.plan_checkpoint(2)
    first.graph_state["notes"].append("observer mutation")
    first.result_digests.clear()
    assert (await handle.plan_checkpoint(0)).graph_state["notes"] == ["start", "right"]
    first = await handle.plan_checkpoint(0)
    assert len(first.result_digests) == 1
    return first


async def check_node_checkpoints(handle):
    right = await handle.node_checkpoint("right", plan_revision=0)
    assert right.run_id == handle.ref.run_id and right.plan_revision == 0
    assert [(node.node_id, node.state) for node in right.transitions] == [("right", "completed")]
    assert right.graph_state == {"notes": ["start", "right"], "total": 3}
    assert right.result_digests == {"right": digest({"notes": ["right"], "total": 3})}
    for node, revision in (("left", 0), ("right", 1)):
        with pytest.raises(NotFound):
            await handle.node_checkpoint(node, plan_revision=revision)
    return right


def test_dag_state_definition_is_trusted_and_proposal_remains_declarative():
    spec = definition()
    wire = spec.to_dict()
    assert wire["state"] == graph_state().to_dict()
    assert r.DynamicWorkflowSpec.from_dict(wire).to_dict() == wire
    proposed = r.DAGProposal.from_dict(proposal().to_dict())
    assert "state" not in proposed.to_dict()
    assert proposed.graph(state=wire["state"]).to_dict()["state"] == wire["state"]
    with pytest.raises(ValidationError, match="state"):
        proposed.graph()
    with pytest.raises(ValidationError, match="DAG"):
        r.DynamicWorkflowSpec("flat", {"one": r.AgentSpec("one", "Work")}, state=graph_state())


def test_model_planner_state_schema_is_opt_in():
    from jsonschema import Draft202012Validator

    stateful = proposal().to_dict()
    assert not Draft202012Validator(r.ModelDAGPlanner().agent.output_schema).is_valid(stateful)
    enabled = r.ModelDAGPlanner(state_updates=True)
    assert Draft202012Validator(enabled.agent.output_schema).is_valid(stateful)
    assert "$state" in enabled.agent.instructions


def test_checkpoint_wire_bounds_dense_dependencies_with_large_shared_state():
    from relf_agent import workflow_checkpoint

    names = tuple(f"parent_{index}_".ljust(64, "x") for index in range(64))
    spec = r.DAGProposal(
        [r.DAGNode(name, "worker", writes_state=name == names[0]) for name in names]
        + [r.DAGNode(f"consumer_{index}", "worker", depends_on=names) for index in range(192)]
    )
    state = r.GraphState({"text": "replace"}, {"text": ""})
    plan = r.StaticWorkflowCompiler().compile(spec.graph(state=state.to_dict())).to_dict()
    flow = {
        "kind": "dynamic",
        "plan_revision": 0,
        "dag": {
            "plan": plan,
            "proposal": spec.to_dict(),
            "nodes": {
                node["id"]: {
                    "state": "completed",
                    "input": None,
                    "result": {"text": "é" * 500_000} if node.get("writes_state") else None,
                }
                for node in plan["nodes"]
            },
        },
    }
    checkpoint = workflow_checkpoint.inspect_checkpoint("root", "running", 1, flow, {}, 0)
    assert len(canonical(checkpoint.to_dict()).encode("utf-8")) > 2 * 1024**2
    wire = canonical(workflow_checkpoint.encode_checkpoint(checkpoint))
    assert len(wire.encode("utf-8")) < 1_500_000
    assert workflow_checkpoint.decode_checkpoint(json.loads(wire)) == checkpoint


def test_temporal_stateful_dag_freezes_the_output_binding_during_verification():
    from .test_temporal_composites import observation, state

    spec = r.DynamicWorkflowSpec(
        "verified-state",
        {"write": r.AgentSpec("write", "Return data.")},
        plan_mode="dag",
        state=graph_state(),
    )
    parent = state(spec)
    write = r.DAGNode("write", "write", writes_state=True)
    parent.accept_selection(r.DAGProposal([write]).to_dict())
    (call,) = parent.next_calls()
    parent.mark_started(call["run_id"])
    parent.observe(call["run_id"], observation(parent, call, result={"total": 2}))
    assert parent.next_calls() == []
    assert parent.stage == "verify" and parent.dag["result"] == {"notes": ["start"], "total": 2}
    with pytest.raises(ValidationError, match="active DAG"):
        parent.patch(r.DAGProposal([write], output=r.Literal("changed")).to_dict(), 0)
    assert parent.plan_revision == 0


@pytest.mark.parametrize("planner", ["state-planner", "dag-model"])
def test_local_dag_retains_state_on_patch_and_resume(tmp_path, planner):
    async def run():
        calls, effects = [], []
        providers, tools = fixture(calls, effects)
        requests = []
        providers["plan"] = PlanningProvider(requests)
        planners = {
            "state-planner": StatePlanner(),
            "dag-model": r.ModelDAGPlanner(provider="plan", state_updates=True),
        }

        def engine():
            return r.LocalEngine(
                r.SQLiteStore(tmp_path / "dag.sqlite"),
                providers=providers,
                tools=tools,
                planners=planners,
            )

        first = engine()
        async with r.Runtime(first, owned=True) as host:
            handle = await host.create_agent(definition(planner)).submit({}, command_id="first")
            item = await pause(handle, 10)
            ref = handle.ref
            assert (await handle.plan_checkpoint()).source == "current"
            with pytest.raises(ValidationError, match="order"):
                first.patch_plan(
                    ref.run_id,
                    proposal(reordered=True),
                    expected_plan_revision=0,
                    command_id="reorder",
                )
            patched = proposal(patched=True)
            receipt = first.patch_plan(
                ref.run_id, patched, expected_plan_revision=0, command_id="patch"
            )
            assert receipt.outcome["plan_revision"] == 1
        second = engine()
        async with r.Runtime(second, owned=True) as host:
            handle = await host.aattach(ref)
            checkpoint = await check_patch_checkpoint(handle, host)
            adoption = await check_node_checkpoints(handle)
            assert (
                second.patch_plan(ref.run_id, patched, expected_plan_revision=0, command_id="patch")
                == receipt
            )
            await approve(host, handle, item, 10)
            assert await handle.plan_checkpoint(0) == checkpoint
            assert (await handle.plan_checkpoint()).graph_state == MERGED
            left = await handle.node_checkpoint("left", plan_revision=1)
            assert (
                left.graph_state == MERGED and left.based_on_revision > adoption.based_on_revision
            )
            assert await check_node_checkpoints(handle) == adoption
        assert calls.count(("right", START)) == calls.count(("join", MERGED)) == len(effects) == 1
        assert len(requests) == int(planner == "dag-model")

    asyncio.run(asyncio.wait_for(run(), 40))


@pytest.mark.parametrize(
    "backend",
    [
        "local",
        pytest.param(
            "temporal",
            marks=pytest.mark.skipif(
                not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal"
            ),
        ),
    ],
)
def test_replanning_starts_from_declared_initial_state_and_keeps_original_results(
    tmp_path, backend
):
    prefix = ("r0.step.", "r1.step.") if backend == "local" else ("0:", "1:")

    class Planner:
        identity = {"kind": "revision-state-plan", "version": "1"}

        async def plan(self, request, caller):
            if request.revision == 1:
                assert request.results[-1]["result"] == {"notes": ["start", "round-0"], "total": 1}
            return r.DAGProposal(
                [
                    r.DAGNode(
                        "update",
                        "update",
                        writes_state=True,
                        input=r.Literal(
                            {"notes": [f"round-{request.revision}"], "total": request.revision + 1}
                        ),
                    ),
                    r.DAGNode("view", "view", depends_on=("update",), input=r.ValueRef("$state")),
                ]
            )

    class Verifier:
        identity = {"kind": "revision-state-verifier", "version": "1"}

        def verify(self, request):
            if request.revision == 0:
                assert request.results[0] == {
                    "id": prefix[0] + "update",
                    "member": "update",
                    "result": {"notes": ["round-0"], "total": 1},
                }
                return r.Verification("replan")
            return r.Verification("succeeded", request.results[-1]["result"])

    async def exercise(host):
        spec = r.DynamicWorkflowSpec(
            "revision-state",
            {
                name: r.AgentSpec(name, "Return input.", provider=name)
                for name in ("update", "view")
            },
            plan_mode="dag",
            planner="state-plan",
            verifier="state-verify",
            state=graph_state(),
        )
        handle = await host.create_agent(spec).submit({}, command_id="first")
        result = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
        assert result.state == "succeeded" and result.result == {
            "notes": ["start", "round-1"],
            "total": 2,
        }, result
        previous = await handle.plan_checkpoint(0)
        assert previous.source == "replan"
        assert previous.graph_state == {"notes": ["start", "round-0"], "total": 1}
        assert (await handle.plan_checkpoint()).graph_state == result.result
        old_node = await handle.node_checkpoint("update", plan_revision=0)
        new_node = await handle.node_checkpoint("update", plan_revision=1)
        assert old_node.graph_state == previous.graph_state
        assert new_node.graph_state == result.result
        assert old_node.transitions[0].child_run_id != new_node.transitions[0].child_run_id

        branch = await handle.fork_from_checkpoint("update", plan_revision=0, command_id="fork")
        finished = (await branch.wait(wait_timeout=10, terminal_only=True)).snapshot
        assert finished.state == "succeeded" and finished.result == result.result, finished
        branch_info = await branch.diagnostics()
        assert branch_info.workflow["fork"]["source_run_id"] == handle.ref.run_id
        assert branch_info.workflow["fork"]["source_plan_revision"] == 0
        assert [call["id"] for call in branch_info.workflow["children"]] == [
            prefix[0] + "view",
            prefix[1] + "update",
            prefix[1] + "view",
        ]
        return branch.ref

    async def run():
        components = dict(
            providers={name: StateProvider("join", []) for name in ("update", "view")},
            tools=r.ToolRegistry(),
            planners={"state-plan": Planner()},
            plan_verifiers={"state-verify": Verifier()},
        )
        if backend == "local":
            engine = r.LocalEngine(r.SQLiteStore(tmp_path / "revisions.sqlite"), **components)
            async with r.Runtime(engine, owned=True) as host:
                await exercise(host)
            return

        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        execution = r.TemporalRuntime(**components)
        queue = "dag-replan-fork-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("dag-fork", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    branch = await exercise(host)
                history = await client.get_workflow_handle(branch.run_id).fetch_history()
                (tmp_path / "dynamic-replan-fork.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 20 if backend == "local" else 60))


@pytest.mark.parametrize("session_fork", [False, True], ids=["standalone", "session-turn"])
def test_fork_of_patched_local_dag_keeps_retired_plan_and_recovers_own_controls(
    tmp_path, session_fork
):
    async def run():
        calls, effects = [], []
        providers, tools = fixture(calls, effects)
        db = tmp_path / "fork.sqlite"

        def host():
            return r.Runtime(
                r.LocalEngine(
                    r.SQLiteStore(db),
                    providers=providers,
                    tools=tools,
                    planners={"state-planner": StatePlanner()},
                ),
                owned=True,
            )

        async with host() as runtime:
            agent = runtime.create_agent(definition())
            owner = await agent.open_session("source", command_id="open") if session_fork else agent
            source = await owner.submit({}, command_id="source")
            pending = await pause(source, 10)
            point = await check_node_checkpoints(source)
            with pytest.raises(ValidationError, match="settled"):
                await source.fork_from_checkpoint(
                    "right",
                    plan_revision=0,
                    command_id="early",
                    session_id="early" if session_fork else None,
                )
            runtime.engine.patch_plan(
                source.ref.run_id,
                proposal(patched=True),
                expected_plan_revision=0,
                command_id="change-output",
            )
            await approve(runtime, source, pending, 10)
            with pytest.raises(ValidationError, match="original plan_revision"):
                await source.fork_from_checkpoint(
                    "right",
                    command_id="missing-revision",
                    session_id="missing" if session_fork else None,
                )
            current = await source.fork_from_checkpoint(
                "left",
                plan_revision=1,
                command_id="current-fork",
                session_id="current" if session_fork else None,
            )
            completed = (await current.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert completed.state == "succeeded" and completed.result == {
                "state": MERGED,
                "observed": MERGED,
            }
            branch = await source.fork_from_checkpoint(
                "right",
                plan_revision=0,
                command_id="fork",
                session_id="branch" if session_fork else None,
            )
            item = await pause(branch, 10)
            assert item["action_id"] != pending["action_id"]
            assert (await branch.plan_revision()).proposal_digest == digest(proposal().to_dict())
            assert (await branch.diagnostics()).workflow["fork"][
                "based_on_revision"
            ] == point.based_on_revision
            store = runtime.engine.store
            source_data = store.run(source.ref.run_id)
            entry = source_data["dag_fork_sources"]["0"]
            entry["snapshot"]["nodes"]["right"]["result"]["total"] = 100
            store.save_run(source_data)
            with pytest.raises(DefinitionMismatch, match="retired DAG"):
                await source.fork_from_checkpoint(
                    "right",
                    plan_revision=0,
                    command_id="bad-seed",
                    session_id="tampered" if session_fork else None,
                )
            source_data["dag_fork_sources"].clear()
            store.save_run(source_data)

        async with host() as runtime:
            source = await runtime.aattach(source.ref)
            retry = await source.fork_from_checkpoint(
                "right",
                plan_revision=0,
                command_id="fork",
                session_id="branch" if session_fork else None,
            )
            assert retry.ref == branch.ref and retry.receipt == branch.receipt
            with pytest.raises(NotFound, match="retired"):
                await source.fork_from_checkpoint(
                    "right",
                    plan_revision=0,
                    command_id="evicted",
                    session_id="evicted" if session_fork else None,
                )
            assert await retry.pending() == [item]
            owner = await runtime.aattach(r.RunRef.from_dict(item["ref"]))
            await owner.approve(item["action_id"], item["digest"], command_id="fork-approve")
            branch_result = (await retry.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert branch_result.state == "succeeded" and branch_result.result == MERGED
            assert (await source.status()).result == {"state": MERGED, "observed": MERGED}
            if session_fork:
                assert retry.turn == branch.turn and retry.turn.turn_seq == 1
                assert (await runtime.attach_session(retry.turn.session).turns()) == [retry.turn]
        assert calls.count(("right", START)) == 1
        assert len(effects) == 2

    asyncio.run(asyncio.wait_for(run(), 30))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_dag_keeps_state_across_patch_worker_restart_and_history_replay(tmp_path):
    async def run():
        from temporalio.client import Client

        calls, effects = [], []
        providers, tools = fixture(calls, effects)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        execution = r.TemporalRuntime(
            providers=providers, tools=tools, planners={"state-planner": StatePlanner()}
        )
        queue = "dag-state-" + uuid.uuid4().hex
        options = dict(
            task_queue=queue,
            release=execution.orchestration_release,
            activity_timeout=10,
        )
        engine = r.TemporalEngine(client, scope=r.Scope("dag-state", queue), **options)
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(definition()).submit({}, command_id="first")
                    item = await pause(handle, 20)
                    ref = handle.ref
                    async with asyncio.timeout(10):
                        while True:
                            info = await handle.diagnostics()
                            if any(
                                child["member"] == "right" and child["settled"]
                                for child in info.workflow["children"]
                            ):
                                break
                            await asyncio.sleep(0.05)
                    with pytest.raises(ValidationError):
                        await engine.patch_plan(
                            ref.run_id,
                            proposal(reordered=True),
                            expected_plan_revision=0,
                            command_id="reorder",
                        )
                    patched = proposal(patched=True)
                    receipt = await engine.patch_plan(
                        ref.run_id, patched, expected_plan_revision=0, command_id="patch"
                    )
                    assert receipt.outcome["plan_revision"] == 1
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    checkpoint = await check_patch_checkpoint(handle, host)
                    adoption = await check_node_checkpoints(handle)
                    foreign = r.TemporalEngine(client, scope=r.Scope("other", queue), **options)
                    try:
                        with pytest.raises(AuthorizationDenied):
                            await foreign.plan_checkpoint(ref.run_id, 0)
                        with pytest.raises(AuthorizationDenied):
                            await foreign.node_checkpoint(ref.run_id, "right", plan_revision=0)
                    finally:
                        await foreign.aclose()
                    assert (
                        await engine.patch_plan(
                            ref.run_id, patched, expected_plan_revision=0, command_id="patch"
                        )
                        == receipt
                    )
                    await approve(host, handle, item, 20)
                    assert await handle.plan_checkpoint(0) == checkpoint
                    assert (await handle.plan_checkpoint()).graph_state == MERGED
                    left = await handle.node_checkpoint("left", plan_revision=1)
                    assert (
                        left.graph_state == MERGED
                        and left.based_on_revision > adoption.based_on_revision
                    )
                    assert await check_node_checkpoints(handle) == adoption
                    info = await handle.diagnostics()
                    current = await handle.fork_from_checkpoint(
                        "left", plan_revision=1, command_id="branch-current"
                    )
                    current_result = (
                        await current.wait(wait_timeout=20, terminal_only=True)
                    ).snapshot
                    assert current_result.state == "succeeded" and current_result.result == FINAL
                    branch = await handle.fork_from_checkpoint(
                        "right", plan_revision=0, command_id="branch-retired"
                    )
                    branch_item = await pause(branch, 20)
                    assert branch_item["action_id"] != item["action_id"]
                    assert (await branch.plan_revision()).proposal_digest == digest(
                        proposal().to_dict()
                    )
                for workflow_id in [ref.run_id, *(c["run_id"] for c in info.workflow["children"])]:
                    history = await client.get_workflow_handle(workflow_id).fetch_history()
                    if workflow_id == ref.run_id:
                        (tmp_path / "plan-checkpoint.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    original = await host.aattach(ref)
                    retry = await original.fork_from_checkpoint(
                        "right", plan_revision=0, command_id="branch-retired"
                    )
                    assert retry.ref == branch.ref and retry.receipt == branch.receipt
                    assert await retry.pending() == [branch_item]
                    with pytest.raises(IdempotencyConflict):
                        await original.fork_from_checkpoint(
                            "left", plan_revision=1, command_id="branch-retired"
                        )
                    owner = await host.aattach(r.RunRef.from_dict(branch_item["ref"]))
                    await owner.approve(
                        branch_item["action_id"], branch_item["digest"], command_id="branch-approve"
                    )
                    outcome = (await retry.wait(wait_timeout=20, terminal_only=True)).snapshot
                    assert outcome.state == "succeeded" and outcome.result == MERGED, outcome
                    assert (await original.status()).result == FINAL
                    provenance = (await retry.diagnostics()).workflow["fork"]
                    assert provenance["source_plan_revision"] == 0
                    assert provenance["based_on_revision"] == adoption.based_on_revision
                history = await client.get_workflow_handle(branch.ref.run_id).fetch_history()
                (tmp_path / "dynamic-fork.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=client.namespace)
            assert calls.count(("right", START)) == 1
            assert calls.count(("join", MERGED)) == 3 and len(effects) == 2
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 75))
