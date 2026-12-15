import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import NotFound, ValidationError
from relf_agent.types import digest


def graph_state():
    return r.GraphState(
        initial={"notes": ["start"], "total": 0},
        reducers={"notes": "append", "total": "sum", "decision": "replace"},
        schema={"type": "object", "required": ["notes", "total"]},
    )


def workflow():
    agent = r.AgentSpec("worker", "Supply a state update.")
    return r.GraphWorkflowSpec(
        "state-graph",
        [
            r.GraphNode(
                "join", agent=agent, depends_on=("left", "right"), input=r.ValueRef("$state")
            ),
            r.GraphNode("right", agent=agent, depends_on=("seed",), writes_state=True),
            r.GraphNode("left", agent=agent, depends_on=("seed",), writes_state=True),
            r.GraphNode("unrelated", agent=agent, writes_state=True),
            r.GraphNode("seed", agent=agent, writes_state=True),
        ],
        state=graph_state(),
        max_concurrency=2,
    )


def completed(**result):
    return {"state": "completed", "result": result}


def test_state_views_follow_ancestry_and_stable_topology():
    graph = workflow()
    wire = graph.to_dict()
    assert r.GraphWorkflowSpec.from_dict(wire).to_dict() == wire
    plan = r.StaticWorkflowCompiler().compile(graph)
    assert plan.to_dict()["schema_version"] == 4
    states = {
        "left": completed(notes=["left"], total=2, decision="left"),
        "right": completed(notes=["right"], total=1, decision="right"),
        "seed": completed(notes=["seed"], total=4),
        "unrelated": completed(notes=["unrelated"], total=20),
        "join": {"state": "pending"},
    }
    scheduler = r.StaticWorkflowScheduler()
    batch = scheduler.select(plan, {}, states, 2)
    assert len(batch.selections) == 1 and batch.selections[0].node_id == "join"
    assert batch.selections[0].input == {
        "notes": ["start", "seed", "right", "left"],
        "total": 7,
        "decision": "left",
    }
    states["join"] = completed(internal="non-writer")
    final = scheduler.select(plan, {}, states, 2)
    assert final.done and final.result == {
        "notes": ["start", "unrelated", "seed", "right", "left"],
        "total": 27,
        "decision": "left",
    }


@pytest.mark.parametrize("patch", [{"notes": "bad"}, {"total": True}, {"undeclared": 1}])
def test_invalid_patch_fails_before_a_dependent_node_can_start(patch):
    plan = r.StaticWorkflowCompiler().compile(workflow())
    states = {node.id: {"state": "pending"} for node in workflow().nodes}
    states["seed"] = completed(**patch)
    with pytest.raises(ValidationError, match="state"):
        r.StaticWorkflowScheduler().select(plan, {}, states, 2)


def test_state_reads_and_writes_require_an_explicit_declaration():
    agent = r.AgentSpec("worker", "Answer.")
    for node in (
        r.GraphNode("node", agent=agent, input=r.ValueRef("$state")),
        r.GraphNode("node", agent=agent, writes_state=True),
    ):
        with pytest.raises(ValidationError, match="state"):
            r.GraphWorkflowSpec("unconfigured", [node])


def test_state_binding_can_guard_a_branch_and_skipped_nodes_contribute_nothing():
    agent = r.AgentSpec("worker", "Answer.")
    graph = r.GraphWorkflowSpec(
        "conditions",
        [
            r.GraphNode("first", agent=agent, writes_state=True),
            r.GraphNode(
                "skip",
                agent=agent,
                depends_on=("first",),
                when=r.BranchCondition(r.ValueRef("$state", ("total",)), equals=5),
                writes_state=True,
            ),
        ],
        state=graph_state(),
    )
    plan = r.StaticWorkflowCompiler().compile(graph)
    result = r.StaticWorkflowInterpreter().select(
        plan, {}, {"first": completed(total=1), "skip": {"state": "pending"}}
    )
    assert result.done and result.skipped == ("skip",)
    assert result.result == {"notes": ["start"], "total": 1}


def test_serial_local_transforms_validate_snapshot_and_merge_objects(tmp_path):
    async def run():
        schema = {
            "type": "object",
            "properties": {
                "metadata": {"type": "object", "properties": {"source": {"type": "string"}}}
            },
            "required": ["metadata"],
        }
        declared = r.GraphState(
            reducers={"metadata": "merge"}, initial={"metadata": {"source": "input"}}, schema=schema
        )

        def graph(patch):
            return r.GraphWorkflowSpec(
                "serial-state",
                [
                    r.GraphNode(
                        "ignored",
                        transform="identity",
                        when=r.BranchCondition(r.ValueRef(), "take"),
                    ),
                    r.GraphNode(
                        "patch", transform="identity", input=r.Literal(patch), writes_state=True
                    ),
                    r.GraphNode(
                        "read",
                        transform="identity",
                        input=r.ValueRef("$state"),
                        depends_on=("patch",),
                    ),
                ],
                output=r.ValueRef("read", ("metadata",)),
                state=declared,
            )

        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "serial.sqlite"), providers={}, tools=r.ToolRegistry()
        )
        async with r.Runtime(engine, owned=True) as host:
            good = await host.create_agent(
                graph({"metadata": {"source": "patch", "other": 2}})
            ).submit({}, command_id="good")
            bad = await host.create_agent(graph({"metadata": {"source": 42}})).submit(
                {}, command_id="bad"
            )
            result = (await good.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert result.result == {"source": "patch", "other": 2}, result
            skipped = await good.node_checkpoint("ignored")
            assert skipped.transitions[0].state == "skipped" and skipped.result_digests == {}
            assert skipped.graph_state == declared.initial
            point = await good.node_checkpoint("patch")
            assert point.plan_revision is None
            assert point.graph_state == {"metadata": {"source": "patch", "other": 2}}
            assert set(point.result_digests) == {"patch"}
            assert point.proposal_digest == digest(engine.store.run(good.ref.run_id)["plan"])
            assert (await good.node_checkpoint("read")).based_on_revision > point.based_on_revision
            with pytest.raises(NotFound):
                await good.node_checkpoint("patch", plan_revision=0)
            assert (await bad.wait(wait_timeout=5, terminal_only=True)).snapshot.state == "failed"
            assert (await bad.diagnostics()).workflow["nodes"]["read"]["state"] != "completed"

    asyncio.run(run())


START = {"notes": ["start"], "total": 0}
MERGED = {"notes": ["start", "left", "right"], "total": 5}
FINAL = {"state": MERGED, "observed": MERGED}


class StateProvider:
    def __init__(self, name, calls):
        self.name, self.calls = name, calls
        self.identity = {"kind": "state-fixture", "version": "1", "name": name}

    async def complete(self, messages, tools):
        payload = json.loads(next(m["content"] for m in messages if m["role"] == "user"))
        self.calls.append((self.name, payload))
        if self.name == "join":
            return r.ModelResponse(payload)
        if self.name == "left" and not any(m["role"] == "tool" for m in messages):
            return r.ModelResponse(tool_calls=[r.ToolCall("confirm", {}, "confirm-state")])
        return r.ModelResponse({"notes": [self.name], "total": 2 if self.name == "left" else 3})


def integration_graph():
    nodes = []
    for name in ("left", "right", "join"):
        is_join = name == "join"
        nodes.append(
            r.GraphNode(
                name,
                agent=r.AgentSpec(
                    name,
                    "Supply a state update.",
                    ("confirm",) if name == "left" else (),
                    provider=name,
                ),
                input=r.ValueRef("$state"),
                depends_on=("left", "right") if is_join else (),
                writes_state=not is_join,
            )
        )
    return r.GraphWorkflowSpec(
        "persistent-state",
        nodes,
        output=r.InputMap({"state": r.ValueRef("$state"), "observed": r.ValueRef("join")}),
        state=graph_state(),
        max_concurrency=2,
    )


def fixture(calls, effects):
    providers = {name: StateProvider(name, calls) for name in ("left", "right", "join")}
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True, context_parameter="context")
    async def confirm(*, context):
        effects.append(context.effect_key)
        return {"verified": True}

    return providers, tools


async def pause(handle, wait_seconds):
    waiting = await handle.wait(wait_timeout=wait_seconds)
    assert waiting.snapshot.state == "waiting_approval", (waiting.snapshot.error, waiting)
    (item,) = await handle.pending()
    return item


async def approve(host, handle, item, wait_seconds):
    assert await handle.pending() == [item]
    owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
    receipt = await owner.approve(item["action_id"], item["digest"], command_id="state-approve")
    assert receipt == await owner.approve(
        item["action_id"], item["digest"], command_id="state-approve"
    )
    done = await handle.wait(wait_timeout=wait_seconds, terminal_only=True)
    assert done.snapshot.state == "succeeded" and done.snapshot.result == FINAL, done


async def check_right_checkpoint(handle):
    point = await handle.node_checkpoint("right")
    assert point.plan_revision is None
    assert point.graph_state == {"notes": ["start", "right"], "total": 3}
    assert point.result_digests == {"right": digest({"notes": ["right"], "total": 3})}
    assert [(row.node_id, row.state) for row in point.transitions] == [("right", "completed")]
    return point


def test_local_graph_state_folds_completed_branches_once_after_reopen(tmp_path):
    async def run():
        calls, effects = [], []
        providers, tools = fixture(calls, effects)
        db = tmp_path / "state.sqlite"

        def host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(db), providers=providers, tools=tools), owned=True
            )

        async with host() as runtime:
            handle = await runtime.create_agent(integration_graph()).submit({}, command_id="first")
            item = await pause(handle, 10)
            ref = handle.ref
            assert (await handle.diagnostics()).workflow["nodes"]["right"]["state"] == "completed"
            point = await check_right_checkpoint(handle)
            assert all(
                "node_checkpoints" not in node["execution"]
                for node in runtime.engine.store.run(ref.run_id)["workflow"]["nodes"].values()
                if "execution" in node
            )
            assert effects == []
        async with host() as runtime:
            handle = await runtime.aattach(ref)
            assert await check_right_checkpoint(handle) == point
            await approve(runtime, handle, item, 10)
            assert await check_right_checkpoint(handle) == point
            assert (await handle.node_checkpoint("left")).graph_state == MERGED
        assert calls.count(("right", START)) == 1 and calls.count(("join", MERGED)) == 1
        assert len(effects) == 1

    asyncio.run(asyncio.wait_for(run(), 30))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_graph_state_recovers_original_selection_across_workers(tmp_path):
    async def run():
        from temporalio.client import Client

        calls, effects = [], []
        providers, tools = fixture(calls, effects)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        execution = r.TemporalRuntime(providers=providers, tools=tools)
        queue = "graph-state-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("graph-state", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as runtime:
                    handle = await runtime.create_agent(integration_graph()).submit(
                        {}, command_id="first"
                    )
                    item = await pause(handle, 20)
                    ref = handle.ref
                    async with asyncio.timeout(10):
                        while True:
                            info = await handle.diagnostics()
                            if any(
                                c["member"] == "right" and c["settled"]
                                for c in info.workflow["children"]
                            ):
                                break
                            await asyncio.sleep(0.05)
                    assert effects == []
                    point = await check_right_checkpoint(handle)
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as runtime:
                    handle = await runtime.aattach(ref)
                    assert await check_right_checkpoint(handle) == point
                    await approve(runtime, handle, item, 20)
                    assert await check_right_checkpoint(handle) == point
                    assert (await handle.node_checkpoint("left")).graph_state == MERGED
                    info = await handle.diagnostics()
                for workflow_id in [ref.run_id, *(c["run_id"] for c in info.workflow["children"])]:
                    history = await client.get_workflow_handle(workflow_id).fetch_history()
                    if workflow_id == ref.run_id:
                        (tmp_path / "static-node-checkpoints.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)
            assert calls.count(("right", START)) == 1 and calls.count(("join", MERGED)) == 1
            assert len(effects) == 1
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 75))
