import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_graph_quorum import Provider, graph
from .test_graph_shared_state import fixture


def proposal(minimum=1, *, patched=False, alternate=False):
    return r.DAGProposal(
        [
            r.DAGNode("source-a", "slow"),
            r.DAGNode("source-b", "fast"),
            r.DAGNode("source-c", "fast", depends_on=("combine",))
            if not alternate
            else r.DAGNode("source-c", "fast"),
            r.DAGNode(
                "combine",
                "join",
                depends_on=("source-a", "source-b", "source-c")
                if alternate
                else ("source-a", "source-b"),
                input=r.ValueRef("$join"),
                min_successes=minimum,
            ),
        ],
        output=r.InputMap({"summary": r.ValueRef("combine")}) if patched else r.ValueRef("combine"),
    )


class Planner:
    identity = {"kind": "quorum-planner", "version": "1"}

    def __init__(self, minimum=1):
        self.minimum = minimum

    async def plan(self, request, caller):
        return proposal(self.minimum)


def test_dag_quorum_wire_and_model_schema_are_opt_in():
    item = proposal()
    assert r.DAGProposal.from_dict(item.to_dict()).to_dict() == item.to_dict()
    with pytest.raises(ValidationError, match="concurrency|Concurrency"):
        item.graph()
    assert (
        r.StaticWorkflowCompiler()
        .compile(item.graph(max_concurrency=2))
        .to_dict()["schema_version"]
        == 5
    )
    default = r.ModelDAGPlanner().agent.output_schema["oneOf"][0]
    opted_in = r.ModelDAGPlanner(success_quorum=True).agent.output_schema["oneOf"][0]
    assert "min_successes" not in default["properties"]["nodes"]["items"]["properties"]
    assert opted_in["properties"]["nodes"]["items"]["properties"]["min_successes"]["minimum"] == 1


def test_dag_patch_cannot_reclassify_dispatched_alternatives():
    original = proposal()
    changes = proposal(alternate=True)
    with pytest.raises(ValidationError, match="dispatched alternatives"):
        changes.validate_quorum_patch(original.to_dict(), {"source-c"})
    changes.validate_quorum_patch(original.to_dict(), {"source-a", "source-b"})
    with pytest.raises(ValidationError, match="quorum mode"):
        r.DAGProposal([r.DAGNode("source-a", "slow")]).validate_quorum_patch(
            original.to_dict(), set()
        )


def definition(*, tools=(), member=None, concurrency=2):
    members = {node.id: node.agent for node in graph(tools=tools).nodes}
    if member is not None:
        members["slow"] = member
    return r.DynamicWorkflowSpec(
        "quorum-dag",
        members,
        planner="quorum-planner",
        plan_mode="dag",
        max_concurrency=concurrency,
        max_steps=8,
    )


@pytest.mark.parametrize(
    ("outcome", "nested"),
    [("success", False), ("failed", False), ("unknown", False), ("unknown", True)],
)
def test_local_dag_quorum_starts_successor_while_original_child_owns_slot(
    tmp_path, outcome, nested
):
    async def run():
        slow, joined = asyncio.Event(), asyncio.Event()
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "dag.sqlite"),
            providers={
                name: Provider(name, slow, joined, outcome=outcome)
                for name in ("slow", "fast", "join")
            },
            tools=r.ToolRegistry(),
            planners={"quorum-planner": Planner()},
        )
        member = (
            r.TeamSpec("nested-source", {"leaf": graph().nodes[0].agent}, child_budget=2)
            if nested
            else None
        )
        async with r.Runtime(engine, owned=True) as host:
            try:
                handle = await host.create_agent(definition(member=member)).submit(
                    {}, command_id="first"
                )
                await asyncio.wait_for(joined.wait(), 4)
                info = await handle.diagnostics()
                assert info.workflow["dag"]["nodes"]["combine"]["joined"] == ["source-b"]
                assert not next(c for c in info.workflow["children"] if c["member"] == "slow")[
                    "settled"
                ]
            finally:
                slow.set()
            done = (await handle.wait(wait_timeout=5)).snapshot
            if outcome == "unknown":
                assert done.state == "waiting_reconciliation"
                assert (await handle.diagnostics()).budget["held"] > 0
            else:
                assert (done.state, done.result) == ("succeeded", {"source-b": "fast"})

    asyncio.run(asyncio.wait_for(run(), 15))


def test_local_dynamic_quorum_rejects_nested_write_before_dispatch(tmp_path):
    tools = r.ToolRegistry()
    effects = []

    @tools.tool(effect="idempotent_write")
    def publish():
        effects.append("publish")
        return True

    nested = r.GraphWorkflowSpec("nested", [r.GraphNode("publish", tool="publish")])

    async def run():
        signal = asyncio.Event()
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "writes.sqlite"),
            providers={name: Provider(name, signal, signal) for name in ("slow", "fast", "join")},
            tools=tools,
            planners={"quorum-planner": Planner()},
        )
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(definition(member=nested)).submit(
                {}, command_id="first"
            )
            done = (await handle.wait(wait_timeout=5)).snapshot
            assert done.state == "failed" and done.error["code"] == "validation_error", done
            assert not (await handle.diagnostics()).workflow["children"]
            assert not effects

    asyncio.run(asyncio.wait_for(run(), 10))


class ApprovalProvider(Provider):
    async def complete(self, messages, tools):
        if self.name != "slow":
            return await super().complete(messages, tools)
        if not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=[r.ToolCall("confirm", {}, "review")])
        return r.ModelResponse()


async def check_patch(engine, handle, *, async_engine):
    async def patch(value, command_id):
        receipt = engine.patch_plan(
            handle.ref.run_id, value, expected_plan_revision=0, command_id=command_id
        )
        return await receipt if async_engine else receipt

    with pytest.raises(ValidationError):
        await patch(proposal(alternate=True), "change-join")
    return await patch(proposal(patched=True), "patch")


@pytest.mark.parametrize("cancel", [False, True])
def test_local_dynamic_quorum_retains_original_admission_after_reopen(tmp_path, cancel):
    async def run():
        effects, joined = [], asyncio.Event()
        _, tools = fixture([], effects)
        providers = {
            name: ApprovalProvider(name, joined, joined) for name in ("slow", "fast", "join")
        }

        def open_engine():
            return r.LocalEngine(
                r.SQLiteStore(tmp_path / "reopen.sqlite"),
                providers=providers,
                tools=tools,
                planners={"quorum-planner": Planner()},
            )

        engine = open_engine()
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(definition(tools=("confirm",))).submit(
                {}, command_id="first"
            )
            ref = handle.ref
            assert (await handle.wait(wait_timeout=5)).snapshot.state == "waiting_approval"
            (item,) = await handle.pending()
            assert joined.is_set() and not effects
            receipt = await check_patch(engine, handle, async_engine=False)
            assert receipt.outcome["plan_revision"] == 1

        async with r.Runtime(open_engine(), owned=True) as host:
            handle = await host.aattach(ref)
            assert await handle.pending() == [item]
            if cancel:
                await handle.cancel(command_id="cancel-parent")
            else:
                owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
                first = await owner.approve(item["action_id"], item["digest"], command_id="approve")
                assert (
                    await owner.approve(item["action_id"], item["digest"], command_id="approve")
                    == first
                )
            done = (await handle.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert (done.state, done.result) == (
                ("cancelled", None) if cancel else ("succeeded", {"summary": {"source-b": "fast"}})
            )
            info = await handle.diagnostics()
            assert info.workflow["dag"]["nodes"]["combine"]["joined"] == ["source-b"]
            assert len(info.workflow["children"]) == 4 and len(effects) == int(not cancel)

    asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize(("minimum", "cancel"), [(1, False), (2, False), (1, True)])
def test_temporal_dynamic_quorum_retains_original_admission_across_patch_and_replay(
    minimum, cancel
):
    async def run():
        from temporalio.client import Client

        effects, joined = [], asyncio.Event()
        _, tools = fixture([], effects)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        execution = r.TemporalRuntime(
            providers={
                name: ApprovalProvider(name, joined, joined) for name in ("slow", "fast", "join")
            },
            tools=tools,
            planners={"quorum-planner": Planner(minimum)},
        )
        queue = "dynamic-quorum-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("dynamic-quorum", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(definition(tools=("confirm",))).submit(
                        {}, command_id="first"
                    )
                    ref = handle.ref
                    assert (await handle.wait(wait_timeout=20)).snapshot.state == "waiting_approval"
                    (item,) = await handle.pending()
                    if minimum == 1:
                        await asyncio.wait_for(joined.wait(), 15)
                        receipt = await check_patch(engine, handle, async_engine=True)
                        assert receipt.outcome["plan_revision"] == 1
                    else:
                        assert not joined.is_set()
                    assert not effects
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    assert await handle.pending() == [item]
                    if cancel:
                        await handle.cancel(command_id="cancel-parent")
                    else:
                        owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
                        await owner.approve(item["action_id"], item["digest"], command_id="approve")
                    done = (await handle.wait(wait_timeout=25, terminal_only=True)).snapshot
                    info = await handle.diagnostics()
                    if cancel:
                        assert (done.state, done.result) == ("cancelled", None), done
                        assert info.workflow["dag"]["nodes"]["combine"]["joined"] == ["source-b"]
                    elif minimum == 1:
                        assert (done.state, done.result) == (
                            "succeeded",
                            {"summary": {"source-b": "fast"}},
                        ), done
                        assert info.workflow["dag"]["nodes"]["combine"]["joined"] == ["source-b"]
                    else:
                        assert done.state == "failed" and not joined.is_set(), done
                    assert len(effects) == int(not cancel)
                for run_id in [
                    ref.run_id,
                    *(child["run_id"] for child in info.workflow["children"]),
                ]:
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 90))
