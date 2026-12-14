"""Public DAG controls and single-node members keep original human input on recovery."""

import asyncio
import os
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, IdempotencyConflict, ValidationError

from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_workflow_node_sessions import host
from .test_workflow_human_input_node import PROMPT, components, question, respond


def definition(operations):
    original, tools = components(operations)
    ask, route = original.nodes
    return (
        r.DynamicWorkflowSpec(
            "warehouse-routing",
            {
                "ask": r.GraphWorkflowSpec.from_node(
                    ask,
                    name="ask-warehouse",
                    input_schema={"type": "string", "minLength": 1},
                ),
                "route": r.GraphWorkflowSpec.from_node(
                    r.GraphNode(
                        route.id, tool=route.tool, input=r.InputMap({"warehouse": r.ValueRef()})
                    )
                ),
            },
            plan_mode="dag",
            child_budget=4,
        ),
        tools,
    )


def patch():
    return r.DAGProposal(
        [
            r.DAGNode("step-0", "ask"),
            r.DAGNode(
                "confirmed-route",
                "route",
                depends_on=("step-0",),
                input=r.ValueRef("step-0"),
            ),
        ],
        output=r.InputMap({"destination": r.ValueRef("confirmed-route", ("route",))}),
    )


async def first(runtime, spec, *, session=None, wait_seconds=30, on_run=None):
    if session is None:
        parent = await runtime.submit(spec, PROMPT, command_id="submit", budget=12)
    else:
        parent = await session.submit(PROMPT, command_id="submit", budget=12)
    if on_run is not None:
        on_run(parent.ref.run_id)
    pending = await question(parent, wait_seconds=wait_seconds)
    if on_run is not None:
        on_run(pending["ref"]["run_id"])
    assert pending["ref"]["run_id"] != parent.ref.run_id
    original = await parent.plan_revision()
    assert original.revision == 0
    assert [node.node_id for node in original.nodes] == ["step-0", "step-1"]
    forged = r.AgentRun(runtime, replace(parent.ref, release_digest="0" * 64))
    with pytest.raises(DefinitionMismatch):
        await forged.patch_plan(patch(), command_id="foreign", expected_plan_revision=0)
    with pytest.raises(ValidationError):
        await parent.patch_plan(
            r.DAGProposal([r.DAGNode("replacement", "route")]),
            command_id="replace-live-question",
            expected_plan_revision=0,
        )
    receipt = await parent.patch_plan(patch(), command_id="edit-route", expected_plan_revision=0)
    assert receipt.apply_state == "applied" and receipt.outcome["plan_revision"] == 1
    assert await parent.pending() == [pending]
    with pytest.raises(ValidationError):
        await parent.patch_plan(patch(), command_id="stale-edit", expected_plan_revision=0)
    assert (await parent.plan_revision()).revision == 1
    return parent.ref, pending, receipt


async def finish(runtime, ref, pending, receipt, *, wait_seconds=30):
    parent = await runtime.aattach(ref)
    assert await parent.pending() == [pending]
    assert (
        await parent.patch_plan(patch(), command_id="edit-route", expected_plan_revision=0)
        == receipt
    )
    child = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
    await respond(child, pending)
    result = (await parent.wait(wait_timeout=wait_seconds, terminal_only=True)).snapshot
    assert result.state == "succeeded", (result.error, await parent.diagnostics())
    assert result.result == {"destination": "WEST"}
    assert (await parent.plan_revision()).revision == 1
    assert await parent.pending() == []
    assert (
        await parent.patch_plan(patch(), command_id="edit-route", expected_plan_revision=0)
        == receipt
    )
    with pytest.raises(IdempotencyConflict):
        await parent.patch_plan(patch(), command_id="edit-route", expected_plan_revision=1)


def test_single_node_definition_lowers_to_the_original_graph_and_exact_node_output():
    node = r.GraphNode("read", transform="identity", input_schema={"type": "string"})
    spec = r.GraphWorkflowSpec.from_node(node, version="2", input_schema={"type": "string"})
    assert (
        spec.to_dict()
        == r.GraphWorkflowSpec(
            "read", [node], version="2", input_schema={"type": "string"}, output=r.ValueRef("read")
        ).to_dict()
    )
    assert r.GraphWorkflowSpec.from_dict(spec.to_dict()).to_dict() == spec.to_dict()
    with pytest.raises(ValidationError):
        r.GraphWorkflowSpec.from_node("read")


def test_local_dynamic_human_input_survives_pending_node_patch_and_reconnect(tmp_path):
    operations = []
    spec, tools = definition(operations)

    def runtime():
        return r.Runtime(
            r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), providers={}, tools=tools),
            owned=True,
        )

    async def scenario():
        async with runtime() as client:
            ref, pending, receipt = await first(client, spec)
            assert operations == []
        async with runtime() as client:
            await finish(client, ref, pending, receipt)
            assert operations == ["west"]

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("backend", ["scoped", "session", "deployment"])
def test_temporal_dynamic_human_input_survives_pending_node_patch_and_worker_restart(
    tmp_path, backend
):
    operations = []
    spec, tools = definition(operations)
    wait_seconds = 55 if backend == "deployment" else 30

    async def scenario():
        options = {"providers": {}, "tools": tools, "enable_workflow_tools": True}
        if backend != "scoped":
            options.update(enable_sessions=True, enable_workflow_node_sessions=True)
        host_kind = "deployment" if backend == "deployment" else "ordinary"
        async with host(tmp_path, host_kind, options) as (client, engine, worker, system):

            def track(run_id):
                if system is not None:
                    system.targets.add(run_id)

            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = None
                if backend != "scoped":
                    from relf_agent.temporal_session_state import workflow_id

                    session = await runtime.open_session(spec, "warehouse", command_id="open")
                    track(workflow_id(session.ref.key))
                ref, pending, receipt = await first(
                    runtime, spec, session=session, wait_seconds=wait_seconds, on_run=track
                )
                assert operations == []
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                await finish(runtime, ref, pending, receipt, wait_seconds=wait_seconds)
                assert operations == ["west"]
                if session is not None:
                    attached_session = await runtime.aattach_session(session.ref)
                    await _eventually(
                        attached_session.status, lambda status: not status.busy, seconds=55
                    )
                if system is not None:
                    await system.count(0)
                for label, run_id in (
                    ("parent", ref.run_id),
                    ("question", pending["ref"]["run_id"]),
                ):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    await r.replay_temporal_history(history, namespace=client.namespace)
                    (tmp_path / f"{label}.json").write_text(history.to_json())

    asyncio.run(asyncio.wait_for(scenario(), 230 if backend == "deployment" else 100))
