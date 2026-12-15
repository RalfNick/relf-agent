"""A composite absolute deadline belongs to the original parent and descendants."""

import asyncio
import os
import time

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict
from relf_agent.temporal_absolute_deadlines import validate
from relf_agent.types import submission_request

from .test_temporal_absolute_deadlines import setup
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_workflow_node_sessions import host


def definitions(spec):
    return {
        "graph": r.GraphWorkflowSpec("graph", [r.GraphNode("node", agent=spec)]),
        "team": r.TeamSpec("team", {"worker": spec}),
        "dynamic": r.DynamicWorkflowSpec("plan", {"worker": spec}, plan_mode="dag"),
    }


def test_scoped_graph_requests_accept_an_absolute_deadline():
    graph = definitions(r.AgentSpec("node", "Answer"))["graph"]
    runtime = r.TemporalRuntime(providers={"default": setup()[1]}, tools=r.ToolRegistry())
    validate({**submission_request(graph, {}), "deadline_at": 1}, runtime.orchestration_release)


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("kind", ["graph", "team", "dynamic"])
def test_expired_composite_dispatches_no_children(tmp_path, kind):
    async def scenario():
        spec, provider, tools, effects = setup()
        definition = definitions(spec)[kind]
        cutoff = time.time() - 1
        options = {"providers": {"default": provider}, "tools": tools}
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                agent = runtime.create_agent(definition)
                run = await agent.submit({}, command_id="original", deadline_at=cutoff)
                result = (await run.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert result.state == "cancelled" and result.error == {"code": "deadline_exceeded"}
                assert (await run.diagnostics()).workflow["children"] == []
                assert not effects and provider.calls == 0
                assert (
                    await agent.submit({}, command_id="original", deadline_at=cutoff)
                ).receipt == run.receipt
                with pytest.raises(IdempotencyConflict):
                    await agent.submit({}, command_id="original")
                history = await sdk.get_workflow_handle(run.ref.run_id).fetch_history()
                await r.replay_temporal_history(history, namespace=sdk.namespace)
                (tmp_path / "root.json").write_text(history.to_json())

    asyncio.run(asyncio.wait_for(scenario(), 60))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_nested_dag_tool_keeps_deadline_and_effect_fence_across_worker_gap(tmp_path):
    async def scenario():
        effects = []
        tools = r.ToolRegistry()

        @tools.tool(effect="read_only", requires_approval=True)
        async def lookup() -> str:
            """Read the approved original lookup."""
            effects.append("dispatched")
            return "done"

        graph = r.GraphWorkflowSpec(
            "node-graph", [r.GraphNode("read", tool="lookup", input=r.InputMap({}))]
        )
        team = r.TeamSpec("review", {"graph": graph}, child_budget=4)
        definition = r.DynamicWorkflowSpec(
            "plan", {"review": team}, plan_mode="dag", child_budget=8
        )
        options = {"providers": {}, "tools": tools, "enable_workflow_tools": True}
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                cutoff = time.time() + 10
                run = await runtime.create_agent(definition).submit(
                    {}, command_id="parent", deadline_at=cutoff
                )
                pending = await run.wait_for_control(wait_timeout=9)
                assert pending.wait_reason == "control_available", pending
                (target,) = pending.controls
                owner_ref = r.RunRef.from_dict(target["ref"])
                assert not effects and owner_ref.run_id != run.ref.run_id
            await asyncio.sleep(max(0, cutoff - time.time()) + 0.05)
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                root, owner = await runtime.aattach(run.ref), await runtime.aattach(owner_ref)
                reply = await owner.approve(
                    target["action_id"], target["digest"], command_id="late"
                )
                assert reply.outcome["reason"] == "target_closed"
                assert not effects
                for original in (root, owner):
                    terminal = (await original.wait(wait_timeout=15, terminal_only=True)).snapshot
                    assert terminal.state == "cancelled" and terminal.error == {
                        "code": "deadline_exceeded"
                    }
                    adopted = [
                        e.data["deadline_at"]
                        for e in await original.events()
                        if e.kind == "deadline_exceeded"
                    ]
                    assert adopted == [cutoff]
                info = await _eventually(
                    root.diagnostics, lambda value: value.workflow["quiescent"], seconds=20
                )
                assert info.budget["reserved"] == info.budget["unknown"] == 0
                assert (
                    await runtime.create_agent(definition).submit(
                        {}, command_id="parent", deadline_at=cutoff
                    )
                ).receipt == run.receipt
                todo, seen = [root.ref.run_id], set()
                while todo:
                    run_id = todo.pop()
                    assert run_id not in seen
                    seen.add(run_id)
                    history = await sdk.get_workflow_handle(run_id).fetch_history()
                    started = history.events[0].workflow_execution_started_event_attributes
                    (accepted,) = await sdk.data_converter.decode(started.input.payloads)
                    request = accepted["request"]
                    assert started.workflow_type.name == (
                        "ralf.temporal.deadline-child.v1"
                        if run_id == owner_ref.run_id
                        else "ralf.temporal.deadline-parent.v1"
                    )
                    assert request["deadline_at"] == cutoff
                    if run_id != root.ref.run_id:
                        origin = started.parent_workflow_execution
                        assert request["deadline_parent"] == {
                            "run_id": origin.workflow_id,
                            "execution_epoch": origin.run_id,
                        }
                    await r.replay_temporal_history(history, namespace=sdk.namespace)
                    (tmp_path / f"history-{len(seen)}.json").write_text(history.to_json())
                    info = await engine.diagnostics(run_id)
                    todo.extend(call["run_id"] for call in info.workflow.get("children", []))
                assert len(seen) == 4

    asyncio.run(asyncio.wait_for(scenario(), 80))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_parent_budget_waits_for_real_child_end_and_next_graph_can_complete(tmp_path):
    async def scenario():
        started, release, ended = asyncio.Event(), asyncio.Event(), asyncio.Event()
        invocations = []
        tools = r.ToolRegistry()

        @tools.tool(effect="read_only")
        async def read() -> str:
            """Return one verified reading."""
            invocations.append("started")
            started.set()
            try:
                await release.wait()
                return "done"
            finally:
                ended.set()

        definition = r.GraphWorkflowSpec(
            "graph", [r.GraphNode("read", tool="read")], output=r.ValueRef("read")
        )
        options = {"providers": {}, "tools": tools, "enable_workflow_tools": True}
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                agent = runtime.create_agent(definition)
                run = await agent.submit({}, command_id="expire", deadline_at=time.time() + 5)
                try:
                    await asyncio.wait_for(started.wait(), 4)
                    info = await _eventually(
                        run.diagnostics, lambda data: data.snapshot.state == "cancelled", seconds=15
                    )
                    assert info.snapshot.error == {"code": "deadline_exceeded"}
                    assert not info.workflow["quiescent"] and info.budget["reserved"] > 0
                    assert invocations == ["started"] and not ended.is_set()
                finally:
                    release.set()
                info = await _eventually(
                    run.diagnostics, lambda data: data.workflow["quiescent"], seconds=20
                )
                assert info.budget["reserved"] == info.budget["unknown"] == 0
                assert ended.is_set() and invocations == ["started"]
                ordinary = await agent.submit({}, command_id="fast", deadline_at=time.time() + 30)
                result = (await ordinary.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert result.state == "succeeded" and result.result == "done"
                assert invocations == ["started", "started"]
                for name, original in (("cancelled", run), ("succeeded", ordinary)):
                    history = await sdk.get_workflow_handle(original.ref.run_id).fetch_history()
                    await r.replay_temporal_history(history, namespace=sdk.namespace)
                    (tmp_path / f"{name}.json").write_text(history.to_json())

    asyncio.run(asyncio.wait_for(scenario(), 70))


def test_parent_with_earlier_host_policy_projects_effective_absolute_cutoff():
    from relf_agent.temporal_absolute_deadline_workflow import DeadlineParentState

    definition = definitions(r.AgentSpec("node", "Answer"))["graph"]
    runtime = r.TemporalRuntime(
        providers={"default": setup()[1]},
        tools=r.ToolRegistry(),
        execution_policy=r.TemporalExecutionPolicy(run_timeout_seconds=3),
    )
    request = {**submission_request(definition, {}), "deadline_at": 60}
    state = DeadlineParentState(
        "parent",
        {"workspace": "default", "principal": "local-owner"},
        "parent-command",
        request,
        runtime.orchestration_release,
        "original-epoch",
        0,
        clock=lambda: 10,
    )
    (child,) = state.next_calls()
    assert child["request"]["deadline_at"] == 13
    assert child["request"]["deadline_parent"] == {
        "run_id": "parent",
        "execution_epoch": "original-epoch",
    }
