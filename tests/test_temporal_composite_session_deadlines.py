"""Scoped composite Session deadlines preserve admission and descendant settlement."""

import asyncio
import os
import time
from dataclasses import asdict

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError
from relf_agent.temporal_absolute_deadlines import TURN_COMMAND
from relf_agent.temporal_session_state import TemporalSessionState, workflow_id
from relf_agent.types import submission_request

from .test_temporal_absolute_deadlines import setup
from .test_temporal_composite_deadlines import definitions
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_workflow_node_sessions import host


def deadline_payload(ref, *, command, cutoff, value=None, budget=32):
    return {
        "kind": TURN_COMMAND,
        "scope": {"workspace": ref.key.workspace, "principal": ref.key.principal},
        "command_id": command,
        "session_ref": ref.to_dict(),
        "input": value,
        "budget": budget,
        "deadline_at": cutoff,
    }


def test_original_update_refuses_composites_and_new_admission_preserves_wire_identity():
    spec, provider, tools, _ = setup()
    runtime = r.TemporalRuntime(providers={"default": provider}, tools=tools, enable_sessions=True)
    graph = definitions(spec)["graph"]
    state = TemporalSessionState(
        {
            "scope": asdict(r.Scope()),
            "namespace_id": "namespace-uuid",
            "session_namespace": None,
            "session_id": "chat",
            "command_id": "open",
            "request": submission_request(graph, None),
            "manifest": runtime.orchestration_release,
            "task_queue": "queue",
            "activity_timeout": 10,
        }
    )
    request = deadline_payload(state.ref, command="command", cutoff=30)
    with pytest.raises(ValidationError):
        state.command(request)
    assert state.active is None and state.records == []
    receipt = state.command(request, composite_deadline=True)
    assert receipt["kind"] == "session_submit" and receipt["apply_state"] == "applied"
    assert state.active["request"]["deadline_at"] == 30
    assert state.active["request"]["session_turn"]["coordinator_id"] == workflow_id(state.key)
    assert state.command(request, composite_deadline=True) == receipt
    with pytest.raises(IdempotencyConflict):
        state.command({**request, "deadline_at": 31}, composite_deadline=True)


async def save_history(sdk, tmp_path, name, identity):
    history = await sdk.get_workflow_handle(identity).fetch_history()
    await r.replay_temporal_history(history, namespace=sdk.namespace)
    (tmp_path / f"{name}.json").write_text(history.to_json())
    return history


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("kind", ["graph", "team", "dynamic"])
def test_expired_composite_session_turn_keeps_receipt_and_dispatches_no_children(tmp_path, kind):
    async def scenario():
        spec, provider, tools, effects = setup()
        definition = definitions(spec)[kind]
        options = {"providers": {"default": provider}, "tools": tools, "enable_sessions": True}
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.open_session(definition, "chat", command_id="open")
                cutoff = time.time() - 1
                run = await session.submit({}, command_id="turn", deadline_at=cutoff)
                done = (await run.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
                await _eventually(session.status, lambda value: not value.busy, seconds=15)
                assert (await run.diagnostics()).workflow["children"] == []
                assert provider.calls == 0 and effects == []
                assert await session.turns() == [run.turn]
                replay = await session.submit({}, command_id="turn", deadline_at=cutoff)
                assert (replay.ref, replay.receipt, replay.turn) == (run.ref, run.receipt, run.turn)
                with pytest.raises(IdempotencyConflict):
                    await session.submit({}, command_id="turn")
                history = await save_history(sdk, tmp_path, "turn", run.ref.run_id)
                first = history.events[0].workflow_execution_started_event_attributes
                assert first.workflow_type.name == "ralf.temporal.deadline-parent.v1"
                assert first.parent_workflow_execution.workflow_id == workflow_id(session.ref.key)
                await save_history(sdk, tmp_path, "session", workflow_id(session.ref.key))

    asyncio.run(asyncio.wait_for(scenario(), 60))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_legacy_deadline_update_rejection_replays_and_native_receipt_survives_v2(tmp_path):
    from temporalio.client import WorkflowUpdateFailedError

    async def scenario():
        spec, provider, tools, effects = setup()
        options = {"providers": {"default": provider}, "tools": tools, "enable_sessions": True}
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                cutoff = time.time() - 1
                graph = await runtime.open_session(
                    definitions(spec)["graph"], "graph", command_id="open-graph"
                )
                graph_handle = sdk.get_workflow_handle(workflow_id(graph.ref.key))
                with pytest.raises(WorkflowUpdateFailedError) as rejected:
                    await graph_handle.execute_update(
                        "submit_deadline",
                        deadline_payload(
                            graph.ref, command="legacy-graph", cutoff=cutoff, value={}
                        ),
                    )
                assert rejected.value.cause.type == "validation_error"
                assert await graph.turns() == []
                await save_history(sdk, tmp_path, "legacy-refusal", workflow_id(graph.ref.key))
                native = await runtime.open_session(spec, "native", command_id="open-native")
                native_handle = sdk.get_workflow_handle(workflow_id(native.ref.key))
                original = await native_handle.execute_update(
                    "submit_deadline",
                    deadline_payload(native.ref, command="old-native", cutoff=cutoff, value="q"),
                )
                run = await native.submit("q", command_id="old-native", deadline_at=cutoff)
                assert asdict(run.receipt) == original and await native.turns() == [run.turn]
                await _eventually(native.status, lambda value: not value.busy, seconds=15)
                assert provider.calls == 0 and effects == []
                await save_history(sdk, tmp_path, "native-v1-v2", workflow_id(native.ref.key))
                await save_history(sdk, tmp_path, "native-run", run.ref.run_id)

    asyncio.run(asyncio.wait_for(scenario(), 70))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_nested_session_deadline_holds_original_turn_until_tool_returns(tmp_path):
    async def scenario():
        started, release, ended = asyncio.Event(), asyncio.Event(), asyncio.Event()
        invocations = []
        tools = r.ToolRegistry()

        @tools.tool(effect="read_only")
        async def read() -> str:
            """Read one original value."""
            invocations.append("started")
            started.set()
            try:
                await release.wait()
                return "done"
            finally:
                ended.set()

        graph = r.GraphWorkflowSpec(
            "graph",
            [r.GraphNode("read", tool="read", input=r.InputMap({}))],
            output=r.ValueRef("read"),
        )
        team = r.TeamSpec("team", {"graph": graph}, child_budget=4)
        definition = r.DynamicWorkflowSpec(
            "plan", {"review": team}, plan_mode="dag", child_budget=8
        )
        options = {
            "providers": {},
            "tools": tools,
            "enable_sessions": True,
            "enable_workflow_tools": True,
            "enable_workflow_node_sessions": True,
        }
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.open_session(definition, "chat", command_id="open")
                cutoff = time.time() + 9
                run = await session.submit({}, command_id="wait", deadline_at=cutoff)
                try:
                    await asyncio.wait_for(started.wait(), 8)
                    info = await _eventually(
                        run.diagnostics,
                        lambda value: value.snapshot.state == "cancelled",
                        seconds=16,
                    )
                    assert info.snapshot.error == {"code": "deadline_exceeded"}
                    assert info.budget["reserved"] > 0 and (await session.status()).busy
                    assert not ended.is_set()
                    with pytest.raises(r.SessionBusy) as busy:
                        await session.submit({}, command_id="too-early", deadline_at=cutoff + 90)
                    assert busy.value.run_ref == run.ref
                finally:
                    release.set()
                await _eventually(session.status, lambda value: not value.busy, seconds=30)
                assert ended.is_set() and invocations == ["started"]
                proof = await engine._view(run.ref.run_id, "session_proof")
                assert proof["request"]["session_history"] == []
                assert (await run.diagnostics()).budget["reserved"] == 0
                for index, original in enumerate(proof["workflow"]["children"]):
                    assert original["request"]["session_observer"] == {
                        "coordinator_id": workflow_id(session.ref.key)
                    }
                    await save_history(sdk, tmp_path, f"child-{index}", original["run_id"])
                await save_history(sdk, tmp_path, "turn", run.ref.run_id)
                await save_history(sdk, tmp_path, "session", workflow_id(session.ref.key))

    asyncio.run(asyncio.wait_for(scenario(), 85))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_composite_session_deadline_preserves_external_root_and_member_receipts(tmp_path):
    from .test_temporal_workflow_node_external_sessions import Provider, external

    async def scenario():
        store, provider = r.SQLiteMemory(tmp_path / "conversation.sqlite"), Provider()
        options = {
            "providers": {"default": provider},
            "tools": r.ToolRegistry(),
            **external(store),
            "enable_workflow_node_sessions": False,
        }
        graph = r.GraphWorkflowSpec(
            "graph",
            [r.GraphNode("report", agent=r.AgentSpec("report", "Report the result."))],
            output=r.ValueRef("report"),
        )
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.open_session(graph, "chat", command_id="open")
                run = await session.submit(
                    "first", command_id="write", deadline_at=time.time() + 45
                )
                done = (await run.wait(wait_timeout=30, terminal_only=True)).snapshot
                assert done.state == "succeeded" and done.result == "verified-1"
                await _eventually(session.status, lambda view: not view.busy, seconds=20)
                root = store.read(engine.scope, session.ref.key.storage_key)
                assert root == (
                    1,
                    [{"role": "assistant", "task": "first", "content": "verified-1"}],
                )
                (child,) = (await run.diagnostics()).workflow["children"]
                stages = await engine.session_stages(child["run_id"])
                member_address = stages[0]["intent"]["address"]
                assert member_address != session.ref.key.storage_key
                member = store.read(engine.scope, member_address)
                assert member[0] == 1
                await save_history(sdk, tmp_path, "external-member", child["run_id"])
                await save_history(sdk, tmp_path, "external-root", run.ref.run_id)

                late = await session.submit("late", command_id="late", deadline_at=time.time() - 1)
                late_done = (await late.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert late_done.error == {"code": "deadline_exceeded"}
                await _eventually(session.status, lambda view: not view.busy, seconds=15)
                assert len(provider.calls) == 1
                assert store.read(engine.scope, member_address) == member
                assert store.read(engine.scope, session.ref.key.storage_key) == root
                await save_history(sdk, tmp_path, "external-late-run", late.ref.run_id)
                await save_history(sdk, tmp_path, "external-session", workflow_id(session.ref.key))

    asyncio.run(asyncio.wait_for(scenario(), 90))
