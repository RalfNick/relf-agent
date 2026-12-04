"""A scoped Session carries the caller cutoff into its original child Run."""

import asyncio
import os
import time

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError
from relf_agent.session_types import SessionRef
from relf_agent.temporal_session_client import TemporalSessionClient
from relf_agent.temporal_session_state import TemporalSessionState, workflow_id

from .test_temporal_absolute_deadlines import ApprovalProvider, setup
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_session_client import Transport
from .test_temporal_sessions import session as original_state
from .test_temporal_workflow_node_sessions import host


@pytest.mark.parametrize("invalid", [True, "123", 0, float("nan"), float("inf")])
def test_bad_deadline_leaves_the_original_command_unreserved(invalid):
    async def scenario():
        _, execution = original_state()
        engine = Transport(execution.manifest)
        client = TemporalSessionClient(engine, "namespace-uuid")
        opened = await client.open(r.AgentSpec("a", "Answer"), "chat", command_id="open")
        ref = SessionRef.from_dict(opened.outcome["session_ref"])
        with pytest.raises(ValidationError, match="finite positive UTC epoch"):
            await client.submit(ref, "q", command_id="one", budget=32, deadline_at=invalid)
        assert "one" not in engine.registered
        turn = await client.submit(ref, "q", command_id="one", budget=32)
        assert turn.apply_state == "applied"

    asyncio.run(scenario())


def test_inline_deadline_field_requires_its_registered_update_and_stays_out_of_binding():
    state, _ = original_state()
    request = {
        "kind": "submit",
        "session_ref": state.ref.to_dict(),
        "scope": state.scope,
        "input": "task",
        "command_id": "legacy",
        "budget": 8,
        "deadline_at": 1,
    }
    with pytest.raises(ValidationError, match="dedicated Session deadline"):
        state.command(request)
    assert "legacy" not in state.receipts and state.active is None
    with pytest.raises(ValidationError, match="Session binding cannot import another Turn"):
        TemporalSessionState(
            {
                "scope": state.scope,
                "namespace_id": state.namespace_id,
                "session_id": "forged-session",
                "command_id": "open",
                **{**state.binding, "request": {**state.binding["request"], "deadline_at": 1}},
            }
        )


async def replay(sdk, tmp_path, entry, run):
    for role, identity in (("session", workflow_id(entry.ref.key)), ("turn", run.ref.run_id)):
        history = await sdk.get_workflow_handle(identity).fetch_history()
        await r.replay_temporal_history(history, namespace=sdk.namespace)
        (tmp_path / f"{role}.json").write_text(history.to_json())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("sequential", [False, True], ids=["agent", "sequence"])
def test_past_turn_deadline_cannot_dispatch_and_retries_keep_original_receipt(tmp_path, sequential):
    async def scenario():
        spec, provider, tools, operations = setup()
        definition = (
            r.WorkflowSpec("sequence", [spec, r.AgentSpec("done", "Finish")])
            if sequential
            else spec
        )
        options = {"providers": {"default": provider}, "tools": tools, "enable_sessions": True}
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                entry = await runtime.open_session(definition, "chat", command_id="open")
                cutoff = time.time() - 1
                run = await entry.submit("late", command_id="one", deadline_at=cutoff)
                done = (await run.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
                assert provider.calls == 0 and operations == []
                await _eventually(entry.status, lambda status: not status.busy, seconds=15)
                duplicate = await entry.submit("late", command_id="one", deadline_at=cutoff)
                assert duplicate.turn == run.turn and duplicate.receipt == run.receipt
                with pytest.raises(IdempotencyConflict):
                    await entry.submit("late", command_id="one", deadline_at=cutoff - 1)
                with pytest.raises(IdempotencyConflict):
                    await entry.submit("late", command_id="one")
                assert await entry.turns() == [run.turn]
                await replay(sdk, tmp_path, entry, run)

    asyncio.run(asyncio.wait_for(scenario(), 60))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_deadline_turn_keeps_approval_identity_across_worker_gap(tmp_path):
    async def scenario():
        spec, provider, tools, operations = setup()
        options = {"providers": {"default": provider}, "tools": tools, "enable_sessions": True}
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                entry = await runtime.open_session(spec, "chat", command_id="open")
                cutoff = time.time() + 6
                run = await entry.submit("approve this", command_id="one", deadline_at=cutoff)
                observed = await run.wait_for_control(wait_timeout=5)
                assert observed.wait_reason == "control_available" and (await entry.status()).busy
                (target,) = observed.controls
                with pytest.raises(r.SessionBusy) as denied:
                    await entry.submit("later", command_id="busy", deadline_at=cutoff + 10)
                busy = denied.value.receipt
            await asyncio.sleep(max(0, cutoff - time.time()) + 0.05)
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                reopened = await runtime.aattach_session(entry.ref)
                attached = await reopened.submit(
                    "approve this", command_id="one", deadline_at=cutoff
                )
                assert attached.ref == run.ref and attached.receipt == run.receipt
                approved = await attached.approve(
                    target["action_id"], target["digest"], command_id="late"
                )
                assert approved.outcome["reason"] == "target_closed"
                assert approved == await attached.approve(
                    target["action_id"], target["digest"], command_id="late"
                )
                done = (await attached.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert done.error == {"code": "deadline_exceeded"} and operations == []
                assert provider.calls == 1
                await _eventually(reopened.status, lambda status: not status.busy, seconds=15)
                with pytest.raises(r.SessionBusy) as denied:
                    await reopened.submit("later", command_id="busy", deadline_at=cutoff + 10)
                assert denied.value.receipt == busy
                deadline_events = [
                    event for event in await attached.events() if event.kind == "deadline_exceeded"
                ]
                assert (
                    len(deadline_events) == 1 and deadline_events[0].data["deadline_at"] == cutoff
                )
                await replay(sdk, tmp_path, reopened, attached)

    asyncio.run(asyncio.wait_for(scenario(), 75))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_expired_session_stays_busy_until_the_original_activity_quiesces(tmp_path):
    async def scenario():
        started, release, ended = asyncio.Event(), asyncio.Event(), asyncio.Event()

        class DelayedProvider(ApprovalProvider):
            identity = {"kind": "session-cutoff-delayed-model", "version": "1"}

            async def complete(self, messages, tools):
                started.set()
                try:
                    await release.wait()
                    return r.ModelResponse(output="after deadline")
                finally:
                    ended.set()

        options = {
            "providers": {"default": DelayedProvider()},
            "tools": r.ToolRegistry(),
            "enable_sessions": True,
        }
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                entry = await runtime.open_session(
                    r.AgentSpec("a", "Answer"), "chat", command_id="open"
                )
                cutoff = time.time() + 3.5
                run = await entry.submit("long task", command_id="one", deadline_at=cutoff)
                try:
                    await asyncio.wait_for(started.wait(), 3)
                    await _eventually(
                        run.status, lambda status: status.state == "cancelled", seconds=15
                    )
                    assert (await entry.status()).busy and not ended.is_set()
                    with pytest.raises(r.SessionBusy) as refused:
                        await entry.submit("too early", command_id="busy")
                    assert refused.value.run_ref == run.ref
                finally:
                    release.set()
                done = (await run.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.result is None and ended.is_set()
                await _eventually(entry.status, lambda status: not status.busy, seconds=15)
                assert await entry.turns() == [run.turn]
                await replay(sdk, tmp_path, entry, run)

    asyncio.run(asyncio.wait_for(scenario(), 70))


def test_deadline_image_turn_keeps_original_image_and_deadline_as_request_identity():
    from relf_agent.temporal_absolute_deadlines import TURN_COMMAND

    from .test_vision_inputs import TEXT, image

    state, _ = original_state()
    command = {
        "kind": TURN_COMMAND,
        "scope": state.scope,
        "command_id": "image",
        "session_ref": state.ref.to_dict(),
        "budget": 12,
        "input": TEXT,
        "vision_images": [image().to_dict()],
        "deadline_at": 12,
    }
    receipt = state.command(command)
    assert state.active["request"]["deadline_at"] == 12
    assert state.active["request"]["vision_images"] == command["vision_images"]
    assert state.command(command) == receipt and receipt["kind"] == "session_submit"
    with pytest.raises(IdempotencyConflict):
        state.command({**command, "deadline_at": 13})


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_successful_deadline_turn_sees_accepted_conversation_only(tmp_path):
    async def scenario():
        messages_seen = []

        class Provider:
            identity = {"kind": "absolute-turn-history", "version": "1"}

            async def complete(self, messages, tools):
                messages_seen.append(messages)
                return r.ModelResponse(output=f"result {len(messages_seen)}")

        options = {
            "providers": {"default": Provider()},
            "tools": r.ToolRegistry(),
            "enable_sessions": True,
        }
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                entry = await runtime.open_session(
                    r.AgentSpec("a", "Answer"), "chat", command_id="open"
                )
                first = await entry.run(
                    "accepted conversation", command_id="first", wait_timeout=15
                )
                assert first.snapshot.result == "result 1"
                await _eventually(entry.status, lambda status: not status.busy, seconds=15)
                expired = await entry.run(
                    "expired conversation",
                    command_id="expired",
                    deadline_at=time.time() - 1,
                    wait_timeout=15,
                )
                assert expired.snapshot.error == {"code": "deadline_exceeded"}
                await _eventually(entry.status, lambda status: not status.busy, seconds=15)
                cutoff = time.time() + 30
                third = await entry.run(
                    "continue", command_id="third", deadline_at=cutoff, wait_timeout=15
                )
                assert third.snapshot.result == "result 2"
                await _eventually(entry.status, lambda status: not status.busy, seconds=15)
                assert len(messages_seen) == 2
                native = r.types.canonical(messages_seen[1])
                assert "accepted conversation" in native and "result 1" in native
                assert "expired conversation" not in native
                turns = await entry.turns()
                assert [turn.turn_seq for turn in turns] == [1, 2, 3]
                await replay(sdk, tmp_path, entry, await runtime.aattach(turns[-1].run))

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_worker_without_deadline_registration_refuses_update_before_admission(monkeypatch):
    from types import SimpleNamespace

    from temporalio.exceptions import ApplicationError

    from relf_agent import temporal_session_workflow

    state, _ = original_state()
    workflow = SimpleNamespace(state=state)
    monkeypatch.setattr(temporal_session_workflow, "DEADLINE_WORKER_SDK_READY", False)
    with pytest.raises(ApplicationError, match="registered scoped Session Worker"):
        temporal_session_workflow.TemporalSessionWorkflow.validate_submit_deadline(workflow, {})
    assert state.active is None
