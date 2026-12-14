"""Session Turn deadlines belong to the original Run and its command."""

import asyncio
import time
from types import SimpleNamespace

import pytest

import relf_agent as r
from relf_agent import local_deadlines
from relf_agent.errors import IdempotencyConflict, ValidationError
from relf_agent.governance import DeploymentAdmissionPolicy, LocalExecutionPolicy

from .helpers import ScriptedProvider, tool_response
from .test_agent_runtime import engine
from .test_local_deadlines import eventually, write_tools
from .test_remote_session_recovery import settled
from .test_remote_session_turns import definition as remote_definition
from .test_remote_session_turns import setup as remote_setup


def shapes(spec):
    return {
        "agent": spec,
        "sequence": r.WorkflowSpec("sequence", [spec]),
        "graph": r.GraphWorkflowSpec("graph", [r.GraphNode("answer", agent=spec)]),
        "team": r.TeamSpec("team", {"answer": spec}),
        "dynamic": r.DynamicWorkflowSpec("dynamic", {"answer": spec}, plan_mode="dag"),
    }


@pytest.mark.parametrize("kind", ["agent", "sequence", "graph", "team", "dynamic", "remote"])
def test_expired_session_turn_has_one_admission_and_never_dispatches(kind, tmp_path):
    async def scenario():
        path = tmp_path / "turns.sqlite"
        responses = [r.ModelResponse(output="second turn")]
        backend = None
        if kind == "remote":
            runtime, backend, provider = remote_setup(path, tmp_path / "session.sqlite", responses)
            definition = remote_definition()
        else:
            provider = ScriptedProvider(responses)
            runtime = r.Runtime(
                engine(
                    path,
                    provider,
                    admission_policy=DeploymentAdmissionPolicy(
                        "session-deadlines", max_active_root_runs=1
                    ),
                ),
                owned=True,
            )
            definition = shapes(r.AgentSpec("a", "Answer"))[kind]
        try:
            async with runtime:
                session = await runtime.open_session(definition, "customer", command_id="open")
                deadline = time.time() - 1
                run = await session.submit("first", command_id="one", deadline_at=deadline)
                final = (await run.wait(wait_timeout=2, terminal_only=True)).snapshot
                assert final.state == "cancelled" and final.error["code"] == "deadline_exceeded"
                facts = runtime.engine.store.run(run.ref.run_id)["local_deadlines"]
                assert facts["run_expires_at"] == facts["requested_deadline_at"] == deadline
                assert runtime.engine.store.budget(run.ref.run_id)["spent"] == 0
                assert provider.calls == 0 and (await session.turns()) == [run.turn]
                await settled(runtime)
                assert not (await session.status()).busy
                if backend is not None:
                    assert backend.append_calls == 0
                repeated = await session.submit("first", command_id="one", deadline_at=deadline)
                assert (repeated.receipt, repeated.turn) == (run.receipt, run.turn)
                with pytest.raises(IdempotencyConflict):
                    await session.submit("first", command_id="one")
                with pytest.raises(IdempotencyConflict):
                    await session.submit("first", command_id="one", deadline_at=deadline + 1)
                assert len(await session.turns()) == 1
                next_turn = await session.submit("new", command_id="two")
                assert next_turn.turn.turn_seq == 2
                assert (await next_turn.wait(wait_timeout=2)).snapshot.state == "succeeded"
                assert provider.calls == 1
        finally:
            if backend is not None:
                backend.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("value", [True, 0, -1, float("nan"), float("inf"), "3600"])
def test_invalid_session_deadline_leaves_command_and_lane_available(value, tmp_path):
    async def scenario():
        provider = ScriptedProvider([r.ModelResponse(output="valid")])
        async with r.Runtime(engine(tmp_path / "session.sqlite", provider), owned=True) as runtime:
            spec = r.AgentSpec("a", "Answer")
            session = await runtime.open_session(spec, "s", command_id="open")
            with pytest.raises(ValidationError, match="positive UTC epoch"):
                await session.run("q", command_id="same", deadline_at=value)
            assert (await session.turns()) == [] and not (await session.status()).busy
            done = await session.run("q", command_id="same", wait_timeout=2)
            assert done.snapshot.result == "valid" and provider.calls == 1

    asyncio.run(scenario())


def test_session_deadline_and_approval_original_facts_survive_cold_reopen(tmp_path, monkeypatch):
    async def scenario():
        path = tmp_path / "runs.sqlite"
        writes = []
        tools = write_tools(lambda _args, ctx: writes.append(ctx.effect_key), approval=True)
        provider = ScriptedProvider([tool_response(), r.ModelResponse(output="next")])
        spec = r.AgentSpec("writer", "Change with approval", ("change",))
        policy = LocalExecutionPolicy(run_timeout_seconds=45, approval_timeout_seconds=60)
        current = time.time()
        monkeypatch.setattr(local_deadlines, "time", SimpleNamespace(time=lambda: current))
        deadline = current + 90

        def runtime():
            return r.Runtime(
                engine(path, provider, tools=tools, execution_policy=policy), owned=True
            )

        async with runtime() as host:
            session = await host.open_session(spec, "s", command_id="open")
            run = await session.submit("q", command_id="one", deadline_at=deadline)
            ref, handle, receipt = session.ref, run.ref, run.receipt
            waiting = (await run.wait(wait_timeout=2)).snapshot
            assert waiting.state == "waiting_approval" and (await session.status()).busy
            (target,) = waiting.pending
            facts = host.engine.store.run(handle.run_id)["local_deadlines"]
            assert facts["requested_deadline_at"] == deadline
            assert facts["run_expires_at"] == current + policy.run_timeout_seconds
            (expiry,) = [
                event for event in await run.events() if event.kind == "approval_expiry_recorded"
            ]
            assert expiry.data == {
                "action_id": target["action_id"],
                "expires_at": facts["run_expires_at"],
            }
            with pytest.raises(r.SessionBusy):
                await session.submit("busy", command_id="busy", deadline_at=deadline)
            assert writes == [] and provider.calls == 1

        current = facts["run_expires_at"] + 1
        async with runtime() as host:
            session = host.attach_session(ref)
            # Reading the persisted Run leaves it parked until the owner processes it.
            assert (await host.attach(handle).status()).state == "waiting_approval"
            run = await session.submit("q", command_id="one", deadline_at=deadline)
            assert run.ref == handle and run.receipt == receipt
            denied = await run.approve(target["action_id"], target["digest"], command_id="late")
            assert denied.apply_state == "rejected"
            assert denied == await run.approve(
                target["action_id"], target["digest"], command_id="late"
            )
            final = (await run.wait(wait_timeout=2, terminal_only=True)).snapshot
            assert final.state == "cancelled" and final.error["code"] == "deadline_exceeded"
            assert host.engine.store.run(handle.run_id)["local_deadlines"] == facts
            await settled(host)
            assert not (await session.status()).busy and writes == [] and provider.calls == 1
            assert len(await session.turns()) == 1

    asyncio.run(scenario())


def test_session_lane_remains_busy_until_the_expired_turn_physically_drains(tmp_path):
    async def scenario():
        started, release, ended = asyncio.Event(), asyncio.Event(), asyncio.Event()

        class Provider:
            identity = {"kind": "session-deadline-drain", "version": "1"}

            async def complete(self, messages, tools):
                started.set()
                try:
                    await release.wait()
                    return r.ModelResponse(output="late")
                finally:
                    ended.set()

        async with r.Runtime(engine(tmp_path / "busy.sqlite", Provider()), owned=True) as host:
            session = await host.open_session(r.AgentSpec("a", "Answer"), "s", command_id="open")
            run = await session.submit("q", command_id="one", deadline_at=time.time() + 0.75)
            try:
                await asyncio.wait_for(started.wait(), 2)
                observed = await run.wait(wait_timeout=0, terminal_only=True)
                assert observed.wait_reason == "observation_timeout"
                assert (await run.status()).state == "running"
                await eventually(lambda: host.engine.status(run.ref.run_id).state == "cancelling")
                assert (await session.status()).busy and not ended.is_set()
                with pytest.raises(r.SessionBusy) as blocked:
                    await session.submit("later", command_id="blocked")
                assert blocked.value.run_ref == run.ref
            finally:
                release.set()
            finished = (await run.wait(wait_timeout=2, terminal_only=True)).snapshot
            assert finished.state == "cancelled" and finished.error["code"] == "deadline_exceeded"
            assert finished.result is None and ended.is_set()
            await settled(host)
            assert not (await session.status()).busy
            with pytest.raises(r.SessionBusy) as repeated:
                await session.submit("later", command_id="blocked")
            assert repeated.value.receipt == blocked.value.receipt
            assert (await session.turns()) == [run.turn]

    asyncio.run(scenario())
