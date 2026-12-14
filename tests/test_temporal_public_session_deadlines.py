"""A public Session deadline uses the original Coordinator and Registry4 authority."""

import asyncio
import os
import time
from dataclasses import asdict

import pytest

import relf_agent as r
from relf_agent.errors import CapacityExceeded, IdempotencyConflict, ValidationError
from relf_agent.temporal_deployment_admission import root_run_id
from relf_agent.temporal_session_state import workflow_id
from relf_agent.types import digest

from .test_temporal_deployment_dispatch_service import _case, _eventually
from .test_temporal_deployment_public_service import public_system
from .test_temporal_workflow_node_sessions import _worker_with_session_drain

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)
OPTIONS = {"enable_sessions": True, "deployment_sessions": True}


def target(system, session, command):
    owner = workflow_id(session.ref.key)
    run_command = "ralf-session-run:" + digest([session.ref.key.to_dict(), command])
    run = root_run_id(system.policy.deployment_id, asdict(system.scope), run_command)
    system.targets.update((owner, run))
    return owner, run


async def coordinator_history(system, tmp_path, owner):
    history = await system.client.get_workflow_handle(owner).fetch_history()
    await r.replay_temporal_history(history, namespace=system.namespace["name"])
    (tmp_path / "coordinator.json").write_text(history.to_json())


@pytest.mark.parametrize(
    "case", ["agent", "sequence", "graph-sequential", "team-router", "dynamic-dag"]
)
def test_expired_public_turn_retires_original_root_without_dispatch(tmp_path, case):
    async def scenario():
        async with public_system(tmp_path, options=OPTIONS) as system:
            engine = system.facade(timeout=15)
            async with (
                _worker_with_session_drain(system.runtime, system.worker),
                r.Runtime.from_temporal(engine) as runtime,
            ):
                definition, _, _, value = _case(case)
                session = await runtime.open_session(definition, "chat", command_id="open")
                owner, root = target(system, session, "expired")
                cutoff = time.time() - 1
                run = await session.submit(value, command_id="expired", deadline_at=cutoff)
                assert run.ref.run_id == root and run.turn.turn_seq == 1
                done = (await run.wait(wait_timeout=20, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
                await _eventually(session.status, lambda view: not view.busy, seconds=30)
                await system.count(0)
                assert system.probe.models == system.probe.reads == []
                actual = await system.client.get_workflow_handle(root).describe()
                assert actual.parent_id == owner
                repeated = await session.submit(value, command_id="expired", deadline_at=cutoff)
                assert (repeated.ref, repeated.turn, repeated.receipt) == (
                    run.ref,
                    run.turn,
                    run.receipt,
                )
                with pytest.raises(IdempotencyConflict):
                    await session.submit(value, command_id="expired")
                with pytest.raises(IdempotencyConflict):
                    await session.submit(value, command_id="expired", deadline_at=cutoff + 1)
                with pytest.raises(ValidationError):
                    await session.submit(value, command_id="invalid", deadline_at=float("nan"))
                assert await session.turns() == [run.turn]
                assert await system.evidence(root) == 1
                await coordinator_history(system, tmp_path, owner)

    asyncio.run(asyncio.wait_for(scenario(), 120))


def test_nested_public_turn_deadline_keeps_occupancy_until_original_handler_ends(tmp_path):
    async def scenario():
        async with public_system(tmp_path, hold=True, options=OPTIONS) as system:
            engine = system.facade(timeout=45)
            async with (
                _worker_with_session_drain(system.runtime, system.worker),
                r.Runtime.from_temporal(engine) as runtime,
            ):
                definition, reads, descendants, value = _case("nested-parent-sequence")
                session = await runtime.open_session(definition, "chat", command_id="open")
                owner, root = target(system, session, "hold")
                cutoff = time.time() + 25
                run = await session.submit(value, command_id="hold", budget=64, deadline_at=cutoff)
                try:
                    await asyncio.wait_for(system.probe.started.wait(), 22)
                    done = await system.status(root, {"cancelled"})
                    assert done.error == {"code": "deadline_exceeded"}
                    assert (await session.status()).busy
                    await system.count(1)
                    assert not (await system.closure(root))["ready"]
                    with pytest.raises(r.SessionBusy) as busy:
                        await session.submit(value, command_id="blocked")
                    assert busy.value.run_ref == run.ref
                    assert system.probe.reads == []
                finally:
                    system.probe.release.set()
                await _eventually(session.status, lambda view: not view.busy, seconds=45)
                await system.count(0)
                assert await system.evidence(root) == descendants + 1

                _, next_id = target(system, session, "next")
                next_run = await session.submit(value, command_id="next", budget=64)
                assert next_run.ref.run_id == next_id and next_run.turn.turn_seq == 2
                assert (await system.status(next_id, {"succeeded", "failed"})).state == "succeeded"
                await _eventually(session.status, lambda view: not view.busy, seconds=45)
                await system.count(0)
                assert len(system.probe.reads) == reads
                assert await system.evidence(next_id) == descendants + 1
                await coordinator_history(system, tmp_path, owner)

    asyncio.run(asyncio.wait_for(scenario(), 150))


def test_public_turn_deferred_by_capacity_reuses_cutoff_after_retirement(tmp_path):
    async def scenario():
        async with public_system(tmp_path, hold=True, options=OPTIONS) as system:
            engine = system.facade(timeout=45)
            async with (
                _worker_with_session_drain(system.runtime, system.worker),
                r.Runtime.from_temporal(engine) as runtime,
            ):
                spec, _, _, value = _case("agent")
                holder = await runtime.open_session(spec, "holder", command_id="open-holder")
                waiting = await runtime.open_session(spec, "waiting", command_id="open-waiting")
                holder_owner, holder_id = target(system, holder, "hold")
                waiting_owner, waiting_id = target(system, waiting, "timed")
                original = await holder.submit(value, command_id="hold")
                assert original.ref.run_id == holder_id
                cutoff = time.time() - 1
                try:
                    await asyncio.wait_for(system.probe.started.wait(), 10)
                    with pytest.raises(CapacityExceeded) as deferred:
                        await waiting.submit(value, command_id="timed", deadline_at=cutoff)
                    assert deferred.value.start["phase"] == "capacity-deferred"
                    intent = deferred.value.start["intent"]
                    assert intent["run_id"] == waiting_id
                    assert intent["submission"]["request"]["deadline_at"] == cutoff
                    assert (await waiting.status()).busy
                    with pytest.raises(IdempotencyConflict):
                        await waiting.submit(value, command_id="timed", deadline_at=cutoff + 1)
                    await system.count(1)
                finally:
                    system.probe.release.set()
                assert (
                    await system.status(holder_id, {"succeeded", "failed"})
                ).state == "succeeded"
                await _eventually(holder.status, lambda view: not view.busy, seconds=45)
                await system.count(0)
                models, tools = len(system.probe.models), len(system.probe.reads)
                run = await waiting.submit(value, command_id="timed", deadline_at=cutoff)
                assert run.receipt == deferred.value.receipt and run.ref.run_id == waiting_id
                done = (await run.wait(wait_timeout=20, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
                await _eventually(waiting.status, lambda view: not view.busy, seconds=45)
                await system.count(0)
                assert (len(system.probe.models), len(system.probe.reads)) == (models, tools)
                assert await system.evidence(holder_id) == 1
                assert await system.evidence(waiting_id) == 1
                await coordinator_history(system, tmp_path, holder_owner)
                (tmp_path / "coordinator.json").rename(tmp_path / "holder.json")
                await coordinator_history(system, tmp_path, waiting_owner)

    asyncio.run(asyncio.wait_for(scenario(), 150))


def test_completed_public_deadline_turn_can_seed_independent_checkpoint_branch(tmp_path):
    async def scenario():
        async with public_system(tmp_path, options=OPTIONS) as system:
            engine = system.facade(timeout=45)
            async with (
                _worker_with_session_drain(system.runtime, system.worker),
                r.Runtime.from_temporal(engine) as runtime,
            ):
                definition, reads, descendants, value = _case("graph-sequential")
                session = await runtime.open_session(definition, "chat", command_id="open")
                owner, root = target(system, session, "original")
                cutoff = time.time() + 120
                source = await session.submit(
                    value, command_id="original", budget=64, deadline_at=cutoff
                )
                done = (await source.wait(wait_timeout=35, terminal_only=True)).snapshot
                assert done.state == "succeeded" and len(system.probe.reads) == reads
                await _eventually(session.status, lambda view: not view.busy, seconds=45)
                await system.count(0)
                branch = await source.fork_from_checkpoint(
                    "first", command_id="branch", session_id="fork", budget=64
                )
                assert branch.turn.turn_seq == 1 and branch.ref != source.ref
                branch_session = await runtime.aattach_session(branch.turn.session)
                child_owner, branch_id = target(system, branch_session, "branch")
                assert branch.ref.run_id == branch_id
                proof = await engine._view(branch_id, "session_proof")
                assert "deadline_at" not in proof["request"]
                result = (await branch.wait(wait_timeout=35, terminal_only=True)).snapshot
                assert result.state == "succeeded" and result.result == done.result
                await _eventually(branch_session.status, lambda view: not view.busy, seconds=45)
                await system.count(0)
                assert len(system.probe.reads) == reads + 1
                assert await system.evidence(root) == descendants + 1
                assert await system.evidence(branch_id) == 2
                await coordinator_history(system, tmp_path, owner)
                (tmp_path / "coordinator.json").rename(tmp_path / "source-owner.json")
                await coordinator_history(system, tmp_path, child_owner)

    asyncio.run(asyncio.wait_for(scenario(), 150))
