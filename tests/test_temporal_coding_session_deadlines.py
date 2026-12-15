"""Coding Turns retain their original coordinator, Run and retirement proofs."""

import asyncio
import os
import time
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import timedelta

import pytest

from relf_agent import Runtime, build_temporal_worker, replay_temporal_history
from relf_agent.errors import CloseIncomplete, IdempotencyConflict, SessionBusy

from .test_temporal_deployment_coding_service import coding_system, definition
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import SDKFaultClient, SDKFaultHandle
from .test_temporal_public_session_deadlines import target

pytestmark = pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)


async def save_coordinator(system, owner):
    history = await system.client.get_workflow_handle(owner).fetch_history()
    await replay_temporal_history(history, namespace=system.client.namespace)
    (system.directory / "coordinator.history.json").write_text(history.to_json())


class LostReceiptClient(SDKFaultClient):
    def get_workflow_handle(self, *args, **kwargs):
        return LostReceiptHandle(self, self.original.get_workflow_handle(*args, **kwargs))


class LostReceiptHandle(SDKFaultHandle):
    async def execute_update(self, name, *args, **kwargs):
        result = await super().execute_update(name, *args, **kwargs)
        if name == "start_receipt" and self.client.lose == "turn":
            assert result["phase"] == "started"
            self.client.lose = None
            raise self.client.unavailable("Lost completed original Coding Turn receipt")
        return result


@asynccontextmanager
async def worker_with_unresolved_turn(tmp_path, monkeypatch):
    async with AsyncExitStack() as live:
        with pytest.raises(CloseIncomplete):
            async with coding_system(
                tmp_path, monkeypatch, deployment_sessions=True, hold=True, cost=0
            ) as system:
                worker = build_temporal_worker(
                    system.client,
                    task_queue=system.queue,
                    runtime=system.runtime,
                    release=system.release,
                    max_concurrent_activities=32,
                    graceful_shutdown_timeout=timedelta(seconds=1),
                )
                await live.enter_async_context(worker)
                yield system
        system.assert_retained()


@pytest.mark.parametrize(
    "kind", ["agent", "sequence", "graph-sequential", "team-router", "dynamic-dag"]
)
def test_expired_coding_turn_retires_original_root_without_dispatch(tmp_path, monkeypatch, kind):
    async def scenario():
        async with (
            coding_system(tmp_path, monkeypatch, kind=kind, deployment_sessions=True) as system,
            system.worker(),
            Runtime.from_temporal(system.engine) as runtime,
        ):
            spec, value, _ = definition(kind)
            session = await runtime.open_session(spec, "deadline", command_id="open")
            owner, root = target(system, session, "expired")
            cutoff = time.time() - 1
            run = await session.submit(value, command_id="expired", budget=64, deadline_at=cutoff)
            assert runtime.capabilities["session_deadline"]
            assert run.ref.run_id == root and run.turn.turn_seq == 1
            done = (await run.wait(wait_timeout=35, terminal_only=True)).snapshot
            assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
            await _eventually(session.status, lambda view: not view.busy, seconds=45)
            await system.count(0)
            closure = await system.evidence(root)
            assert closure["deployment"]["request"]["deadline_at"] == cutoff
            assert closure["deployment"]["children"] == [] and closure["calls"] == {}
            assert not system.lines("native-submissions.jsonl")
            identity = await system.client.get_workflow_handle(root).describe()
            assert identity.parent_id == owner
            assert (
                identity.parent_run_id
                == (await system.client.get_workflow_handle(owner).describe()).run_id
            )

            async with Runtime.from_temporal(system.facade()) as reconnected:
                attached = await reconnected.aattach_session(session.ref)
                repeated = await attached.submit(
                    value, command_id="expired", budget=64, deadline_at=cutoff
                )
                assert (repeated.ref, repeated.turn, repeated.receipt) == (
                    run.ref,
                    run.turn,
                    run.receipt,
                )
                with pytest.raises(IdempotencyConflict):
                    await attached.submit(value, command_id="expired", budget=64)
                with pytest.raises(IdempotencyConflict):
                    await attached.submit(
                        value, command_id="expired", budget=64, deadline_at=cutoff + 1
                    )
                assert await attached.turns() == [run.turn]
            await save_coordinator(system, owner)

    asyncio.run(asyncio.wait_for(scenario(), 135))


def test_coding_turn_recovers_lost_receipt_and_original_child_deadline(tmp_path, monkeypatch):
    async def scenario():
        from temporalio.service import RPCError

        kind = "team-router"
        async with (
            coding_system(tmp_path, monkeypatch, kind=kind, deployment_sessions=True) as system,
            system.worker(),
        ):
            spec, value, _ = definition(kind)
            cutoff, command = time.time() + 100, "lost-reply"
            fault = LostReceiptClient(system.client)
            async with Runtime.from_temporal(system.facade(client=fault)) as first:
                session = await first.open_session(spec, "deadline", command_id="open")
                owner, root = target(system, session, command)
                fault.lose = "turn"
                with pytest.raises(RPCError):
                    await session.submit(value, command_id=command, budget=64, deadline_at=cutoff)
                assert fault.lose is None
            ref = session.ref
            original_epoch = (await system.client.get_workflow_handle(root).describe()).run_id
            async with Runtime.from_temporal(system.facade()) as retry:
                attached = await retry.aattach_session(ref)
                run = await attached.submit(
                    value, command_id=command, budget=64, deadline_at=cutoff
                )
                assert run.ref.run_id == root and run.turn.turn_seq == 1
                assert (await system.approve(root, all_steps=True)).state == "succeeded"
                await _eventually(attached.status, lambda view: not view.busy, seconds=45)
                await system.count(0)
                evidence = (await system.evidence(root))["deployment"]
                assert evidence["execution_epoch"] == original_epoch
                assert evidence["admission"]["session_origin"]["turn_id"] == run.turn.turn_id
                (child,) = evidence["children"]
                proof = (await system.view(child["run_id"], "deployment_closure"))["deployment"]
                assert proof["request"]["deadline_at"] == cutoff
                assert proof["request"]["deadline_parent"] == {
                    "run_id": root,
                    "execution_epoch": original_epoch,
                }
                assert len(system.lines("native-submissions.jsonl")) == 2
                _, next_root = target(system, attached, "next")
                next_run = await attached.submit(
                    value, command_id="next", budget=64, deadline_at=time.time() - 1
                )
                assert next_run.ref.run_id == next_root and next_run.turn.turn_seq == 2
                await _eventually(attached.status, lambda view: not view.busy, seconds=35)
                await system.count(0)
            await save_coordinator(system, owner)

    asyncio.run(asyncio.wait_for(scenario(), 200))


def test_coding_turn_keeps_occupancy_after_dispatched_effect_becomes_unknown(tmp_path, monkeypatch):
    async def scenario():
        async with (
            worker_with_unresolved_turn(tmp_path, monkeypatch) as system,
            Runtime.from_temporal(system.engine) as runtime,
        ):
            spec, value, _ = definition("agent")
            session = await runtime.open_session(spec, "deadline", command_id="open")
            owner, root = target(system, session, "hold")
            cutoff = time.time() + 45
            run = await session.submit(value, command_id="hold", budget=64, deadline_at=cutoff)
            leaf, action = await system.approve(root)
            assert leaf == root
            observed = await _eventually(
                lambda: system.view(leaf),
                lambda view: any(
                    call["action_id"] == action and call.get("grant_allowed") is True
                    for call in view["workflow"]["tool_executions"]
                ),
                seconds=max(0, cutoff - time.time()),
            )
            invocation = observed["workflow"]["tool_executions"][0]["invocation_id"]
            assert invocation and time.time() < cutoff
            details = await _eventually(
                lambda: system.view(leaf),
                lambda view: (
                    (view["snapshot"].get("error") or {}).get("code") == "deadline_exceeded"
                    and any(
                        call["invocation_id"] == invocation and call["execution_stopped"]
                        for call in view["workflow"]["tool_executions"]
                    )
                    and any(
                        item["id"] == action
                        and item["status"] == "outcome_unknown"
                        and item["delegated_execution"]["fenced"]
                        for item in view["snapshot"]["actions"]
                    )
                ),
                seconds=85,
            )
            assert any(
                item["status"] == "unknown" and item["amount"] == 0
                for item in details["budget"]["reservations"]
            )
            assert (await session.status()).busy
            await system.count(1)
            with pytest.raises(SessionBusy):
                await session.submit(value, command_id="blocked-next", budget=64)
            assert await session.turns() == [run.turn]
            assert (await system.evidence(root, sealed=False))["seal"] is None
            await system.expect_retention(root)
            await save_coordinator(system, owner)

    asyncio.run(asyncio.wait_for(scenario(), 210))
