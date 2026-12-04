"""Caller deadlines retain the public Registry and physical-close authority."""

import asyncio
import os
import time
from dataclasses import asdict

import pytest

import relf_agent as r
from relf_agent.errors import CapacityExceeded, IdempotencyConflict, ValidationError
from relf_agent.temporal_deployment_admission import root_run_id

from .test_temporal_deployment_dispatch_service import _agent, _case, _eventually
from .test_temporal_deployment_public_service import public_system

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)


def original_id(system, command):
    run_id = root_run_id(system.policy.deployment_id, asdict(system.scope), command)
    system.targets.add(run_id)
    return run_id


@pytest.mark.parametrize(
    "case", ["agent", "sequence", "graph-sequential", "team-router", "dynamic-dag"]
)
def test_expired_public_run_records_and_retires_original_root_without_dispatch(tmp_path, case):
    async def scenario():
        async with public_system(tmp_path) as system, system.worker():
            spec, _, _, value = _case(case)
            root = original_id(system, "expire")
            cutoff = time.time() - 1
            async with r.Runtime.from_temporal(system.engine) as runtime:
                run = await runtime.submit(
                    spec, value, command_id="expire", budget=64, deadline_at=cutoff
                )
                assert run.ref.run_id == root
                done = (await run.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
                await system.count(0)
                assert system.probe.models == system.probe.reads == []
                assert await system.evidence(root) == 1
                replay = await runtime.submit(
                    spec, value, command_id="expire", budget=64, deadline_at=cutoff
                )
                assert (replay.ref, replay.receipt) == (run.ref, run.receipt)
                with pytest.raises(IdempotencyConflict):
                    await runtime.submit(spec, value, command_id="expire", budget=64)
                with pytest.raises(ValidationError):
                    await runtime.submit(
                        spec, value, command_id="invalid", budget=64, deadline_at=float("inf")
                    )
                assert system.probe.reads == []

    asyncio.run(asyncio.wait_for(scenario(), 120))


def test_nested_public_deadline_retains_capacity_until_original_handler_end(tmp_path):
    async def scenario():
        async with public_system(tmp_path, hold=True) as system, system.worker():
            spec, _, _, value = _case("nested-parent-sequence")
            root = original_id(system, "first")
            cutoff = time.time() + 25
            async with r.Runtime.from_temporal(system.facade(timeout=45)) as runtime:
                run = await runtime.submit(
                    spec, value, command_id="first", budget=64, deadline_at=cutoff
                )
                await asyncio.wait_for(system.probe.started.wait(), 22)
                done = await system.status(root, {"cancelled"})
                assert done.error == {"code": "deadline_exceeded"}
                await system.count(1)
                assert (await system.closure(root))["seal"] is None
                with pytest.raises(CapacityExceeded):
                    await system.submit(_agent("next"), {}, command_id="blocked")
                system.probe.release.set()
                await system.count(0)
                assert await system.evidence(root) == 3
                view = await run.diagnostics()
                assert view.budget["reserved"] == 0
                assert (await runtime.aattach(run.ref)).ref == run.ref
                admitted = await _eventually(
                    lambda: system.closure(root), lambda view: view.get("seal") is not None
                )
                assert admitted["deployment"]["request"]["deadline_at"] == cutoff

    asyncio.run(asyncio.wait_for(scenario(), 120))


def test_public_approval_deadline_survives_replacement_of_original_worker(tmp_path):
    async def scenario():
        async with public_system(tmp_path, approval=True) as system:
            spec, value = _agent("approval"), {"order": "42"}
            root = original_id(system, "approve-before-cutoff")
            cutoff = time.time() + 12
            async with system.worker(), r.Runtime.from_temporal(system.engine) as runtime:
                run = await runtime.submit(
                    spec, value, command_id="approve-before-cutoff", budget=64, deadline_at=cutoff
                )
                pending = (await system.status(root, {"waiting_approval"})).pending
                assert len(pending) == 1 and system.probe.reads == []
                await system.count(1)
            await asyncio.sleep(max(0, cutoff - time.time()))
            async with system.worker(), r.Runtime.from_temporal(system.facade()) as runtime:
                resumed = await runtime.aattach(run.ref)
                done = await system.status(root, {"cancelled"})
                assert done.error == {"code": "deadline_exceeded"} and not done.pending
                duplicate = await runtime.submit(
                    spec, value, command_id="approve-before-cutoff", budget=64, deadline_at=cutoff
                )
                assert (resumed.ref, duplicate.ref, duplicate.receipt) == (
                    run.ref,
                    run.ref,
                    run.receipt,
                )
                await system.count(0)
                assert system.probe.reads == []
                assert await system.evidence(root) == 1

    asyncio.run(asyncio.wait_for(scenario(), 90))
