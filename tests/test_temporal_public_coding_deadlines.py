"""Public Coding deadlines preserve original admission and physical stop proofs."""

import asyncio
import copy
import os
import time
from dataclasses import asdict

import pytest

from relf_agent import Runtime
from relf_agent.errors import CapacityExceeded, IdempotencyConflict
from relf_agent.temporal_deployment_admission import root_run_id
from relf_agent.types import canonical

from .test_temporal_deployment_coding_service import coding_system, definition
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import SDKFaultClient

pytestmark = pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)


def track(system, command):
    root = root_run_id(system.policy.deployment_id, asdict(system.scope), command)
    system.targets.add(root)
    return root


@pytest.mark.parametrize("kind", ["agent", "sequence", "graph-sequential", "dynamic-dag"])
def test_expired_public_coding_seals_original_root_without_dispatch(tmp_path, monkeypatch, kind):
    async def scenario():
        async with (
            coding_system(tmp_path, monkeypatch, kind=kind) as system,
            system.worker(),
            Runtime.from_temporal(system.engine) as runtime,
        ):
            spec, value, _ = definition(kind)
            cutoff, command = time.time() - 1, "expired"
            root = track(system, command)
            run = await runtime.submit(
                spec, value, command_id=command, budget=64, deadline_at=cutoff
            )
            assert runtime.capabilities["deadline"]
            assert run.ref.run_id == root
            done = (await run.wait(wait_timeout=35, terminal_only=True)).snapshot
            assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
            await system.count(0)
            evidence = await system.evidence(root)
            assert evidence["deployment"]["request"]["deadline_at"] == cutoff
            assert evidence["calls"] == {}
            assert evidence["deployment"]["children"] == []
            assert not system.lines("native-submissions.jsonl")
            duplicate = await runtime.submit(
                spec, value, command_id=command, budget=64, deadline_at=cutoff
            )
            assert (duplicate.ref, duplicate.receipt) == (run.ref, run.receipt)
            with pytest.raises(IdempotencyConflict):
                await runtime.submit(spec, value, command_id=command, budget=64)

    asyncio.run(asyncio.wait_for(scenario(), 125))


def test_public_coding_deadline_recovers_original_acceptance_after_lost_start(
    tmp_path, monkeypatch
):
    async def scenario():
        from temporalio.service import RPCError

        async with (
            coding_system(tmp_path, monkeypatch, kind="team-router") as system,
            system.worker(),
            Runtime.from_temporal(
                system.facade(client=SDKFaultClient(system.client, lose="start"))
            ) as first,
        ):
            spec, value, _ = definition("team-router")
            cutoff, command = time.time() + 75, "lost-start"
            root = track(system, command)
            with pytest.raises(RPCError):
                await first.submit(spec, value, command_id=command, budget=64, deadline_at=cutoff)
            await system.count(1)
            moved = copy.deepcopy(system.release)
            moved["providers"]["default"]["version"] = "moved-alias"
            async with Runtime.from_temporal(
                system.facade(queue=system.queue + "-unserved", release=moved, timeout=1)
            ) as retry:
                run = await retry.submit(
                    spec, value, command_id=command, budget=64, deadline_at=cutoff
                )
                assert run.ref.run_id == root
                assert (await system.approve(root, all_steps=True)).state == "succeeded"
                await system.count(0)
                evidence = (await system.evidence(root))["deployment"]
                assert canonical(evidence["manifest"]) == canonical(system.release)
                assert evidence["request"]["deadline_at"] == cutoff
                (child,) = evidence["children"]
                child_proof = await system.view(child["run_id"], "deployment_closure")
                assert child_proof["deployment"]["request"]["deadline_at"] == cutoff
                assert child_proof["deployment"]["request"]["deadline_parent"] == {
                    "run_id": root,
                    "execution_epoch": evidence["execution_epoch"],
                }
                assert (await retry.aattach(run.ref)).ref == run.ref
                assert len(system.lines("native-submissions.jsonl")) == 2

    asyncio.run(asyncio.wait_for(scenario(), 160))


def test_public_coding_deadline_keeps_dispatched_effect_and_original_quota(tmp_path, monkeypatch):
    async def scenario():
        async with (
            coding_system(tmp_path, monkeypatch, hold=True, cost=0) as system,
            system.worker(),
            Runtime.from_temporal(system.engine) as runtime,
        ):
            spec, value, _ = definition("agent")
            cutoff, command = time.time() + 40, "in-flight"
            root = track(system, command)
            await runtime.submit(spec, value, command_id=command, budget=64, deadline_at=cutoff)
            leaf, action = await system.approve(root)
            assert leaf == root
            observed = await _eventually(
                lambda: system.view(root),
                lambda view: any(
                    call["action_id"] == action and call.get("grant_allowed") is True
                    for call in view["workflow"]["tool_executions"]
                ),
                seconds=max(0, cutoff - time.time()),
            )
            assert time.time() < cutoff
            original = observed["workflow"]["tool_executions"][0]["invocation_id"]
            assert original
            stopped = await _eventually(
                lambda: system.view(root),
                lambda view: (
                    (view["snapshot"].get("error") or {}).get("code") == "deadline_exceeded"
                    and all(
                        call["execution_stopped"] for call in view["workflow"]["tool_executions"]
                    )
                    and any(
                        item["id"] == action
                        and item["status"] == "outcome_unknown"
                        and item["delegated_execution"]["fenced"]
                        and not item["delegated_execution"]["pending_stop"]
                        for item in view["snapshot"]["actions"]
                    )
                ),
                seconds=85,
            )
            assert stopped["workflow"]["tool_executions"][0]["invocation_id"] == original
            assert any(
                item["status"] == "unknown" and item["amount"] == 0
                for item in stopped["budget"]["reservations"]
            )
            await system.count(1)
            with pytest.raises(CapacityExceeded):
                await runtime.submit(spec, value, command_id="still-held", budget=64)
            assert (await system.evidence(root, sealed=False))["seal"] is None
            await system.expect_retention(root)
        system.assert_retained()

    asyncio.run(asyncio.wait_for(scenario(), 190))


def test_public_recursive_coding_keeps_deadline_and_original_parent_epochs(tmp_path, monkeypatch):
    async def scenario():
        async with (
            coding_system(tmp_path, monkeypatch, kind="recursive") as system,
            system.worker(),
            Runtime.from_temporal(system.engine) as runtime,
        ):
            spec, value, _ = definition("recursive")
            cutoff, command = time.time() + 110, "recursive"
            root = track(system, command)
            run = await runtime.submit(
                spec, value, command_id=command, budget=64, deadline_at=cutoff
            )
            assert run.ref.run_id == root
            assert (await system.approve(root, all_steps=True)).state == "succeeded"
            await system.count(0)
            parent = None
            identity = root
            for kind in ("team", "dynamic", "team", "sequence"):
                view = await system.view(identity, "deployment_closure")
                proof = view["deployment"]
                assert view["ready"] and view["seal"] is not None
                assert proof["request"]["definition"]["kind"] == kind
                assert proof["request"]["deadline_at"] == cutoff
                assert proof["request"].get("deadline_parent") == parent
                if kind == "sequence":
                    assert proof["children"] == []
                else:
                    (child,) = proof["children"]
                    parent = {"run_id": identity, "execution_epoch": proof["execution_epoch"]}
                    identity = child["run_id"]
            assert len(system.lines("native-submissions.jsonl")) == 2
            await system.evidence(root)

    asyncio.run(asyncio.wait_for(scenario(), 180))
