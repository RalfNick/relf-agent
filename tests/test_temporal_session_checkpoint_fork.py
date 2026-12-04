import asyncio
import os
import uuid
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError
from relf_agent.temporal_session_state import workflow_id
from relf_agent.types import digest

from .test_dynamic_graph_state import StatePlanner, definition, proposal
from .test_graph_shared_state import FINAL, MERGED, START, fixture, integration_graph, pause
from .test_temporal_deployment_dispatch_service import _eventually

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)


@pytest.mark.parametrize("dynamic", [False, True], ids=["static", "retired-dag"])
def test_scoped_session_checkpoint_recovers_original_receipt_and_conversation(
    tmp_path, monkeypatch, dynamic
):
    async def scenario():
        from temporalio.client import Client

        calls, effects = [], []
        providers, tools = fixture(calls, effects)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "scoped-session-fork-" + uuid.uuid4().hex
        execution = r.TemporalRuntime(
            providers=providers,
            tools=tools,
            enable_sessions=True,
            planners={"state-planner": StatePlanner()},
        )
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("session-fork", queue),
            activity_timeout=10,
        )
        targets = set()
        location = {"plan_revision": 0} if dynamic else {}
        final = MERGED if dynamic else FINAL

        async def approve(host, run, item, expected):
            assert await run.pending() == [item]
            owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
            command = "approve-" + run.ref.run_id
            receipt = await owner.approve(item["action_id"], item["digest"], command_id=command)
            assert receipt == await owner.approve(
                item["action_id"], item["digest"], command_id=command
            )
            result = (await run.wait(wait_timeout=15, terminal_only=True)).snapshot
            assert result.state == "succeeded" and result.result == expected

        async def complete(host, session, label):
            turn = await session.submit({"label": label}, command_id=label)
            targets.add(turn.ref.run_id)
            item = await pause(turn, 15)
            expected = final
            if label == "source" and dynamic:
                await _eventually(
                    turn.diagnostics,
                    lambda info: any(
                        child["member"] == "right" and child["settled"]
                        for child in info.workflow["children"]
                    ),
                )
                await engine.patch_plan(
                    turn.ref.run_id,
                    proposal(patched=True),
                    expected_plan_revision=0,
                    command_id="patch-source",
                )
                expected = {"state": MERGED, "observed": MERGED}
            await approve(host, turn, item, expected)
            await _eventually(session.status, lambda value: not value.busy)
            return turn

        try:
            async with (
                r.build_temporal_worker(client, task_queue=queue, runtime=execution),
                r.Runtime.from_temporal(engine) as host,
            ):
                session = await host.open_session(
                    definition() if dynamic else integration_graph(),
                    "source",
                    command_id="open",
                    namespace="support",
                )
                targets.add(workflow_id(session.ref.key))
                await complete(host, session, "prior")
                source = await complete(host, session, "source")
                await complete(host, session, "later")
                with pytest.raises(ValidationError, match="unused"):
                    await source.fork_from_checkpoint(
                        "right", command_id="same", session_id="source", **location
                    )
                branch = await source.fork_from_checkpoint(
                    "right",
                    command_id="fork",
                    session_id="branch",
                    input={"label": "forked"},
                    **location,
                )
                targets.update((branch.ref.run_id, workflow_id(branch.turn.session.key)))
                pending = await pause(branch, 15)
                assert branch.turn.session.key.namespace == "support" and branch.turn.turn_seq == 1
                proof = await engine._view(branch.ref.run_id, "session_proof")
                assert len(proof["request"]["session_history"]) == 2
                assert "prior" in proof["request"]["session_history"][0]["content"]
                assert calls.count(("right", START)) == 3 and len(effects) == 3
            async with (
                r.build_temporal_worker(client, task_queue=queue, runtime=execution),
                r.Runtime.from_temporal(engine) as host,
            ):
                original = await host.aattach(source.ref)
                from relf_agent import temporal_session_checkpoint_fork as checkpoint

                async def unexpected_source_read(*args, **kwargs):
                    raise AssertionError("A replayed receipt must use the original coordinator")

                with monkeypatch.context() as patch:
                    patch.setattr(checkpoint, "read_capsule", unexpected_source_read)
                    retry = await original.fork_from_checkpoint(
                        "right",
                        command_id="fork",
                        session_id="branch",
                        input={"label": "forked"},
                        **location,
                    )
                assert (retry.ref, retry.receipt, retry.turn) == (
                    branch.ref,
                    branch.receipt,
                    branch.turn,
                )
                with pytest.raises(IdempotencyConflict):
                    await original.fork_from_checkpoint(
                        "right", command_id="fork", session_id="other", **location
                    )
                await approve(host, retry, pending, final)
                branch_session = await host.aattach_session(retry.turn.session)
                await _eventually(branch_session.status, lambda value: not value.busy)
                assert [item.turn_seq for item in await branch_session.turns()] == [1]
                assert calls.count(("right", START)) == 3 and len(effects) == 4
                follow = await complete(host, branch_session, "follow")
                proof = await engine._view(follow.ref.run_id, "session_proof")
                history = proof["request"]["session_history"]
                assert len(history) == 4 and all(
                    label in pair["content"]
                    for label, pair in zip(("prior", "forked"), history[::2], strict=True)
                )
                assert calls.count(("right", START)) == 4 and len(effects) == 5
                if not dynamic:
                    from temporalio.client import WorkflowUpdateFailedError

                    coordinator = client.get_workflow_handle(workflow_id(branch.turn.session.key))
                    history = await coordinator.fetch_history()
                    start = history.events[0].workflow_execution_started_event_attributes
                    (unreserved,) = await client.data_converter.decode(start.input.payloads)
                    key = replace(branch.turn.session.key, session_id="unreserved")
                    unreserved.update(
                        session_id=key.session_id,
                        command_id="open-unreserved",
                        checkpoint_command="unreserved",
                    )
                    intent = unreserved[checkpoint.MARKER]["intent"]
                    intent["session_id"] = key.session_id
                    targets.add(workflow_id(key))
                    refusal = await client.start_workflow(
                        checkpoint.COORDINATOR_WORKFLOW,
                        unreserved,
                        id=workflow_id(key),
                        task_queue=queue,
                    )
                    with pytest.raises(WorkflowUpdateFailedError) as error:
                        await refusal.execute_update(
                            "checkpoint_fork_receipt",
                            {
                                "scope": unreserved["scope"],
                                "command_id": "unreserved",
                                "payload_digest": digest(intent),
                            },
                        )
                    assert error.value.cause.type == "definition_mismatch"
                    status = await engine._view(workflow_id(key), "status")
                    assert status["last_turn_seq"] == 0 and len(effects) == 5
                for name, target in (
                    ("coordinator", workflow_id(branch.turn.session.key)),
                    ("branch", branch.ref.run_id),
                    ("source", source.ref.run_id),
                ):
                    history = await client.get_workflow_handle(target).fetch_history()
                    (tmp_path / (name + ".json")).write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            from temporalio.client import WorkflowExecutionStatus
            from temporalio.service import RPCError, RPCStatusCode

            targets.add(engine.command_registry_id)
            for run_id in targets:
                handle = client.get_workflow_handle(run_id)
                try:
                    status = (await handle.describe()).status
                except RPCError as exc:
                    if exc.status != RPCStatusCode.NOT_FOUND:
                        raise
                else:
                    if status == WorkflowExecutionStatus.RUNNING:
                        await handle.terminate(reason="owned scoped Session fork fixture cleanup")
            await engine.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 120))


@pytest.mark.parametrize("dynamic", [False, True], ids=["static", "retired-dag"])
def test_public_session_checkpoint_shares_registry_capacity_and_recovers(
    tmp_path, monkeypatch, dynamic
):
    from relf_agent import temporal_session_checkpoint_fork as checkpoint
    from relf_agent.errors import CapacityExceeded

    from .test_temporal_deployment_public_service import public_system

    async def approve(host, run, item, wait_seconds):
        owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
        command_id = "approve-" + run.ref.run_id
        receipt = await owner.approve(item["action_id"], item["digest"], command_id=command_id)
        assert receipt == await owner.approve(
            item["action_id"], item["digest"], command_id=command_id
        )
        return (await run.wait(wait_timeout=wait_seconds, terminal_only=True)).snapshot

    async def scenario():
        calls, effects = [], []
        providers, tools = fixture(calls, effects)
        options = dict(
            providers=providers,
            tools=tools,
            planners={"state-planner": StatePlanner()},
            enable_sessions=True,
            deployment_sessions=True,
        )
        spec = definition() if dynamic else integration_graph()
        location = {"plan_revision": 0} if dynamic else {}
        async with public_system(tmp_path, options=options) as system:
            system.engine = system.facade(timeout=20)
            async with system.worker(), r.Runtime.from_temporal(system.engine) as host:
                session = await host.open_session(spec, "source", command_id="open")
                system.targets.add(workflow_id(session.ref.key))
                source = await session.submit({"label": "source"}, command_id="source")
                item = await pause(source, 40)
                with pytest.raises(ValidationError):
                    await source.fork_from_checkpoint(
                        "right", command_id="unsettled", session_id="branch", **location
                    )
                await _eventually(
                    source.diagnostics,
                    lambda info: any(
                        child["member"] == "right" and child["settled"]
                        for child in info.workflow["children"]
                    ),
                )
                if dynamic:
                    await system.engine.patch_plan(
                        source.ref.run_id,
                        proposal(patched=True),
                        expected_plan_revision=0,
                        command_id="patch-source",
                    )
                result = await approve(host, source, item, 40)
                assert result.state == "succeeded"
                await _eventually(session.status, lambda value: not value.busy)
                await system.count(0)
                with pytest.raises(ValidationError, match="unused"):
                    await source.fork_from_checkpoint(
                        "right", command_id="same", session_id="source", **location
                    )
                blocker = await session.submit({"label": "blocker"}, command_id="blocker")
                blocker_item = await pause(blocker, 40)
                await system.count(1)
                key = replace(session.ref.key, session_id="branch")
                system.targets.add(workflow_id(key))
                with pytest.raises(CapacityExceeded) as error:
                    await source.fork_from_checkpoint(
                        "right",
                        command_id="branch",
                        session_id="branch",
                        input={"label": "branch"},
                        **location,
                    )
                assert error.value.receipt.kind == "session_submit"
                await system.count(1)
                result = await approve(host, blocker, blocker_item, 40)
                assert result.state == "succeeded"
                await system.count(0)
            async with system.worker(), r.Runtime.from_temporal(system.engine) as host:
                original = await host.aattach(source.ref)

                async def unexpected_source_read(*args, **kwargs):
                    raise AssertionError("An accepted branch must use its original capsule")

                with monkeypatch.context() as patch:
                    patch.setattr(checkpoint, "read_capsule", unexpected_source_read)
                    branch = await original.fork_from_checkpoint(
                        "right",
                        command_id="branch",
                        session_id="branch",
                        input={"label": "branch"},
                        **location,
                    )
                    retry = await original.fork_from_checkpoint(
                        "right",
                        command_id="branch",
                        session_id="branch",
                        input={"label": "branch"},
                        **location,
                    )
                assert (branch.ref, branch.receipt, branch.turn) == (
                    retry.ref,
                    retry.receipt,
                    retry.turn,
                )
                assert branch.receipt == error.value.receipt
                item = await pause(branch, 40)
                await system.count(1)
                assert calls.count(("right", START)) == 2 and len(effects) == 2
                with pytest.raises(IdempotencyConflict):
                    await original.fork_from_checkpoint(
                        "right", command_id="branch", session_id="other", **location
                    )
                proof = await system.engine._view(branch.ref.run_id, "session_proof")
                assert proof["request"]["session_history"] == []
                result = await approve(host, branch, item, 40)
                assert result.state == "succeeded"
                assert result.result == (MERGED if dynamic else FINAL)
                branch_session = await host.aattach_session(branch.turn.session)
                await _eventually(branch_session.status, lambda value: not value.busy)
                await system.count(0)
                assert calls.count(("right", START)) == 2 and len(effects) == 3
                with pytest.raises(ValidationError, match="unused"):
                    await original.fork_from_checkpoint(
                        "right", command_id="new-branch", session_id="branch", **location
                    )
                if not dynamic:
                    follow = await branch_session.submit({"label": "later"}, command_id="follow")
                    assert follow.turn.turn_seq == 2
                    proof = await system.engine._view(follow.ref.run_id, "session_proof")
                    assert len(proof["request"]["session_history"]) == 2
                    assert "branch" in proof["request"]["session_history"][0]["content"]
                    result = await approve(host, follow, await pause(follow, 40), 40)
                    assert result.state == "succeeded" and result.result == FINAL
                    await _eventually(branch_session.status, lambda value: not value.busy)
                    await system.count(0)
                for name, target in (
                    ("coordinator", workflow_id(key)),
                    ("branch", branch.ref.run_id),
                    ("source", source.ref.run_id),
                ):
                    history = await system.client.get_workflow_handle(target).fetch_history()
                    (tmp_path / (name + ".json")).write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=system.client.namespace)

    asyncio.run(asyncio.wait_for(scenario(), 300))
