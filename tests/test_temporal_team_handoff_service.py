"""Real Workers carry a typed Team handoff across the original approval."""

import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_session_state import workflow_id

from .test_run_tree_stream import collect, key
from .test_team_handoffs import (
    CARRY,
    RETURN,
    ROUTES,
    TASK,
    handoff_session_fixture,
    make_tools,
    profile_parts,
    team,
)

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)


@pytest.mark.parametrize("max_steps", [None, 3, 2])
def test_actual_handoff_profile_worker_restart_keeps_original_children_and_approval(
    tmp_path, max_steps
):
    async def run():
        from temporalio.client import Client

        calls, effects = [], []
        factories, providers, components = profile_parts(
            calls, make_tools(effects), cycle=max_steps is not None
        )
        profile = r.TemporalProfile("handoff", "1", providers, components)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        builder = r.TemporalRuntimeBuilder(factories, base_dir=tmp_path)
        queue = "handoff-" + uuid.uuid4().hex
        scope = r.Scope("handoff-service", queue)
        first = await builder.abuild(profile, scope=scope)
        try:
            await first.start_worker(client, task_queue=queue)
            engine = first.create_engine(client, task_queue=queue, activity_timeout=10)
            async with r.Runtime.from_temporal(engine) as runtime:
                handle = await runtime.create_agent(team(max_steps=max_steps)).submit(
                    TASK, command_id="one"
                )
                waiting = await handle.wait(wait_timeout=20)
                assert waiting.snapshot.state == "waiting_approval", waiting
                (item,) = await handle.pending()
                ref = handle.ref
                assert calls == [("intake", TASK), ("billing", CARRY)] and effects == []
                prefix = await collect(handle.stream_tree_updates(follow=False))
                old_release = first.release
        finally:
            await first.aclose()

        second = await builder.abuild(profile, scope=scope)
        try:
            assert second.release == old_release
            await second.start_worker(client, task_queue=queue)
            engine = second.create_engine(client, task_queue=queue, activity_timeout=10)
            async with r.Runtime.from_temporal(engine) as runtime:
                handle = await runtime.aattach(ref)
                recovered = await handle.wait_for_control(wait_timeout=20)
                assert recovered.wait_reason == "control_available"
                assert recovered.controls == (item,)
                owner = await runtime.aattach(r.RunRef.from_dict(item["ref"]))
                result = await owner.approve(
                    item["action_id"], item["digest"], command_id="approve"
                )
                assert result == await owner.approve(
                    item["action_id"],
                    item["digest"],
                    command_id="approve",
                )
                done = await handle.wait_for_control(wait_timeout=20)
                assert done.wait_reason == "state_reached" and done.controls == ()
                assert done.snapshot.state == ("failed" if max_steps == 2 else "succeeded"), done
                if max_steps != 2:
                    assert done.snapshot.result == {"paid": True}
                suffix = await collect(handle.stream_tree_updates(after=prefix[-1].cursor))
                assert len(set(map(key, prefix + suffix))) == len(prefix + suffix)
                assert calls == [("intake", TASK), ("billing", CARRY), ("billing", CARRY)] + (
                    [("intake", RETURN)] if max_steps == 3 else []
                )
                assert len(effects) == 1
                info = await handle.diagnostics()
                children = info.workflow["children"]
                assert [child["member"] for child in children] == ["intake", "billing"] + (
                    ["intake"] if max_steps == 3 else []
                )
                assert len({child["run_id"] for child in children}) == len(children)
                assert info.budget["reserved"] == info.budget["unknown"] == 0
                for workflow_id in [ref.run_id, *(c["run_id"] for c in children)]:
                    history = await client.get_workflow_handle(workflow_id).fetch_history()
                    (tmp_path / f"{workflow_id}.json").write_text(history.to_json())
                    await replay_temporal_history(history, namespace=client.namespace)
        finally:
            await second.aclose()

    asyncio.run(asyncio.wait_for(run(), 75))


def test_actual_handoff_rejects_invalid_input_without_scheduling_receiver(tmp_path):
    async def run():
        from temporalio.client import Client

        calls, effects = [], []
        factories, providers, components = profile_parts(
            calls, make_tools(effects), handoff_input=TASK
        )
        profile = r.TemporalProfile("handoff", "1", providers, components)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "handoff-" + uuid.uuid4().hex
        builder = r.TemporalRuntimeBuilder(factories, base_dir=tmp_path)
        assembly = await builder.abuild(profile, scope=r.Scope("handoff-service", queue))
        try:
            await assembly.start_worker(client, task_queue=queue)
            engine = assembly.create_engine(client, task_queue=queue, activity_timeout=10)
            async with r.Runtime.from_temporal(engine) as runtime:
                broken = team({**ROUTES, "input_schemas": {"billing": {"$ref": "#/$defs/missing"}}})
                with pytest.raises(
                    ValidationError, match="Handoff input Schema.*billing.*reference"
                ):
                    await runtime.create_agent(broken).submit(TASK, command_id="broken-schema")
                assert not calls and not effects
                handle = await runtime.create_agent(team()).submit(TASK, command_id="invalid")
                done = await handle.wait(wait_timeout=20, terminal_only=True)
                assert done.snapshot.state == "failed", done
                assert calls == [("intake", TASK)] and effects == []
                info = await handle.diagnostics()
                assert [child["member"] for child in info.workflow["children"]] == ["intake"]
                assert info.budget["reserved"] == info.budget["unknown"] == 0
                history = await client.get_workflow_handle(handle.ref.run_id).fetch_history()
                await replay_temporal_history(history, namespace=client.namespace)
        finally:
            await assembly.aclose()

    asyncio.run(asyncio.wait_for(run(), 45))


@pytest.mark.parametrize("deployment", [False, True], ids=["ordinary", "deployment"])
def test_actual_session_handoff_binding_preflight_survives_worker_change(tmp_path, deployment):
    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "handoff-session-" + uuid.uuid4().hex
        options = (
            {
                "admission_policy": r.DeploymentAdmissionPolicy(queue, max_active_root_runs=1),
                "deployment_sessions": True,
            }
            if deployment
            else {}
        )
        calls, effects = [], []
        execution, valid, broken = handoff_session_fixture(calls, effects, **options)
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("handoff-session", queue),
            activity_timeout=10,
        )
        repaired = r.TeamSpec("nested", {"handoff": valid})
        match = "Handoff input Schema.*billing.*reference"
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    with pytest.raises(ValidationError, match=match):
                        await host.open_session(broken, "chat", command_id="open")
                    entry = await host.open_session(valid, "chat", command_id="open")
                    with pytest.raises(ValidationError, match=match):
                        await entry.rebind(broken, expected_binding_revision=1, command_id="bad")
                    assert (await entry.status()).binding_revision == 1
                    good = "bad" if deployment else "corrected"
                    rebound = await entry.rebind(
                        repaired, expected_binding_revision=1, command_id=good
                    )
                    assert (await rebound.status()).binding_revision == 2
                    assert not calls and not effects
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    reopened = await host.open_session(valid, "chat", command_id="open")
                    assert reopened.ref == entry.ref
                    replay = await reopened.rebind(
                        repaired, expected_binding_revision=1, command_id=good
                    )
                    assert replay.ref == rebound.ref
                    snapshot = await replay.status()
                    assert snapshot.binding_revision == 2 and snapshot.last_turn_seq == 0
                    assert not calls and not effects
                    history = await client.get_workflow_handle(
                        workflow_id(entry.ref.key)
                    ).fetch_history()
                    (tmp_path / "session-history.json").write_text(history.to_json())
                    await replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 75))


def test_actual_failure_trace_keeps_original_approval_owner_after_worker_change():
    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "handoff-failure-" + uuid.uuid4().hex
        calls, effects = [], []
        execution, handoff, _ = handoff_session_fixture(calls, effects)
        root = r.TeamSpec("parent", {"nested": handoff}, child_budget=20)
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("failure-trace", queue),
            activity_timeout=10,
        )
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(root).submit(TASK, command_id="start")
                    assert (await handle.wait(wait_timeout=25)).snapshot.state == "waiting_approval"
                    assert not await handle.failure_trace()
                    (approval,) = await handle.pending()
                    owner_ref = r.RunRef.from_dict(approval["ref"])
                    owner = await host.aattach(owner_ref)
                    args = (approval["action_id"], approval["digest"])
                    decision = await owner.approve(*args, command_id="decline", approved=False)
                    done = (await handle.wait(wait_timeout=25, terminal_only=True)).snapshot
                    assert done.state == "failed"
                    before = await handle.failure_trace()
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(handle.ref)
                    trace = await handle.failure_trace()
                    assert trace == before and [item.code for item in trace] == [
                        "child_run_failed",
                        "child_run_failed",
                        "approval_rejected",
                    ]
                    assert [item.member for item in trace] == [None, "nested", "billing"]
                    assert trace[-1].ref == owner_ref
                    assert trace[-1].rejected_action_ids == (approval["action_id"],)
                    assert trace[-1].path == tuple(item.ref.run_id for item in trace)
                    owner = await host.aattach(trace[-1].ref)
                    assert (
                        await owner.approve(*args, command_id="decline", approved=False) == decision
                    )
                    assert [member for member, _ in calls] == ["intake", "billing"] and not effects
                    for item in trace:
                        history = await client.get_workflow_handle(item.ref.run_id).fetch_history()
                        await replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 85))
