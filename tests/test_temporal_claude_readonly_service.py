"""Real History, PostgreSQL and fixed offline Claude image; task-owned services."""

import asyncio
import json
import os
import sys
import uuid

import pytest

from relf_agent import (
    AgentSpec,
    DockerSandbox,
    GraphNode,
    GraphWorkflowSpec,
    ModelResponse,
    Scope,
    ToolCall,
    ToolExecutionOwner,
    ToolRegistry,
)
from relf_agent.claude_readonly_runner import ClaudeReadOnlyRunner
from relf_agent.errors import NotFound, ValidationError
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_activities import TemporalRuntime
from relf_agent.temporal_journal import PostgresEffectJournal

from .fixtures.claude_offline_backend import FINAL_TEXT, MODEL
from .helpers import ScriptedProvider
from .test_claude_readonly_docker import _reached_fixture

_CRASH_TASK = "wait for offline cancellation"


async def _crash_runtime(client, scope, image, socket, leases, journal):
    from relf_agent.claude_temporal import register_temporal_claude_tool

    sandbox = DockerSandbox(
        socket,
        image,
        version="phase6",
        scopes=(scope,),
        memory_bytes=1073741824,
        lease_root_path=leases,
    )
    await sandbox.aopen()
    runner = ClaudeReadOnlyRunner(
        sandbox,
        documents={"notes.txt": "visible fixture"},
        model=MODEL,
        cli_version="2.1.332",
        timeout=90,
    )
    tools = ToolRegistry()
    register_temporal_claude_tool(tools, runner, client=client, recovery_journal=journal)
    runtime = TemporalRuntime(
        providers={
            "default": ScriptedProvider(
                [
                    ModelResponse(
                        tool_calls=(ToolCall("inspect_snapshot", {"task": _CRASH_TASK}),)
                    ),
                ]
            )
        },
        tools=tools,
        journal=journal,
        tool_execution=ToolExecutionOwner(version="claude-2"),
    )
    return runtime, sandbox


async def _crash_worker(address, dsn, queue, image, socket, leases):
    from temporalio.client import Client

    client = await Client.connect(address)
    journal = await PostgresEffectJournal.connect(dsn, backend_id="phase6-effects")
    await journal.initialize()
    runtime, _ = await _crash_runtime(
        client, Scope("phase6", queue), image, socket, leases, journal
    )
    async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
        print("worker ready", flush=True)
        await asyncio.Future()


@pytest.mark.parametrize("window", ["running", "removed_with_proof", "removed_without_proof"])
def test_temporal_claude_replacement_worker_only_retires_original(tmp_path, window):
    names = (
        "RELF_CLAUDE_TEMPORAL_ADDRESS",
        "RELF_CLAUDE_POSTGRES_DSN",
        "RELF_CLAUDE_OFFLINE_IMAGE",
        "RELF_CLAUDE_OFFLINE_SOCKET",
    )
    address, dsn, image, socket = [os.getenv(name) for name in names]
    if not all((address, dsn, image, socket)):
        pytest.skip("requires the dedicated local Temporal, PostgreSQL and fixed Claude image")

    async def scenario():
        from temporalio.client import Client

        from relf_agent.claude_readonly_runner import _retire
        from relf_agent.types import digest

        client = await Client.connect(address)
        queue = "claude-crash-" + uuid.uuid4().hex
        scope = Scope("phase6", queue)
        journal = await PostgresEffectJournal.connect(dsn, backend_id="phase6-effects")
        await journal.initialize()
        leases = str(tmp_path / "leases")
        runtime, sandbox = await _crash_runtime(client, scope, image, socket, leases, journal)
        engine = TemporalEngine(
            client,
            task_queue=queue,
            scope=scope,
            release=runtime.manifest,
            activity_timeout=20,
            drive_timeout=40,
        )
        module = __name__
        process = None
        locator = None
        try:
            with (tmp_path / "original-worker.log").open("wb") as diagnostics:
                process = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-c",
                    f"import asyncio, json, os; from {module} import _crash_worker; "
                    "asyncio.run(_crash_worker(*json.loads(os.environ['RELF_FIXTURE_ARGS'])))",
                    env={
                        **os.environ,
                        "RELF_FIXTURE_ARGS": json.dumps(
                            [address, dsn, queue, image, socket, leases]
                        ),
                    },
                    stdout=asyncio.subprocess.PIPE,
                    stderr=diagnostics,
                )
                assert await asyncio.wait_for(process.stdout.readline(), 15) == b"worker ready\n"
                handle = await engine.submit(
                    AgentSpec("read", "Inspect", tools=("inspect_snapshot",)),
                    _CRASH_TASK,
                    command_id="submit",
                    budget=12,
                )
                run_id = handle.run_id

                async def pending():
                    return (await engine.status(run_id)).pending

                (approval,) = await _until(pending)
                await engine.approve(
                    run_id, approval["action_id"], approval["digest"], command_id="approve"
                )

                async def reached():
                    snapshot = await engine.status(run_id)
                    action = next(a for a in snapshot.actions if a["id"] == approval["action_id"])
                    key = digest(["claude-readonly-v1", action["effect_key"]])
                    observed = await sandbox.observe(scope, key)
                    if observed.state == "running" and await sandbox._tracked(
                        _reached_fixture, sandbox, scope, key, observed.native_id
                    ):
                        return key, observed.native_id
                    return None

                key, native_id = await _until(reached)
                existing = await sandbox._tracked(sandbox._inspect, scope, key, native_id)
                locator = {
                    "invocation_id": key,
                    "request_digest": existing["Config"]["Labels"]["ralf.sandbox.request"],
                }
                process.kill()
                await asyncio.wait_for(process.wait(), 10)
                assert process.returncode == -9
                assert (await sandbox.observe(scope, key)).native_id == native_id

            if window == "removed_without_proof":
                # Simulate deletion by an operator without recording trustworthy native evidence.
                await sandbox._tracked(_retire, sandbox, scope, locator)
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                receipt = await engine.cancel(run_id, command_id="cancel")
                assert not receipt.outcome["remote_stop_confirmed"]

                async def unknown():
                    details = await engine.diagnostics(run_id)
                    action = next(
                        a for a in details.snapshot.actions if a["id"] == approval["action_id"]
                    )
                    return details if action["status"] == "outcome_unknown" else None

                before = await _until(unknown)
                (owner,) = before.workflow["tool_executions"]
                assert not owner["execution_stopped"]
                with pytest.raises(ValidationError):
                    await engine.reconcile(
                        run_id, approval["action_id"], {"state": "stopped"}, command_id="manual"
                    )
                if window == "removed_with_proof":
                    from relf_agent.claude_temporal_recovery import _retire_original

                    (attempt,) = next(
                        a["attempts"]
                        for a in before.snapshot.actions
                        if a["id"] == approval["action_id"]
                    )
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    event = next(
                        e.activity_task_scheduled_event_attributes
                        for e in history.events
                        if e.HasField("activity_task_scheduled_event_attributes")
                        and e.activity_task_scheduled_event_attributes.activity_id == attempt["id"]
                    )
                    (original,) = await client.data_converter.decode(event.input.payloads)
                    envelope, _ = runtime._envelope(original)
                    proof = {
                        name: original[name]
                        for name in ("scope", "action_id", "release_digest", "execution_epoch")
                    } | {
                        "request_digest": digest(original),
                        "invocation_id": owner["invocation_id"],
                    }
                    # Cut after native retirement and before any result or History update.
                    async with asyncio.timeout(5):
                        previous = await PostgresEffectJournal.connect(
                            dsn, backend_id="phase6-effects"
                        )
                        try:
                            await previous.initialize()
                            assert (
                                await _retire_original(sandbox, previous, envelope, locator, proof)
                                == native_id
                            )
                        finally:
                            await previous.aclose()
                    assert await journal.observation(envelope) is None
                    assert (await sandbox.observe(scope, key)).state == "not_found"
                receipt = await engine.reconcile(
                    run_id, approval["action_id"], query=True, command_id="recover"
                )
                assert receipt == await engine.reconcile(
                    run_id, approval["action_id"], query=True, command_id="recover"
                )

                async def reconciled():
                    details = await engine.diagnostics(run_id)
                    if not details.workflow["reconciliation_pending"]:
                        return details
                    return None

                after = await _until(reconciled)
                action = next(a for a in after.snapshot.actions if a["id"] == approval["action_id"])
                (recovered,) = after.workflow["tool_executions"]
                assert recovered["invocation_id"] == owner["invocation_id"]
                assert len(action["attempts"]) == 1
                assert after.snapshot.state == "cancelled"
                assert (await sandbox.observe(scope, key)).state == "not_found"
                if window == "removed_without_proof":
                    assert not after.workflow["quiescent"]
                    assert not recovered["execution_stopped"]
                    assert action["status"] == "outcome_unknown"
                else:
                    assert after.workflow["quiescent"], after
                    assert recovered["execution_stopped"]
                    assert action["result"] == {
                        "state": "stopped",
                        "reason": "cancelled",
                        "invocation_id": key,
                        "native_id": native_id,
                    }
                history = await client.get_workflow_handle(run_id).fetch_history()
                (tmp_path / f"{run_id}.history.json").write_text(history.to_json())
                await replay_temporal_history(history, namespace=client.namespace)
        finally:
            if process is not None and process.returncode is None:
                process.kill()
                await process.wait()
            if locator is not None:
                await sandbox._tracked(_retire, sandbox, scope, locator)
            await engine.aclose()
            await sandbox.aclose()
            await journal.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 100))


async def _until(callback, *, seconds=65):
    async with asyncio.timeout(seconds):
        for _ in range(1300):
            value = await callback()
            if value:
                return value
            await asyncio.sleep(0.05)
    raise AssertionError("Original History did not reach its expected phase")


@pytest.mark.parametrize("cancel_parent", [False, True])
def test_temporal_claude_readonly_result_and_parent_cancel_replay(tmp_path, cancel_parent):
    names = (
        "RELF_CLAUDE_TEMPORAL_ADDRESS",
        "RELF_CLAUDE_POSTGRES_DSN",
        "RELF_CLAUDE_OFFLINE_IMAGE",
        "RELF_CLAUDE_OFFLINE_SOCKET",
    )
    address, dsn, image, socket = [os.getenv(name) for name in names]
    if not all((address, dsn, image, socket)):
        pytest.skip("requires the dedicated local Temporal, PostgreSQL and fixed Claude image")

    async def scenario():
        from temporalio.client import Client

        from relf_agent.claude_temporal import register_temporal_claude_tool

        client = await Client.connect(address)
        task_queue = "claude-readonly-" + uuid.uuid4().hex
        scope = Scope("phase5", task_queue)
        journal = await PostgresEffectJournal.connect(dsn, backend_id="phase5-effects")
        await journal.initialize()
        sandbox = DockerSandbox(
            socket,
            image,
            version="phase5-temporal",
            scopes=(scope,),
            memory_bytes=1073741824,
            lease_root_path=str(tmp_path / "leases"),
        )
        await sandbox.aopen()
        runner = ClaudeReadOnlyRunner(
            sandbox,
            documents={"notes.txt": "visible fixture"},
            model=MODEL,
            cli_version="2.1.332",
            timeout=90,
        )
        registry = ToolRegistry()
        adapter = register_temporal_claude_tool(
            registry, runner, client=client, name="inspect_snapshot"
        )
        task = "wait for offline cancellation" if cancel_parent else "inspect offline snapshot"
        runtime = TemporalRuntime(
            providers={
                "default": ScriptedProvider(
                    [
                        ModelResponse(tool_calls=(ToolCall("inspect_snapshot", {"task": task}),)),
                        ModelResponse(output="outer task finished"),
                    ]
                )
            },
            tools=registry,
            journal=journal,
            tool_execution=ToolExecutionOwner(version="claude-1"),
        )
        engine = TemporalEngine(
            client,
            task_queue=task_queue,
            scope=scope,
            release=runtime.orchestration_release if cancel_parent else runtime.manifest,
            activity_timeout=100,
            drive_timeout=100,
        )
        agent = AgentSpec("read", "Inspect the approved snapshot.", tools=("inspect_snapshot",))
        spec = (
            GraphWorkflowSpec("inspect-parent", (GraphNode("read", agent=agent),))
            if cancel_parent
            else agent
        )
        try:
            async with build_temporal_worker(client, task_queue=task_queue, runtime=runtime):
                handle = await engine.submit(spec, task, command_id="submit", budget=16)
                run_id = handle.run_id

                async def pending():
                    owner = run_id
                    if cancel_parent:
                        details = await engine.diagnostics(run_id)
                        child = next(iter(details.workflow.get("children", [])), None)
                        if child is None:
                            return None
                        owner = child["run_id"]
                    try:
                        snap = await engine.status(owner)
                    except NotFound:
                        if owner == run_id:
                            raise
                        return None  # Parent records the original child before it starts.
                    return (owner, snap.pending[0]) if snap.pending else None

                owner_id, approval = await _until(pending)
                receipt = await engine.approve(
                    owner_id, approval["action_id"], approval["digest"], command_id="approve"
                )
                assert receipt == await engine.approve(
                    owner_id, approval["action_id"], approval["digest"], command_id="approve"
                )

                async def reached():
                    key = adapter.active_invocation
                    if key is None:
                        return None
                    observation = await sandbox.observe(scope, key)
                    if observation.state == "running" and await sandbox._tracked(
                        _reached_fixture, sandbox, scope, key, observation.native_id
                    ):
                        return key
                    return None

                if cancel_parent:
                    invocation = await _until(reached)
                    cancel = await engine.cancel(run_id, command_id="cancel-parent")
                    assert cancel == await engine.cancel(run_id, command_id="cancel-parent")

                async def settled():
                    if cancel_parent:
                        details = await engine.diagnostics(run_id)
                        if not details.workflow["quiescent"]:
                            return None
                        return details.snapshot
                    snap = await engine.status(run_id)
                    return snap if snap.state in {"succeeded", "failed", "cancelled"} else None

                settled = await _until(settled)
                if cancel_parent:
                    assert settled.state == "cancelled"
                    child = await engine.status(owner_id)
                    assert child.state == "cancelled"
                    assert (await sandbox.observe(scope, invocation)).state == "not_found"
                    action = next(a for a in child.actions if a["kind"] == "tool")
                    assert action["result"] == {
                        "state": "stopped",
                        "reason": "cancelled",
                        "invocation_id": invocation,
                        "native_id": action["result"]["native_id"],
                    }
                    assert len(action["result"]["native_id"]) == 64
                else:
                    assert settled.state == "succeeded"
                    action = next(a for a in settled.actions if a["kind"] == "tool")
                    assert action["result"] == {"text": FINAL_TEXT, "reads": 1, "denials": 1}
                assert adapter.active_invocation is None
                for original in set((run_id, owner_id)):
                    history = await client.get_workflow_handle(original).fetch_history()
                    (tmp_path / f"{original}.history.json").write_text(history.to_json())
                    await replay_temporal_history(history, namespace=client.namespace)
                assert adapter.active_invocation is None
        finally:
            await engine.aclose()
            await sandbox.aclose()
            await journal.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 150))
