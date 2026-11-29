"""Real History, PostgreSQL and fixed offline Claude image; task-owned services."""

import asyncio
import os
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
from relf_agent.errors import NotFound
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_activities import TemporalRuntime
from relf_agent.temporal_journal import PostgresEffectJournal

from .fixtures.claude_offline_backend import FINAL_TEXT, MODEL
from .helpers import ScriptedProvider
from .test_claude_readonly_docker import _reached_fixture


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
