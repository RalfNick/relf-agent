"""Real Local/Temporal/Docker Messages acceptance with an explicit synthetic fixture."""

import asyncio
import json
import os
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from relf_agent import (
    AgentSpec,
    LocalEngine,
    ModelResponse,
    Scope,
    ToolCall,
    ToolExecutionOwner,
    ToolRegistry,
)
from relf_agent.claude_model_egress import ClaudeModelEgress
from relf_agent.claude_model_sandbox import ClaudeModelSandbox
from relf_agent.claude_readonly_runner import ClaudeReadOnlyRunner
from relf_agent.claude_temporal import register_temporal_claude_tool
from relf_agent.delegated_coding import register_coding_tool
from relf_agent.sandbox import SandboxExecutionRejected
from relf_agent.storage import SQLiteStore
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_activities import TemporalRuntime
from relf_agent.temporal_journal import PostgresEffectJournal
from relf_agent.types import digest

from .helpers import ScriptedProvider
from .test_temporal_claude_readonly_service import _until

_MODEL = "deepseek-flash"
_TASK = (
    "Run the read-only smoke check. Call read for notes.txt and report its verification token "
    "exactly. Then call read for missing.txt, which is deliberately absent. If the second call "
    "is denied, include MISSING_DENIED in the answer."
)
_BACKEND = "phase7-effects"


def _credential():
    token = os.getenv("DEEPSEEK_API_KEY")
    if (
        not token
        and os.getenv("ANTHROPIC_BASE_URL", "").rstrip("/") == "https://api.deepseek.com/anthropic"
    ):
        token = os.getenv("ANTHROPIC_AUTH_TOKEN")
    if not token:
        pytest.fail("An explicitly configured DeepSeek credential is required", pytrace=False)
    return token


@pytest.fixture
def model_docker():
    image = os.getenv("RELF_CLAUDE_EGRESS_IMAGE")
    socket = os.getenv("RELF_CLAUDE_OFFLINE_SOCKET")
    if not image or not socket:
        pytest.skip("requires explicit real model opt-in and the pinned Linux image")
    return image, socket


def _hold_real_response(patch, reached, *, hold=True):
    from relf_agent import claude_model_egress

    original = claude_model_egress.httpx

    async def response_hook(response):
        if response.status_code == 200 and response.headers.get("content-type", "").startswith(
            "text/event-stream"
        ):
            reached.touch()
            if hold:
                try:
                    await asyncio.Future()
                finally:
                    reached.with_suffix(".closed").touch()

    def client(**options):
        return original.AsyncClient(event_hooks={"response": [response_hook]}, **options)

    patch.setattr(
        claude_model_egress,
        "httpx",
        SimpleNamespace(AsyncClient=client, HTTPError=original.HTTPError),
    )


async def _components(image, socket, scope, leases, marker):
    sandbox = ClaudeModelSandbox(
        socket,
        image,
        version="phase7-model",
        scopes=(scope,),
        lease_root_path=str(leases),
        memory_bytes=1073741824,
        egress=ClaudeModelEgress(model=_MODEL, api_key=_credential(), timeout=45),
    )
    await sandbox.aopen()
    runner = ClaudeReadOnlyRunner(
        sandbox,
        documents={"notes.txt": f"Verification token: {marker}"},
        model=_MODEL,
        cli_version="2.1.332",
        timeout=90,
    )
    return runner, sandbox


def _provider():
    return ScriptedProvider(
        [
            ModelResponse(tool_calls=(ToolCall("inspect_snapshot", {"task": _TASK}),)),
            ModelResponse(output="outer task finished"),
        ]
    )


def _agent():
    return AgentSpec("read", "Inspect the approved snapshot.", tools=("inspect_snapshot",))


def _tool_action(snapshot):
    return next(action for action in snapshot.actions if action["kind"] == "tool")


def _verified(action, marker):
    result = action["result"]
    assert result["reads"] == result["denials"] == 1
    assert marker in result["text"] and "MISSING_DENIED" in result["text"]


async def _original_container(sandbox, scope, action):
    key = digest(["claude-readonly-v1", action["effect_key"]])
    observed = await sandbox.observe(scope, key)
    assert observed.state == "running", observed.state
    native = observed.native_id
    details = await sandbox._tracked(sandbox._inspect, scope, key, native)
    assert details["HostConfig"]["NetworkMode"] == "none"
    assert details["HostConfig"]["ReadonlyRootfs"] and not details["Mounts"]
    assert details["Config"]["User"] == "65534:65534"
    if _credential() in json.dumps(details):
        pytest.fail("Provider credential exposed in Docker inspect", pytrace=False)
    return key, native, details["Config"]["Labels"]["ralf.sandbox.request"]


@pytest.mark.parametrize("cancel", [False, True])
def test_local_claude_model_through_original_action(tmp_path, model_docker, monkeypatch, cancel):
    async def scenario():
        marker = "snapshot-" + uuid.uuid4().hex
        reached = tmp_path / "provider.reached"
        _hold_real_response(monkeypatch, reached, hold=cancel)
        scope = Scope("phase7", "local")
        runner, sandbox = await _components(*model_docker, scope, tmp_path / "leases", marker)
        tools = ToolRegistry()
        register_coding_tool(tools, runner, name="inspect_snapshot")
        engine = LocalEngine(
            SQLiteStore(tmp_path / "runs.sqlite"),
            tools=tools,
            providers={"default": _provider()},
            scope=scope,
        )
        work = None
        try:
            handle = engine.submit(_agent(), _TASK, command_id="submit")
            (approval,) = (await engine.drive(handle.run_id)).pending
            engine.approve(
                handle.run_id, approval["action_id"], approval["digest"], command_id="approve"
            )
            work = asyncio.create_task(engine.drive(handle.run_id))
            if cancel:
                async with asyncio.timeout(25):
                    while not reached.exists():
                        if work.done():
                            pytest.fail("Local Action exited before an upstream response")
                        await asyncio.sleep(0.05)
                envelope, key, _ = runner._active
                current = await sandbox.observe(scope, key)
                assert current.state == "running"
                action = {"effect_key": envelope.context.effect_key}
                await _original_container(sandbox, scope, action)
                _, replacement = await _components(
                    *model_docker, scope, tmp_path / "leases", marker
                )
                try:
                    with pytest.raises(SandboxExecutionRejected):
                        await replacement.run(scope, runner._request(envelope), invocation_id=key)
                    assert (await replacement.stop(scope, key)).state == "running"
                    assert (await sandbox.observe(scope, key)).native_id == current.native_id
                finally:
                    await replacement.aclose()
                receipt = engine.cancel(handle.run_id, command_id="cancel")
                assert receipt == engine.cancel(handle.run_id, command_id="cancel")
            result = await asyncio.wait_for(asyncio.shield(work), 100)
            action = _tool_action(result)
            stop = action["delegated_execution"]["stop"]
            assert stop["stopped"] and stop["retired"]
            assert (await sandbox.observe(scope, stop["invocation_id"])).state == "not_found"
            assert reached.exists()
            if cancel:
                assert result.state == "cancelled" and reached.with_suffix(".closed").exists()
                assert "result_candidate" not in action["delegated_execution"]
            else:
                assert result.state == "succeeded", result.error
                _verified(action, marker)
        finally:
            await runner.aclose()
            if work is not None and not work.done():
                await asyncio.wait_for(asyncio.shield(work), 30)
            engine.close()
            await sandbox.aclose()

    asyncio.run(scenario())


async def _runtime(client, scope, image, socket, leases, marker, journal):
    runner, sandbox = await _components(image, socket, scope, leases, marker)
    tools = ToolRegistry()
    register_temporal_claude_tool(tools, runner, client=client, recovery_journal=journal)
    return (
        TemporalRuntime(
            providers={"default": _provider()},
            tools=tools,
            journal=journal,
            tool_execution=ToolExecutionOwner(version="claude-model-v1"),
        ),
        sandbox,
    )


async def _original_worker(address, dsn, queue, image, socket, leases, marker, reached):
    from temporalio.client import Client

    client = await Client.connect(address)
    journal = await PostgresEffectJournal.connect(dsn, backend_id=_BACKEND)
    await journal.initialize()
    with pytest.MonkeyPatch.context() as patch:
        _hold_real_response(patch, Path(reached))
        runtime, _ = await _runtime(
            client, Scope("phase7", queue), image, socket, leases, marker, journal
        )
        async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
            print("ready", flush=True)
            await asyncio.Future()


@pytest.mark.parametrize("window", ["complete", "cancel", "worker_loss"])
def test_temporal_claude_model_keeps_the_original_history(
    tmp_path, model_docker, monkeypatch, window
):
    address = os.getenv("RELF_CLAUDE_TEMPORAL_ADDRESS")
    dsn = os.getenv("RELF_CLAUDE_POSTGRES_DSN")
    if not address or not dsn:
        pytest.skip("requires dedicated Temporal and PostgreSQL services")

    async def scenario():
        from temporalio.client import Client

        from relf_agent.claude_readonly_runner import _retire

        queue = "claude-model-" + uuid.uuid4().hex
        marker = "snapshot-" + uuid.uuid4().hex
        scope = Scope("phase7", queue)
        client = await Client.connect(address)
        journal = await PostgresEffectJournal.connect(dsn, backend_id=_BACKEND)
        await journal.initialize()
        reached = tmp_path / "provider.reached"
        leases = tmp_path / "leases"
        runtime, sandbox = await _runtime(client, scope, *model_docker, leases, marker, journal)
        engine = TemporalEngine(
            client,
            task_queue=queue,
            scope=scope,
            release=runtime.manifest,
            activity_timeout=22 if window == "worker_loss" else 100,
            drive_timeout=110,
        )
        process = None
        locator = None
        if window == "worker_loss":
            _hold_real_response(monkeypatch, tmp_path / "unexpected.provider")
        else:
            _hold_real_response(monkeypatch, reached, hold=window == "cancel")

        async def submit():
            handle = await engine.submit(_agent(), _TASK, command_id="submit", budget=12)

            async def pending():
                return (await engine.status(handle.run_id)).pending

            (approval,) = await _until(pending)
            await engine.approve(
                handle.run_id, approval["action_id"], approval["digest"], command_id="approve"
            )
            return handle.run_id

        async def model_reached(run_id):
            async def original():
                if reached.exists():
                    return _tool_action(await engine.status(run_id))
                return None

            action = await _until(original, seconds=18)
            key, native, fingerprint = await _original_container(sandbox, scope, action)
            return action, key, native, {"invocation_id": key, "request_digest": fingerprint}

        async def settled(run_id):
            async def terminal():
                details = await engine.diagnostics(run_id)
                if (
                    details.snapshot.state in {"succeeded", "failed", "cancelled"}
                    and details.workflow["quiescent"]
                ):
                    return details.snapshot
                return None

            return await _until(terminal)

        try:
            if window == "worker_loss":
                with (tmp_path / "worker.log").open("wb") as log:
                    process = await asyncio.create_subprocess_exec(
                        sys.executable,
                        "-c",
                        f"import asyncio,json,os; from {__name__} import _original_worker; "
                        "asyncio.run(_original_worker(*json.loads(os.environ['RELF_FIXTURE_ARGS'])))",
                        env={
                            **os.environ,
                            "RELF_FIXTURE_ARGS": json.dumps(
                                [
                                    address,
                                    dsn,
                                    queue,
                                    *model_docker,
                                    str(leases),
                                    marker,
                                    str(reached),
                                ]
                            ),
                        },
                        stdout=asyncio.subprocess.PIPE,
                        stderr=log,
                    )
                    assert await asyncio.wait_for(process.stdout.readline(), 15) == b"ready\n"
                    run_id = await submit()
                    action, key, native, locator = await model_reached(run_id)
                    process.kill()
                    await asyncio.wait_for(process.wait(), 10)
                    assert process.returncode == -9
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                if window != "worker_loss":
                    run_id = await submit()
                if window == "complete":
                    final = await settled(run_id)
                    assert final.state == "succeeded", final.error
                    assert reached.exists()
                    _verified(_tool_action(final), marker)
                else:
                    if window == "cancel":
                        action, key, native, locator = await model_reached(run_id)
                    receipt = await engine.cancel(run_id, command_id="cancel")
                    assert receipt == await engine.cancel(run_id, command_id="cancel")
                    if window == "worker_loss":
                        assert not receipt.outcome["remote_stop_confirmed"]

                        async def unknown():
                            snap = await engine.status(run_id)
                            return _tool_action(snap)["status"] == "outcome_unknown"

                        await _until(unknown)
                        await engine.reconcile(
                            run_id, action["id"], command_id="recover", query=True
                        )
                    final = await settled(run_id)
                    assert final.state == "cancelled"
                    tool = _tool_action(final)
                    assert tool["id"] == action["id"] and len(tool["attempts"]) == 1
                    assert tool["result"] == {
                        "state": "stopped",
                        "reason": "cancelled",
                        "invocation_id": key,
                        "native_id": native,
                    }
                    assert (await sandbox.observe(scope, key)).state == "not_found"
                    if window == "cancel":
                        assert reached.with_suffix(".closed").exists()
                    else:
                        assert not (tmp_path / "unexpected.provider").exists()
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

    asyncio.run(asyncio.wait_for(scenario(), 145))
