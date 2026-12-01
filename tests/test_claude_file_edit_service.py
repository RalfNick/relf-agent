"""Real Claude staging and Workspace publication with temporary Local/Temporal authorities."""

import asyncio
import json
import os
import sqlite3
import sys
import uuid
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import pytest

from relf_agent import (
    FileSystemWritableWorkspace,
    LocalEngine,
    Scope,
    SQLiteStore,
    ToolExecutionOwner,
)
from relf_agent.claude_file_edit import ClaudeFileEdit, capture_claude_file_baseline
from relf_agent.claude_model_egress import ClaudeModelEgress
from relf_agent.claude_model_sandbox import ClaudeFileSandbox
from relf_agent.claude_readonly_runner import _retire
from relf_agent.errors import ValidationError
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_activities import TemporalRuntime
from relf_agent.temporal_journal import PostgresEffectJournal

from .test_claude_model_service import _credential, _hold_real_response, _original_container
from .test_temporal_claude_readonly_service import _until

_TARGET = "settings.txt"
_BEFORE = "setting=before\nkeep=unchanged\n"
_AFTER = "setting=approved\nkeep=unchanged\n"
_TASK = "Change setting=before to setting=approved. Keep the other line and the final newline."
_DRAFT = "claude_file_draft"
_PUBLISH = "workspace_write_text"
_JOURNAL = "phase8-effects"


@pytest.fixture
def model_docker():
    image = os.getenv("RELF_CLAUDE_FILE_IMAGE")
    socket = os.getenv("RELF_CLAUDE_OFFLINE_SOCKET")
    if not image or not socket:
        pytest.skip("requires explicit real model opt-in and the pinned Claude image")
    return image, socket


def _workspace(root, scope):
    return FileSystemWritableWorkspace(root, version="phase8-workspace", scopes=(scope,))


async def _sandbox(model_docker, scope, leases):
    port = ClaudeFileSandbox(
        model_docker[1],
        model_docker[0],
        version="phase8-file",
        scopes=(scope,),
        lease_root_path=str(leases),
        memory_bytes=1073741824,
        egress=ClaudeModelEgress(model="deepseek-flash", api_key=_credential(), timeout=45),
    )
    await port.aopen()
    return port


def _receipts(root):
    with closing(sqlite3.connect(root / ".ralf/workspace-writes/journal.sqlite")) as connection:
        return connection.execute(
            "SELECT count(*) FROM workspace_write_effects WHERE receipt IS NOT NULL"
        ).fetchone()[0]


def _pending(value, tool):
    return next((item for item in value.pending if item["tool"] == tool), None)


def _action(value, tool):
    return next((item for item in value.actions if item.get("tool") == tool), None)


def _verify_preview(edit, status, baseline):
    pending = _pending(status, _PUBLISH)
    review = edit.preview(status)
    assert review["run_id"] == status.run_id
    assert review["action_id"] == pending["action_id"] and review["digest"] == pending["digest"]
    assert (
        review["path"] == _TARGET and review["expected_version"] == baseline["snapshot"]["version"]
    )
    assert "-setting=before\n+setting=approved\n keep=unchanged\n" in review["diff"]
    assert pending["arguments"]["text"] == _AFTER
    for changes in ({"path": "other.txt"}, {"text": "forged review bytes"}):
        forged = {**pending, "arguments": {**pending["arguments"], **changes}}
        with pytest.raises(ValidationError):
            edit.preview(replace(status, pending=(forged,)))
    return review


@pytest.mark.parametrize("mode", ["publish", "reject", "cancel", "stale", "reject_draft"])
def test_local_claude_file_review_and_original_publication(
    tmp_path, model_docker, monkeypatch, mode
):
    async def scenario():
        root = tmp_path / "workspace"
        root.mkdir()
        target = root / _TARGET
        target.write_text(_BEFORE)
        scope = Scope("phase8", "local")
        reached = tmp_path / "provider.reached"
        _hold_real_response(monkeypatch, reached, hold=False)
        files = _workspace(root, scope)
        baseline = capture_claude_file_baseline(files, scope, _TARGET)
        sandbox = await _sandbox(model_docker, scope, tmp_path / "leases")
        edit = ClaudeFileEdit(sandbox, files, baseline)
        engine = LocalEngine(
            SQLiteStore(tmp_path / "runs.sqlite"),
            scope=scope,
            providers=edit.providers,
            tools=await edit.tool_registry(),
        )
        try:
            run = engine.submit(edit.definition, _TASK, command_id="submit").run_id
            draft = _pending(await engine.drive(run), _DRAFT)
            assert draft is not None and not reached.exists()
            engine.approve(
                run,
                draft["action_id"],
                draft["digest"],
                approved=mode != "reject_draft",
                command_id="draft",
            )
            review_state = await engine.drive(run)
            if mode == "reject_draft":
                assert review_state.state == "failed" and not reached.exists()
                assert target.read_text() == _BEFORE and _receipts(root) == 0
                return
            publish = _pending(review_state, _PUBLISH)
            assert publish is not None, review_state
            review = _verify_preview(edit, review_state, baseline)
            assert reached.exists() and target.read_text() == _BEFORE and _receipts(root) == 0
            staged = _action(review_state, _DRAFT)["delegated_execution"]["stop"]
            assert (await sandbox.observe(scope, staged["invocation_id"])).state == "not_found"
            if mode == "stale":
                files.write_text(
                    scope,
                    _TARGET,
                    "intervening\n",
                    expected_version=review["expected_version"],
                    effect_key="other-approved-write",
                )
            receipt = engine.approve(
                run,
                review["action_id"],
                review["digest"],
                approved=mode != "reject",
                command_id="publish",
            )
            assert receipt == engine.approve(
                run,
                review["action_id"],
                review["digest"],
                approved=mode != "reject",
                command_id="publish",
            )
            if mode == "cancel":
                engine.cancel(run, command_id="cancel-before-publish")
            final = await engine.drive(run)
            if mode == "publish":
                assert final.state == "succeeded", final.error
                assert final.result["sha256"] == review["sha256"]
                assert target.read_text() == _AFTER and _receipts(root) == 1
                assert files.query_write(scope, final.result["effect_key"]) == final.result
            elif mode == "stale":
                assert final.state in {"failed", "waiting_reconciliation"}
                assert target.read_text() == "intervening\n" and _receipts(root) == 1
            else:
                assert final.state == ("cancelled" if mode == "cancel" else "failed")
                assert target.read_text() == _BEFORE and _receipts(root) == 0
        finally:
            await edit.aclose()
            engine.close()
            await sandbox.aclose()
            files.close()

    asyncio.run(asyncio.wait_for(scenario(), 115))


async def _registered(client, journal, sandbox, files, baseline):
    edit = ClaudeFileEdit(sandbox, files, baseline)
    tools = await edit.tool_registry(temporal_client=client, recovery_journal=journal)
    return edit, TemporalRuntime(
        providers=edit.providers,
        tools=tools,
        journal=journal,
        tool_execution=ToolExecutionOwner(version="claude-file-edit-1"),
    )


async def _worker(address, dsn, queue, image, socket, leases, root, baseline, reached, hold):
    from temporalio.client import Client

    client = await Client.connect(address)
    journal = await PostgresEffectJournal.connect(dsn, backend_id=_JOURNAL)
    await journal.initialize()
    scope = Scope("phase8", queue)
    files = _workspace(root, scope)
    sandbox = await _sandbox((image, socket), scope, leases)
    with pytest.MonkeyPatch.context() as patch:
        _hold_real_response(patch, Path(reached), hold=hold)
        _, runtime = await _registered(client, journal, sandbox, files, baseline)
        async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
            print("ready", flush=True)
            await asyncio.Future()


@pytest.mark.parametrize("mode", ["publish", "reject", "cancel", "worker_loss"])
def test_temporal_claude_file_edit_retains_original_approval_and_history(
    tmp_path, model_docker, monkeypatch, mode
):
    address = os.getenv("RELF_CLAUDE_TEMPORAL_ADDRESS")
    dsn = os.getenv("RELF_CLAUDE_POSTGRES_DSN")
    if not address or not dsn:
        pytest.skip("requires local Temporal and PostgreSQL")

    async def scenario():
        from temporalio.client import Client

        root = tmp_path / "workspace"
        root.mkdir()
        target = root / _TARGET
        target.write_text(_BEFORE)
        queue = "claude-file-" + uuid.uuid4().hex
        scope = Scope("phase8", queue)
        client = await Client.connect(address)
        journal = await PostgresEffectJournal.connect(dsn, backend_id=_JOURNAL)
        await journal.initialize()
        reached = tmp_path / "provider.reached"
        leases = tmp_path / "leases"
        files = _workspace(root, scope)
        # Rehydrate this exact baseline when we open the replacement Worker.
        baseline = json.loads(json.dumps(capture_claude_file_baseline(files, scope, _TARGET)))
        sandbox = await _sandbox(model_docker, scope, leases)
        edit, runtime = await _registered(client, journal, sandbox, files, baseline)
        definition = edit.definition
        engine = TemporalEngine(
            client,
            task_queue=queue,
            scope=scope,
            release=runtime.manifest,
            activity_timeout=22 if mode == "worker_loss" else 100,
            drive_timeout=110,
        )
        process = None
        locator = None

        async def submit():
            run = (await engine.submit(definition, _TASK, command_id="submit", budget=16)).run_id

            async def pending():
                return _pending(await engine.status(run), _DRAFT)

            item = await _until(pending)
            await engine.approve(run, item["action_id"], item["digest"], command_id="draft")
            return run

        async def review(run):
            async def pending():
                status = await engine.status(run)
                return status if _pending(status, _PUBLISH) else None

            return await _until(pending)

        async def active(run):
            async def inspect():
                if reached.exists():
                    return _action(await engine.status(run), _DRAFT)
                return None

            action = await _until(inspect, seconds=18)
            key, native, fingerprint = await _original_container(sandbox, scope, action)
            return action, key, native, {"invocation_id": key, "request_digest": fingerprint}

        async def settled(run):
            async def final():
                value = await engine.diagnostics(run)
                if (
                    value.snapshot.state in {"succeeded", "failed", "cancelled"}
                    and value.workflow["quiescent"]
                ):
                    return value.snapshot
                return None

            return await _until(final)

        forked = mode in {"publish", "worker_loss"}
        try:
            if forked:
                await edit.aclose()
                files.close()
                with (tmp_path / "worker.log").open("wb") as log:
                    process = await asyncio.create_subprocess_exec(
                        sys.executable,
                        "-c",
                        f"import asyncio,json,os; from {__name__} import _worker; "
                        "asyncio.run(_worker(*json.loads(os.environ['RELF_FIXTURE_ARGS'])))",
                        env={
                            **os.environ,
                            "RELF_FIXTURE_ARGS": json.dumps(
                                [
                                    address,
                                    dsn,
                                    queue,
                                    *model_docker,
                                    str(leases),
                                    str(root),
                                    baseline,
                                    str(reached),
                                    mode == "worker_loss",
                                ]
                            ),
                        },
                        stdout=asyncio.subprocess.PIPE,
                        stderr=log,
                    )
                    assert await asyncio.wait_for(process.stdout.readline(), 15) == b"ready\n"
                    run = await submit()
                    if mode == "worker_loss":
                        original, key, native, locator = await active(run)
                    else:
                        before_restart = _verify_preview(edit, await review(run), baseline)
                    process.kill()
                    await asyncio.wait_for(process.wait(), 10)
                    assert process.returncode == -9 and target.read_text() == _BEFORE
                files = _workspace(root, scope)
                edit, runtime = await _registered(client, journal, sandbox, files, baseline)
                _hold_real_response(monkeypatch, tmp_path / "unexpected.provider")
            else:
                _hold_real_response(monkeypatch, reached, hold=mode == "cancel")

            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                if not forked:
                    run = await submit()
                if mode in {"publish", "reject"}:
                    approval = _verify_preview(edit, await review(run), baseline)
                    if mode == "publish":
                        assert approval == before_restart
                    assert target.read_text() == _BEFORE and _receipts(root) == 0
                    receipt = await engine.approve(
                        run,
                        approval["action_id"],
                        approval["digest"],
                        approved=mode == "publish",
                        command_id="publish",
                    )
                    assert receipt == await engine.approve(
                        run,
                        approval["action_id"],
                        approval["digest"],
                        approved=mode == "publish",
                        command_id="publish",
                    )
                else:
                    if mode == "cancel":
                        original, key, native, locator = await active(run)
                    await engine.cancel(run, command_id="cancel")
                    if mode == "worker_loss":

                        async def unknown():
                            return (
                                _action(await engine.status(run), _DRAFT)["status"]
                                == "outcome_unknown"
                            )

                        await _until(unknown)
                        await engine.reconcile(
                            run, original["id"], command_id="recover", query=True
                        )
                final = await settled(run)
                assert reached.exists()
                if mode == "publish":
                    assert final.state == "succeeded", final.error
                    assert final.result["sha256"] == approval["sha256"]
                    assert files.query_write(scope, final.result["effect_key"]) == final.result
                    assert target.read_text() == _AFTER and _receipts(root) == 1
                else:
                    assert final.state == ("failed" if mode == "reject" else "cancelled")
                    assert target.read_text() == _BEFORE and _receipts(root) == 0
                if mode in {"cancel", "worker_loss"}:
                    draft = _action(final, _DRAFT)
                    assert draft["id"] == original["id"] and len(draft["attempts"]) == 1
                    assert draft["result"] == {
                        "state": "stopped",
                        "reason": "cancelled",
                        "invocation_id": key,
                        "native_id": native,
                    }
                    assert _action(final, _PUBLISH) is None
                    assert (await sandbox.observe(scope, key)).state == "not_found"
                    if mode == "cancel":
                        assert reached.with_suffix(".closed").exists()
                if forked:
                    assert not (tmp_path / "unexpected.provider").exists()
                history = await client.get_workflow_handle(run).fetch_history()
                (tmp_path / f"{run}.history.json").write_text(history.to_json())
                await replay_temporal_history(history, namespace=client.namespace)
        finally:
            if process is not None and process.returncode is None:
                process.kill()
                await process.wait()
            if locator is not None:
                await sandbox._tracked(_retire, sandbox, scope, locator)
            await edit.aclose()
            await engine.aclose()
            await sandbox.aclose()
            files.close()
            await journal.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 150))
