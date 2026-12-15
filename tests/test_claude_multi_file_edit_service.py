"""Real Claude, Workspace and Temporal validation of ordered partial publication."""

import asyncio
import json
import os
import sys
import uuid
from dataclasses import replace
from pathlib import Path

import pytest

from relf_agent import LocalEngine, Scope, SQLiteStore, ToolExecutionOwner
from relf_agent.claude_model_egress import ClaudeModelEgress
from relf_agent.claude_model_sandbox import ClaudeMultiFileSandbox
from relf_agent.claude_multi_file_edit import ClaudeMultiFileEdit, capture_claude_files_baseline
from relf_agent.errors import ValidationError
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_activities import TemporalRuntime
from relf_agent.temporal_journal import PostgresEffectJournal
from relf_agent.temporal_state import TOOL_ACTIVITY

from .test_claude_file_edit_service import _pending, _receipts, _workspace
from .test_claude_model_service import _credential, _hold_real_response
from .test_temporal_claude_readonly_service import _until

_PATHS = ("zeta.txt", "nested/alpha.txt", "last.txt")
_TASK = "In every supplied file change exactly status=before to status=approved. Keep the name line and the final newline."
_DRAFT = "claude_files_draft"
_PUBLISH = "workspace_write_text"
_JOURNAL = "phase9-effects"


def _before(path):
    return f"status=before\nname={Path(path).stem}\n"


def _after(path):
    return _before(path).replace("status=before", "status=approved")


def _prepare(root, paths):
    for path in paths:
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(_before(path))


@pytest.fixture
def model_docker():
    image = os.getenv("RELF_CLAUDE_BATCH_IMAGE")
    socket = os.getenv("RELF_CLAUDE_OFFLINE_SOCKET")
    if not image or not socket:
        pytest.skip("requires explicit real model opt-in and the pinned Claude image")
    return image, socket


async def _sandbox(model_docker, scope, leases):
    sandbox = ClaudeMultiFileSandbox(
        model_docker[1],
        model_docker[0],
        version="phase9-files",
        scopes=(scope,),
        lease_root_path=str(leases),
        memory_bytes=1073741824,
        egress=ClaudeModelEgress(model="deepseek-flash", api_key=_credential(), timeout=45),
    )
    await sandbox.aopen()
    return sandbox


def _review(edit, status, paths, index):
    review = edit.preview(status)
    assert [item["path"] for item in review["files"]] == list(paths)
    assert [change["path"] for change in review["files"] if change["receipt"] is not None] == list(
        paths[:index]
    )
    for path, change in zip(paths, review["files"], strict=True):
        assert f"--- a/{path}\n+++ b/{path}\n" in change["diff"]
        assert "-status=before\n+status=approved\n" in change["diff"]
    assert review["approval"]["path"] == paths[index]
    pending = _pending(status, _PUBLISH)
    assert pending["arguments"]["text"] == _after(paths[index])
    assert review["approval"]["digest"] == pending["digest"]
    forged = {**pending, "arguments": {**pending["arguments"], "text": "unreviewed"}}
    with pytest.raises(ValidationError):
        edit.preview(replace(status, pending=(forged,)))
    return review


def _publish_arguments(review):
    approval = review["approval"]
    return approval["run_id"], approval["action_id"], approval["digest"]


@pytest.mark.parametrize("mode", ["publish", "conflict", "cancel", "deny"])
def test_local_multi_file_review_and_partial_results(tmp_path, model_docker, monkeypatch, mode):
    async def scenario():
        root = tmp_path / "workspace"
        paths = _PATHS if mode in {"publish", "conflict"} else _PATHS[:2]
        _prepare(root, paths)
        scope = Scope("phase9", "local")
        reached = tmp_path / "provider.reached"
        _hold_real_response(monkeypatch, reached, hold=False)
        files = _workspace(root, scope)
        baseline = capture_claude_files_baseline(files, scope, paths)
        sandbox = await _sandbox(model_docker, scope, tmp_path / "leases")
        edit = ClaudeMultiFileEdit(sandbox, files, baseline)
        engine = LocalEngine(
            SQLiteStore(tmp_path / "runs.sqlite"),
            scope=scope,
            providers=edit.providers,
            tools=await edit.tool_registry(),
        )
        try:
            run = engine.submit(edit.definition, _TASK, command_id="submit", budget=24).run_id
            draft = _pending(await engine.drive(run), _DRAFT)
            assert not reached.exists()
            engine.approve(run, draft["action_id"], draft["digest"], command_id="draft")
            first_state = await engine.drive(run)
            assert _pending(first_state, _PUBLISH), first_state
            first = _review(edit, first_state, paths, 0)
            assert reached.exists() and _receipts(root) == 0
            assert all((root / path).read_text() == _before(path) for path in paths)
            grant = engine.approve(*_publish_arguments(first), command_id="publish-0")
            assert grant == engine.approve(*_publish_arguments(first), command_id="publish-0")
            second = _review(edit, await engine.drive(run), paths, 1)
            initial_receipt = second["files"][0]["receipt"]
            assert files.query_write(scope, initial_receipt["effect_key"]) == initial_receipt
            assert _receipts(root) == 1 and (root / paths[0]).read_text() == _after(paths[0])
            assert second["proposal_digest"] == first["proposal_digest"]
            if mode == "conflict":
                files.write_text(
                    scope,
                    paths[1],
                    "intervening\n",
                    expected_version=baseline["snapshots"][1]["version"],
                    effect_key="other-approved-write",
                )
            if mode == "cancel":
                # Cancel after granting the next file and before dispatch.
                engine.approve(*_publish_arguments(second), command_id="publish-1")
                engine.cancel(run, command_id="cancel-before-file-two")
            else:
                grant = engine.approve(
                    *_publish_arguments(second), command_id="publish-1", approved=mode != "deny"
                )
                assert grant == engine.approve(
                    *_publish_arguments(second), command_id="publish-1", approved=mode != "deny"
                )
            current = await engine.drive(run)
            if mode == "publish":
                third = _review(edit, current, paths, 2)
                assert third["proposal_digest"] == first["proposal_digest"]
                engine.approve(*_publish_arguments(third), command_id="publish-2")
                current = await engine.drive(run)
                assert current.state == "succeeded", current.error
                assert _receipts(root) == len(paths)
                assert [r["path"] for r in current.result["receipts"]] == list(paths)
                assert all((root / path).read_text() == _after(path) for path in paths)
            elif mode == "conflict":
                assert current.state in {"failed", "waiting_reconciliation"}
                assert (root / paths[1]).read_text() == "intervening\n"
                assert (root / paths[2]).read_text() == _before(paths[2])
                assert _receipts(root) == 2  # first file and the competing write
            else:
                assert current.state == ("cancelled" if mode == "cancel" else "failed")
                assert (root / paths[1]).read_text() == _before(paths[1]) and _receipts(root) == 1
            final_review = edit.preview(current)
            assert final_review["approval"] is None
            assert final_review["files"][0]["receipt"] == initial_receipt
            assert (root / paths[0]).read_text() == _after(paths[0])
        finally:
            await edit.aclose()
            engine.close()
            await sandbox.aclose()
            files.close()

    asyncio.run(asyncio.wait_for(scenario(), 130))


async def _runtime(client, journal, sandbox, files, baseline):
    edit = ClaudeMultiFileEdit(sandbox, files, baseline)
    registry = await edit.tool_registry(temporal_client=client, recovery_journal=journal)
    return edit, TemporalRuntime(
        providers=edit.providers,
        tools=registry,
        journal=journal,
        tool_execution=ToolExecutionOwner(version="claude-files-1"),
    )


async def _worker(address, dsn, queue, image, socket, leases, root, baseline, mode, evidence):
    from temporalio import activity
    from temporalio.client import Client
    from temporalio.worker import ActivityInboundInterceptor, Interceptor

    class HoldResult(ActivityInboundInterceptor):
        async def execute_activity(self, input):
            result = await self.next.execute_activity(input)
            if (
                mode == "result_loss"
                and activity.info().activity_type == TOOL_ACTIVITY
                and input.args[0].get("tool") == _PUBLISH
                and input.args[0]["arguments"]["path"] == _PATHS[0]
                and result["ok"]
            ):
                (Path(evidence) / "activity.ready").touch()
                await asyncio.Future()
            return result

    class CrashWindow(Interceptor):
        def intercept_activity(self, next):
            return HoldResult(next)

    client = await Client.connect(address)
    journal = await PostgresEffectJournal.connect(dsn, backend_id=_JOURNAL)
    await journal.initialize()
    scope = Scope("phase9", queue)
    files = _workspace(root, scope)
    sandbox = await _sandbox((image, socket), scope, leases)
    with pytest.MonkeyPatch.context() as patch:
        _hold_real_response(patch, Path(evidence) / "provider.reached", hold=False)
        _, runtime = await _runtime(client, journal, sandbox, files, baseline)
        async with build_temporal_worker(
            client, task_queue=queue, runtime=runtime, interceptors=[CrashWindow()]
        ):
            print("ready", flush=True)
            await asyncio.Future()


@pytest.mark.parametrize("mode", ["pending_loss", "result_loss", "cancel", "conflict"])
def test_temporal_multi_file_partial_publication_and_history(
    tmp_path, model_docker, monkeypatch, mode
):
    address = os.getenv("RELF_CLAUDE_TEMPORAL_ADDRESS")
    dsn = os.getenv("RELF_CLAUDE_POSTGRES_DSN")
    if not address or not dsn:
        pytest.skip("requires dedicated Temporal and PostgreSQL")

    async def scenario():
        from temporalio.client import Client

        root = tmp_path / "workspace"
        paths = _PATHS[:2]
        _prepare(root, paths)
        scope = Scope("phase9", "claude-files-" + uuid.uuid4().hex)
        queue = scope.principal
        client = await Client.connect(address)
        journal = await PostgresEffectJournal.connect(dsn, backend_id=_JOURNAL)
        await journal.initialize()
        files = _workspace(root, scope)
        baseline = json.loads(json.dumps(capture_claude_files_baseline(files, scope, paths)))
        leases = tmp_path / "leases"
        sandbox = await _sandbox(model_docker, scope, leases)
        edit, runtime = await _runtime(client, journal, sandbox, files, baseline)
        definition = edit.definition
        engine = TemporalEngine(
            client,
            task_queue=queue,
            scope=scope,
            release=runtime.manifest,
            activity_timeout=22 if mode == "result_loss" else 100,
            drive_timeout=110,
        )
        process = None
        lost = mode in {"pending_loss", "result_loss"}

        async def awaiting(run, tool, path=None):
            async def pending():
                state = await engine.status(run)
                item = _pending(state, tool)
                if item and (path is None or item["arguments"]["path"] == path):
                    return state
                return None

            return await _until(pending)

        async def start_and_publish_first():
            run = (await engine.submit(definition, _TASK, command_id="submit", budget=24)).run_id
            draft = _pending(await awaiting(run, _DRAFT), _DRAFT)
            await engine.approve(run, draft["action_id"], draft["digest"], command_id="draft")
            review = _review(edit, await awaiting(run, _PUBLISH, paths[0]), paths, 0)
            assert all((root / path).read_text() == _before(path) for path in paths)
            first_args = _publish_arguments(review)
            first_grant = await engine.approve(*first_args, command_id="publish-0")
            return run, review, first_grant

        try:
            if lost:
                await edit.aclose()
                files.close()
                with (tmp_path / "original-worker.log").open("wb") as log:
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
                                    mode,
                                    str(tmp_path),
                                ]
                            ),
                        },
                        stdout=asyncio.subprocess.PIPE,
                        stderr=log,
                    )
                    assert await asyncio.wait_for(process.stdout.readline(), 15) == b"ready\n"
                    run, first, first_grant = await start_and_publish_first()
                    if mode == "pending_loss":
                        before_restart = _review(
                            edit, await awaiting(run, _PUBLISH, paths[1]), paths, 1
                        )
                    else:

                        async def write_ended():
                            if not (tmp_path / "activity.ready").is_file():
                                return None
                            details = await engine.diagnostics(run)
                            ended = next(
                                (
                                    item
                                    for item in details.workflow["tool_executions"]
                                    if item["action_id"] == first["approval"]["action_id"]
                                ),
                                None,
                            )
                            if ended and ended["execution_stopped"]:
                                return next(
                                    a
                                    for a in details.snapshot.actions
                                    if a["id"] == ended["action_id"]
                                )
                            return None

                        first_action = await _until(write_ended, seconds=18)
                        assert (
                            first_action["status"] == "executing" and "result" not in first_action
                        )
                    assert _receipts(root) == 1
                    assert (root / paths[0]).read_text() == _after(paths[0])
                    assert (root / paths[1]).read_text() == _before(paths[1])
                    installed_inode = (root / paths[0]).stat().st_ino
                    process.kill()
                    await asyncio.wait_for(process.wait(), 10)
                    assert process.returncode == -9
                files = _workspace(root, scope)
                edit, runtime = await _runtime(client, journal, sandbox, files, baseline)
                _hold_real_response(monkeypatch, tmp_path / "unexpected.provider")
            else:
                _hold_real_response(monkeypatch, tmp_path / "provider.reached", hold=False)
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                if not lost:
                    run, first, first_grant = await start_and_publish_first()
                assert first_grant == await engine.approve(
                    *_publish_arguments(first), command_id="publish-0"
                )
                if mode == "result_loss":

                    async def unknown():
                        value = await engine.status(run)
                        action = next(a for a in value.actions if a["id"] == first_action["id"])
                        return action["status"] == "outcome_unknown"

                    await _until(unknown)
                    stored = files.query_write(scope, first_action["effect_key"])
                    assert stored is not None
                    await engine.reconcile(
                        run, first_action["id"], query=True, command_id="recover-first"
                    )
                second = _review(edit, await awaiting(run, _PUBLISH, paths[1]), paths, 1)
                initial = second["files"][0]["receipt"]
                assert (
                    _receipts(root) == 1 and second["proposal_digest"] == first["proposal_digest"]
                )
                if mode == "pending_loss":
                    assert second == before_restart
                if mode == "result_loss":
                    assert initial == stored
                if mode == "cancel":
                    await engine.cancel(run, command_id="cancel-after-first-file")
                else:
                    if mode == "conflict":
                        files.write_text(
                            scope,
                            paths[1],
                            "intervening\n",
                            expected_version=baseline["snapshots"][1]["version"],
                            effect_key="competing-in-temporal",
                        )
                    grant = await engine.approve(
                        *_publish_arguments(second), command_id="publish-1"
                    )
                    assert grant == await engine.approve(
                        *_publish_arguments(second), command_id="publish-1"
                    )

                async def done():
                    status = await engine.status(run)
                    if status.state in {
                        "succeeded",
                        "failed",
                        "cancelled",
                        "waiting_reconciliation",
                    }:
                        return status
                    return None

                final = await _until(done)
                report = edit.preview(final)
                drafts = [a for a in final.actions if a.get("tool") == _DRAFT]
                assert len(drafts) == 1 and len(drafts[0]["attempts"]) == 1
                assert report["approval"] is None and report["files"][0]["receipt"] == initial
                assert (root / paths[0]).read_text() == _after(paths[0])
                if lost:
                    assert final.state == "succeeded", final.error
                    assert report["proposal_digest"] == final.result["proposal_digest"]
                    assert final.result["receipts"][0] == initial and _receipts(root) == 2
                    assert (root / paths[0]).stat().st_ino == installed_inode
                    assert not (tmp_path / "unexpected.provider").exists()
                    assert (root / paths[1]).read_text() == _after(paths[1])
                elif mode == "cancel":
                    assert final.state == "cancelled" and _receipts(root) == 1
                    assert (root / paths[1]).read_text() == _before(paths[1])
                else:
                    assert (
                        final.state in {"failed", "waiting_reconciliation"} and _receipts(root) == 2
                    )
                    assert (root / paths[1]).read_text() == "intervening\n"
                assert (tmp_path / "provider.reached").exists()
                history = await client.get_workflow_handle(run).fetch_history()
                (tmp_path / f"{run}.history.json").write_text(history.to_json())
                await replay_temporal_history(history, namespace=client.namespace)
        finally:
            if process is not None and process.returncode is None:
                process.kill()
                await process.wait()
            await edit.aclose()
            await engine.aclose()
            await sandbox.aclose()
            files.close()
            await journal.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 155))
