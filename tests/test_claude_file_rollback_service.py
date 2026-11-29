"""Exercise rollback against real RELF and Workspace execution, with an offline draft fixture."""

import asyncio
import hashlib
import json
import os
import sys
import uuid
from dataclasses import asdict, replace
from pathlib import Path

import pytest

from relf_agent import (
    AgentSpec,
    LocalEngine,
    RunDiagnostics,
    RunSnapshot,
    Scope,
    SQLiteStore,
    ToolExecutionOwner,
    WorkflowSpec,
)
from relf_agent.claude_file_edit import _PUBLISH, _register_workspace_write
from relf_agent.claude_file_rollback import ClaudeFileRollback
from relf_agent.claude_multi_file_edit import (
    _DRAFT,
    _BatchProvider,
    _phase_name,
    capture_claude_files_baseline,
)
from relf_agent.errors import DefinitionMismatch
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_activities import TemporalRuntime
from relf_agent.temporal_journal import PostgresEffectJournal
from relf_agent.temporal_state import TOOL_ACTIVITY
from relf_agent.tools import ToolRegistry, ToolSpec
from relf_agent.workspace_write_tools import WritableWorkspaceToolSource

from .test_claude_file_edit_service import _pending, _receipts, _workspace
from .test_temporal_claude_readonly_service import _until

_PATHS = ("zeta.txt", "alpha.txt", "untouched.txt")
_JOURNAL = "phase10-effects"


def _approval(review):
    approved = review["approval"]
    return approved["run_id"], approved["action_id"], approved["digest"]


def _read(root, path):
    return (root / path).read_text()


async def _publication_assembly(root, scope, files):
    for path in _PATHS:
        (root / path).write_text(f"old {path}\n")
    baseline = capture_claude_files_baseline(files, scope, _PATHS)

    async def draft(arguments, context):
        assert arguments["task"].endswith("Edit the three fixture files.")
        return {
            "text": json.dumps(
                {
                    "files": [
                        {
                            "text": f"new {path}\n",
                            "sha256": hashlib.sha256(f"new {path}\n".encode()).hexdigest(),
                            "base_sha256": snapshot["sha256"],
                        }
                        for path, snapshot in zip(_PATHS, baseline["snapshots"], strict=True)
                    ]
                }
            ),
            "reads": 3,
            "denials": 0,
        }

    source = WritableWorkspaceToolSource(files, version="claude-multi-file-edit-1", max_bytes=1024)
    tools = ToolRegistry()
    tools.register(
        ToolSpec(_DRAFT, "Offline draft fixture", {"type": "object"}, requires_approval=True), draft
    )
    await _register_workspace_write(tools, source, "claude-multi-file-publish-1")
    providers = {_phase_name(i): _BatchProvider(baseline, i) for i in (None, 0, 1, 2)}
    definition = WorkflowSpec(
        "claude-multi-file-edit",
        (
            AgentSpec(
                _DRAFT,
                "Stage the selected isolated files.",
                (_DRAFT,),
                provider=_DRAFT,
                max_decisions=2,
            ),
            *(
                AgentSpec(
                    _phase_name(i),
                    "Publish one reviewed Workspace file.",
                    (_PUBLISH,),
                    provider=_phase_name(i),
                    max_decisions=2,
                    max_context_chars=65536,
                )
                for i in range(3)
            ),
        ),
    )
    return baseline, definition, providers, tools, source


async def _publication(root, database, scope, files):
    baseline, definition, providers, tools, source = await _publication_assembly(root, scope, files)
    engine = LocalEngine(SQLiteStore(database), scope=scope, providers=providers, tools=tools)
    try:
        run = engine.submit(definition, "Edit the three fixture files.", command_id="origin").run_id
        for i, tool in enumerate((_DRAFT, _PUBLISH, _PUBLISH)):
            status = await engine.drive(run)
            pending = _pending(status, tool)
            assert pending, status
            engine.approve(run, pending["action_id"], pending["digest"], command_id=f"origin-{i}")
        untouched = _pending(await engine.drive(run), _PUBLISH)
        assert untouched["arguments"]["path"] == _PATHS[2]
        engine.cancel(run, command_id="stop-original")
        original = engine.diagnostics(run)
        assert original.snapshot.state == "cancelled" and _receipts(root) == 2
        return baseline, original
    finally:
        engine.close()
        await source.aclose()


async def _temporal_publication(client, journal, queue, root, scope, files):
    baseline, definition, providers, tools, source = await _publication_assembly(root, scope, files)
    runtime = TemporalRuntime(
        providers=providers,
        tools=tools,
        journal=journal,
        tool_execution=ToolExecutionOwner(version="claude-original-publication-fixture-1"),
    )
    engine = TemporalEngine(client, task_queue=queue, scope=scope, release=runtime.manifest)

    async def pending(run, name, path=None):
        status = await engine.status(run)
        assert status.state not in {"failed", "cancelled", "waiting_reconciliation"}, status.error
        found = _pending(status, name)
        if found and (path is None or found["arguments"]["path"] == path):
            return found
        return None

    try:
        async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
            submission = await engine.submit(
                definition, "Edit the three fixture files.", command_id="origin"
            )
            run = submission.run_id
            for i, (tool, path) in enumerate(
                ((_DRAFT, None), (_PUBLISH, _PATHS[0]), (_PUBLISH, _PATHS[1]))
            ):
                item = await _until(lambda tool=tool, path=path: pending(run, tool, path))
                await engine.approve(
                    run, item["action_id"], item["digest"], command_id=f"origin-{i}"
                )
            await _until(lambda: pending(run, _PUBLISH, _PATHS[2]))
            await engine.cancel(run, command_id="stop-original")

            async def closed():
                details = await engine.diagnostics(run)
                if details.snapshot.state == "cancelled":
                    return details
                return None

            original = await _until(closed)
            assert _receipts(root) == 2
            return baseline, original
    finally:
        await engine.aclose()
        await source.aclose()


def _assert_review(rollback, status, path):
    review = rollback.preview(status)
    assert review["approval"]["path"] == path
    item = next(item for item in review["files"] if item["path"] == path)
    assert f"-new {path}\n+old {path}\n" in item["diff"]
    return review


def _compete(files, scope, review):
    entry = review["files"][1]
    files.write_text(
        scope,
        entry["path"],
        "intervening\n",
        expected_version=entry["expected_version"],
        effect_key="competing-write",
    )


def _assert_finished(rollback, files, scope, root, status, initial, mode):
    reviewed = rollback.preview(status)
    assert reviewed["approval"] is None
    assert reviewed["files"][0]["receipt"] == initial
    assert files.query_write(scope, initial["effect_key"]) == initial
    assert _read(root, "alpha.txt") == "old alpha.txt\n"
    assert _read(root, "untouched.txt") == "old untouched.txt\n"
    if mode == "conflict":
        assert status.state in {"failed", "waiting_reconciliation"}
        assert _read(root, "zeta.txt") == "intervening\n" and _receipts(root) == 4
    elif mode in {"cancel", "deny"}:
        assert status.state == ("cancelled" if mode == "cancel" else "failed")
        assert _read(root, "zeta.txt") == "new zeta.txt\n" and _receipts(root) == 3
    else:
        assert status.state == "succeeded"
        assert status.result["kind"] == "claude-file-rollback-completed-v1"
        assert status.result["source_run_id"] == reviewed["source_run_id"]
        assert [item["receipt"] for item in reviewed["files"]] == status.result["receipts"]
        assert _read(root, "zeta.txt") == "old zeta.txt\n" and _receipts(root) == 4


@pytest.mark.parametrize("mode", ["restore", "conflict", "cancel", "deny"])
def test_local_rollback_preserves_original_action_and_each_file_approval(tmp_path, mode):
    async def scenario():
        scope = Scope("phase10", "local")
        root = tmp_path / "workspace"
        root.mkdir()
        files = _workspace(root, scope)
        baseline, original = await _publication(root, tmp_path / "origin.sqlite", scope, files)
        rollback = ClaudeFileRollback(files, baseline, original)
        unsubmitted = rollback.preview()
        assert [item["path"] for item in unsubmitted["files"]] == ["alpha.txt", "zeta.txt"]
        assert unsubmitted["approval"] is None and _receipts(root) == 2
        engine = LocalEngine(
            SQLiteStore(tmp_path / "rollback.sqlite"),
            scope=scope,
            providers=rollback.providers,
            tools=await rollback.tool_registry(),
        )
        try:
            run = engine.submit(rollback.definition, rollback.input, command_id="undo").run_id
            status = await engine.drive(run)
            first = _assert_review(rollback, status, "alpha.txt")
            pending = dict(_pending(status, _PUBLISH))
            pending["arguments"] = {**pending["arguments"], "text": "unreviewed"}
            with pytest.raises(DefinitionMismatch):
                rollback.preview(replace(status, pending=(pending,)))
            grant = engine.approve(*_approval(first), command_id="undo-alpha")
            assert grant == engine.approve(*_approval(first), command_id="undo-alpha")
            second = _assert_review(rollback, await engine.drive(run), "zeta.txt")
            initial = second["files"][0]["receipt"]
            assert initial["effect_key"] != second["files"][0]["publication_receipt"]["effect_key"]
            assert _read(root, "zeta.txt") == "new zeta.txt\n" and _receipts(root) == 3
            if mode == "conflict":
                _compete(files, scope, second)
            grant = engine.approve(
                *_approval(second), command_id="undo-zeta", approved=mode != "deny"
            )
            assert grant == engine.approve(
                *_approval(second), command_id="undo-zeta", approved=mode != "deny"
            )
            if mode == "cancel":
                engine.cancel(run, command_id="stop-rollback")
            _assert_finished(rollback, files, scope, root, await engine.drive(run), initial, mode)
            origin_reader = SQLiteStore(tmp_path / "origin.sqlite")
            try:
                assert (
                    RunSnapshot.from_record(origin_reader.run(original.snapshot.run_id))
                    == original.snapshot
                )
            finally:
                origin_reader.close()
        finally:
            engine.close()
            await rollback.aclose()
            files.close()

    asyncio.run(scenario())


async def _runtime(journal, root, baseline, original, scope):
    files = _workspace(root, scope)
    rollback = ClaudeFileRollback(files, baseline, original)
    runtime = TemporalRuntime(
        providers=rollback.providers,
        tools=await rollback.tool_registry(),
        journal=journal,
        tool_execution=ToolExecutionOwner(version="claude-file-rollback-1"),
    )
    return files, rollback, runtime


async def _worker(address, dsn, queue, root, mode, evidence):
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
                and input.args[0]["arguments"]["path"] == "alpha.txt"
                and result["ok"]
            ):
                (Path(evidence) / "activity.ready").touch()
                await asyncio.Future()
            return result

    class CrashWindow(Interceptor):
        def intercept_activity(self, next):
            return HoldResult(next)

    source = json.loads((Path(evidence) / "origin.json").read_text())
    snapshot = source["original"]["snapshot"]
    source["original"]["snapshot"] = RunSnapshot(**snapshot)
    original = RunDiagnostics(**source["original"])
    client = await Client.connect(address)
    journal = await PostgresEffectJournal.connect(dsn, backend_id=_JOURNAL)
    _, _, runtime = await _runtime(
        journal, Path(root), source["baseline"], original, Scope("phase10", queue)
    )
    async with build_temporal_worker(
        client, task_queue=queue, runtime=runtime, interceptors=[CrashWindow()]
    ):
        print("ready", flush=True)
        await asyncio.Future()


@pytest.mark.parametrize("mode", ["pending_loss", "result_loss", "cancel", "conflict"])
def test_temporal_rollback_recovers_original_action_and_replays_history(tmp_path, mode):
    address = os.getenv("RELF_CLAUDE_TEMPORAL_ADDRESS")
    dsn = os.getenv("RELF_CLAUDE_POSTGRES_DSN")
    if not address or not dsn:
        pytest.skip("requires dedicated Temporal and PostgreSQL")

    async def scenario():
        from temporalio.client import Client

        root = tmp_path / "workspace"
        root.mkdir()
        queue = "phase10-" + uuid.uuid4().hex
        scope = Scope("phase10", queue)
        client = await Client.connect(address)
        journal = await PostgresEffectJournal.connect(dsn, backend_id=_JOURNAL)
        await journal.initialize()
        files = _workspace(root, scope)
        try:
            if mode == "cancel":
                baseline, original = await _temporal_publication(
                    client, journal, queue, root, scope, files
                )
            else:
                baseline, original = await _publication(
                    root, tmp_path / "origin.sqlite", scope, files
                )
        finally:
            files.close()
        files, rollback, runtime = await _runtime(journal, root, baseline, original, scope)
        engine = TemporalEngine(
            client,
            task_queue=queue,
            scope=scope,
            release=runtime.manifest,
            activity_timeout=22 if mode == "result_loss" else 40,
        )
        process = None

        async def awaiting(run, path):
            async def check():
                status = await engine.status(run)
                pending = _pending(status, _PUBLISH)
                if pending and pending["arguments"]["path"] == path:
                    return status
                return None

            return _assert_review(rollback, await _until(check), path)

        async def start():
            run = (
                await engine.submit(rollback.definition, rollback.input, command_id="undo")
            ).run_id
            first = await awaiting(run, "alpha.txt")
            assert _receipts(root) == 2
            grant = await engine.approve(*_approval(first), command_id="undo-alpha")
            return run, first, grant

        try:
            if mode in {"pending_loss", "result_loss"}:
                (tmp_path / "origin.json").write_text(
                    json.dumps({"baseline": baseline, "original": asdict(original)})
                )
                await rollback.aclose()
                files.close()
                with (tmp_path / "original-worker.log").open("wb") as log:
                    process = await asyncio.create_subprocess_exec(
                        sys.executable,
                        "-c",
                        f"import asyncio,json,os; from {__name__} import _worker; "
                        "asyncio.run(_worker(*json.loads(os.environ['RELF_ROLLBACK_FIXTURE'])))",
                        env={
                            **os.environ,
                            "RELF_ROLLBACK_FIXTURE": json.dumps(
                                [address, dsn, queue, str(root), mode, str(tmp_path)]
                            ),
                        },
                        stdout=asyncio.subprocess.PIPE,
                        stderr=log,
                    )
                    assert await asyncio.wait_for(process.stdout.readline(), 20) == b"ready\n"
                run, first, grant = await start()
                action_id = first["approval"]["action_id"]
                if mode == "pending_loss":
                    before_restart = await awaiting(run, "zeta.txt")
                else:

                    async def stopped():
                        if not (tmp_path / "activity.ready").is_file():
                            return None
                        details = await engine.diagnostics(run)
                        if any(
                            entry["action_id"] == action_id and entry["execution_stopped"]
                            for entry in details.workflow["tool_executions"]
                        ):
                            return next(a for a in details.snapshot.actions if a["id"] == action_id)
                        return None

                    first_action = await _until(stopped, seconds=18)
                    assert first_action["status"] == "executing" and "result" not in first_action
                assert _receipts(root) == 3 and _read(root, "alpha.txt") == "old alpha.txt\n"
                inode = (root / "alpha.txt").stat().st_ino
                process.kill()
                assert await asyncio.wait_for(process.wait(), 10) == -9
                files, rollback, runtime = await _runtime(journal, root, baseline, original, scope)

            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                if process is None:
                    run, first, grant = await start()
                assert grant == await engine.approve(*_approval(first), command_id="undo-alpha")
                if mode == "result_loss":

                    async def unknown():
                        status = await engine.status(run)
                        return any(
                            a["id"] == action_id and a["status"] == "outcome_unknown"
                            for a in status.actions
                        )

                    await _until(unknown)
                    stored = files.query_write(scope, first_action["effect_key"])
                    assert stored is not None
                    await engine.reconcile(run, action_id, query=True, command_id="recover-alpha")
                second = await awaiting(run, "zeta.txt")
                initial = second["files"][0]["receipt"]
                assert initial is not None and _receipts(root) == 3
                if mode == "pending_loss":
                    assert second == before_restart
                elif mode == "result_loss":
                    assert initial == stored
                if mode == "cancel":
                    await engine.cancel(run, command_id="stop-rollback")
                else:
                    if mode == "conflict":
                        _compete(files, scope, second)
                    accepted = await engine.approve(*_approval(second), command_id="undo-zeta")
                    assert accepted == await engine.approve(
                        *_approval(second), command_id="undo-zeta"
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
                _assert_finished(rollback, files, scope, root, final, initial, mode)
                actions = [a for a in final.actions if a.get("tool") == _PUBLISH]
                assert actions[0]["id"] == first["approval"]["action_id"]
                assert len(actions[0]["attempts"]) == 1
                assert all(a.get("tool") != _DRAFT for a in final.actions)
                if process is not None:
                    assert (root / "alpha.txt").stat().st_ino == inode
                history = await client.get_workflow_handle(run).fetch_history()
                (tmp_path / f"{run}.history.json").write_text(history.to_json())
                await replay_temporal_history(history, namespace=client.namespace)
        finally:
            if process is not None and process.returncode is None:
                process.kill()
                await process.wait()
            await engine.aclose()
            await rollback.aclose()
            files.close()
            await journal.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 130))
