import asyncio
import hashlib
import json
from dataclasses import replace

import pytest

from relf_agent import (
    InMemoryWritableWorkspace,
    LocalEngine,
    RunDiagnostics,
    RunSnapshot,
    Scope,
    SQLiteStore,
)
from relf_agent.claude_file_edit import _approval_digest
from relf_agent.claude_file_rollback import ClaudeFileRollback
from relf_agent.claude_multi_file_edit import _BatchProvider, capture_claude_files_baseline
from relf_agent.errors import DefinitionMismatch, ValidationError


def publication(workspace, *, state="cancelled", published=2):
    scope = Scope()
    paths = ("zeta.txt", "alpha.txt", "untouched.txt")
    baseline = capture_claude_files_baseline(workspace, scope, paths)
    tool = {
        "name": "workspace_write_text",
        "version": "claude-multi-file-publish-1",
        "effect": "idempotent_write",
        "requires_approval": True,
        "config": {"source": {"workspace": workspace.identity}},
    }
    candidate = [
        {
            "text": "new " + name + "\n",
            "base_sha256": snapshot["sha256"],
            "sha256": hashlib.sha256(("new " + name + "\n").encode()).hexdigest(),
        }
        for name, snapshot in zip(paths, baseline["snapshots"], strict=True)
    ]
    actions = [
        {
            "id": "draft",
            "kind": "tool",
            "node": 0,
            "tool": "claude_files_draft",
            "status": "completed",
            "approved": True,
            "result": {"text": json.dumps({"files": candidate}), "reads": 3, "denials": 0},
        }
    ]
    for index, (snapshot, item) in enumerate(zip(baseline["snapshots"], candidate, strict=True)):
        if index == published:
            break
        action_id, key = f"publish-{index}", f"effect-{index}"
        arguments = {
            "path": snapshot["path"],
            "text": item["text"],
            "expected_version": snapshot["version"],
        }
        result = workspace.write_text(scope, effect_key=key, **arguments)
        actions.append(
            {
                "id": action_id,
                "kind": "tool",
                "node": index + 1,
                "tool": "workspace_write_text",
                "call_id": f"claude_files_publish_{index + 1}",
                "approved": True,
                "status": "completed",
                "attempts": [{"status": "completed"}],
                "effect_key": key,
                "arguments": arguments,
                "result": result,
                "digest": _approval_digest(
                    "publication", action_id, baseline["scope"], tool, arguments
                ),
            }
        )
    return baseline, RunDiagnostics(
        RunSnapshot("publication", state, 12, None, None, (), tuple(actions)),
        {
            "providers": {"claude_files_draft": _BatchProvider(baseline, None).identity},
            "tools": {"workspace_write_text": tool},
        },
        "a" * 64,
        {},
    )


@pytest.fixture
def workspace():
    value = InMemoryWritableWorkspace(
        {name: "old " + name + "\n" for name in ("zeta.txt", "alpha.txt", "untouched.txt")},
        version="test",
    )
    try:
        yield value
    finally:
        value.close()


def test_rollback_previews_confirmed_files_in_reverse_publication_order(workspace):
    baseline, original = publication(workspace)
    rollback = ClaudeFileRollback(workspace, baseline, original)
    preview = rollback.preview()
    assert preview["source_run_id"] == original.snapshot.run_id
    assert preview["approval"] is None
    assert [item["path"] for item in preview["files"]] == ["alpha.txt", "zeta.txt"]
    assert "-new alpha.txt\n+old alpha.txt\n" in preview["files"][0]["diff"]
    assert (
        preview["files"][0]["expected_version"]
        == original.snapshot.actions[2]["result"]["file_version"]
    )
    assert workspace.read_text(Scope(), "alpha.txt")["text"] == "new alpha.txt\n"


def test_rollback_requires_a_closed_source_and_published_selection(workspace):
    baseline, original = publication(workspace)
    with pytest.raises(ValidationError):
        ClaudeFileRollback(
            workspace,
            baseline,
            replace(original, snapshot=replace(original.snapshot, state="running")),
        )
    with pytest.raises(ValidationError):
        ClaudeFileRollback(workspace, baseline, original, paths=["untouched.txt"])
    assert [
        item["path"]
        for item in ClaudeFileRollback(workspace, baseline, original, paths=["zeta.txt"]).preview()[
            "files"
        ]
    ] == ["zeta.txt"]


def test_rollback_rejects_effect_receipt_not_in_the_workspace(workspace):
    baseline, original = publication(workspace)
    draft, first, second = original.snapshot.actions
    forged = {**second, "result": {**second["result"], "file_version": "f" * 64}}
    with pytest.raises(DefinitionMismatch):
        ClaudeFileRollback(
            workspace,
            baseline,
            replace(original, snapshot=replace(original.snapshot, actions=(draft, first, forged))),
        )


def test_rollback_requires_original_baseline_and_stopped_execution(workspace):
    baseline, original = publication(workspace)
    replacement = "different original\n"
    first, *other = baseline["snapshots"]
    forged = {
        **baseline,
        "snapshots": [
            {
                **first,
                "text": replacement,
                "bytes": len(replacement.encode()),
                "sha256": hashlib.sha256(replacement.encode()).hexdigest(),
            },
            *other,
        ],
    }
    with pytest.raises(DefinitionMismatch, match="original draft release"):
        ClaudeFileRollback(workspace, forged, original)
    with pytest.raises(ValidationError, match="still requires execution"):
        ClaudeFileRollback(
            workspace,
            baseline,
            replace(original, workflow={"tool_executions": [{"execution_stopped": False}]}),
        )


def test_rollback_rejects_a_durable_effect_the_source_has_not_adopted(workspace):
    baseline, original = publication(workspace)
    draft, first, second = original.snapshot.actions
    unknown = {**second, "status": "outcome_unknown"}
    del unknown["result"]
    with pytest.raises(ValidationError, match="Reconcile the original publication"):
        ClaudeFileRollback(
            workspace,
            baseline,
            replace(
                original,
                snapshot=replace(original.snapshot, actions=(draft, first, unknown)),
            ),
            paths=["zeta.txt"],
        )


def test_rollback_cannot_write_under_a_different_workspace_principal(tmp_path):
    async def scenario():
        other = Scope("default", "another-owner")
        workspace = InMemoryWritableWorkspace(
            {name: f"old {name}\n" for name in ("zeta.txt", "alpha.txt", "untouched.txt")},
            version="test",
            scopes=(Scope(), other),
        )
        baseline, original = publication(workspace)
        rollback = ClaudeFileRollback(workspace, baseline, original)
        engine = LocalEngine(
            SQLiteStore(tmp_path / "runs.sqlite"),
            scope=other,
            providers=rollback.providers,
            tools=await rollback.tool_registry(),
        )
        try:
            run = engine.submit(
                rollback.definition, rollback.input, command_id="other-scope"
            ).run_id
            queued = await engine.drive(run)
            if queued.pending:
                action = queued.pending[0]
                engine.approve(run, action["action_id"], action["digest"], command_id="approve")
                await engine.drive(run)
            assert workspace.read_text(other, "alpha.txt")["text"] == "new alpha.txt\n"
        finally:
            engine.close()
            await rollback.aclose()
            workspace.close()

    asyncio.run(scenario())
