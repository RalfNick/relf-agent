"""Preview an admitted DAG and compare its revisions without advancing the Run."""

import asyncio
import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

import relf_agent as r
from relf_agent.cli import main
from relf_agent.errors import ValidationError
from relf_agent.types import digest

from .test_workflow_plan_revisions import _SECOND, _SPEC, components


def command(path, *arguments):
    return subprocess.run(
        [sys.executable, "-m", "relf_agent", "--db", str(path), *arguments],
        env={
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(Path(r.__file__).resolve().parent.parent),
        },
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )


def test_cli_previews_original_and_patched_plan_and_never_drives_it(tmp_path):
    path = tmp_path / "adopted.sqlite"
    calls = []

    async def scenario():
        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(path), **components(calls)), owned=True
        ) as host:
            handle = await host.submit(_SPEC, "private-run-input", budget=16, command_id="run")
            (control,) = (await handle.wait_for_control(wait_timeout=8)).controls
            run_id = handle.ref.run_id
            host.engine.patch_plan(run_id, _SECOND, expected_plan_revision=0, command_id="patch")
            revision = await handle.plan_revision()

        # The child approval can be visible before the parent records its pause.
        # Take the baseline once the owning Runtime has drained.
        reader = r.SQLiteRunReader(path)
        events_before = reader.events(run_id)
        result = command(path, "preview", "--run", run_id, "--compare", "0")
        assert result.returncode == 0, result.stderr
        assert "private-run-input" not in result.stdout and "private-task" not in result.stdout
        current = json.loads(result.stdout)
        assert current["revision"] == 1
        assert current["proposal_digest"] == revision.proposal_digest
        assert current["changes"]["added"] == ["new_tail"]
        assert current["changes"]["removed"] == ["old_tail"]
        assert current["changes"]["modified"] == []
        original = command(path, "preview", "--run", run_id, "--revision", "0", "--mermaid")
        assert original.returncode == 0, original.stderr
        assert "old_tail" in original.stdout and "new_tail" not in original.stdout
        assert " --> " in original.stdout
        compared = command(path, "preview", "--run", run_id, "--compare", "0", "--mermaid")
        assert compared.returncode == 0, compared.stderr
        assert "new_tail #40;tail#41; - added" in compared.stdout
        missing = command(path, "preview", "--run", run_id, "--revision", "2")
        assert missing.returncode == 2
        assert json.loads(missing.stderr)["code"] == "not_found"
        assert reader.events(run_id) == events_before
        assert calls == []

        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(path), **components(calls)), owned=True
        ) as host:
            pending = await host.aattach(r.RunRef.from_dict(control["ref"]))
            await pending.approve(control["action_id"], control["digest"], command_id="ok")
            root = await host.aattach(handle.ref)
            assert (
                await root.wait(wait_timeout=8, terminal_only=True)
            ).snapshot.state == "succeeded"
            assert calls == ["record"]

    asyncio.run(scenario())


def test_preview_reports_modified_nodes_and_output_only_proposal_changes():
    initial = r.WorkflowPlanRevision(
        "run",
        0,
        0,
        digest("original"),
        (r.WorkflowPlanNode("node", "member", (), digest("node")),),
    )
    edited = replace(initial, revision=1, proposal_digest=digest("changed result binding"))
    changes = r.preview_plan_revision(edited, previous=initial)["changes"]
    assert changes == {
        "from_revision": 0,
        "from_proposal_digest": initial.proposal_digest,
        "proposal_changed": True,
        "added": [],
        "removed": [],
        "modified": [],
    }
    modified = replace(
        edited, nodes=(replace(edited.nodes[0], definition_digest=digest("new schema")),)
    )
    assert r.preview_plan_revision(modified, previous=initial)["changes"]["modified"] == ["node"]
    with pytest.raises(ValidationError, match="same Run"):
        r.preview_plan_revision(edited, previous=replace(initial, run_id="another"))


def test_cli_rejects_unadopted_plan_and_other_scope(tmp_path, capsys):
    db = tmp_path / "scope.sqlite"
    with r.LocalEngine(r.SQLiteStore(db), **components([])) as engine:
        pending = engine.submit(_SPEC, {}, command_id="not-planned")
    assert main(["--db", str(db), "preview", "--run", pending.run_id]) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "not_found"
    with r.LocalEngine(
        r.SQLiteStore(db), scope=r.Scope("private", "owner"), **components([])
    ) as engine:
        foreign = engine.submit(_SPEC, {}, command_id="private")
    assert main(["--db", str(db), "preview", "--run", foreign.run_id]) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "authorization_denied"
