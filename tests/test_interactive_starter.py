"""Exercise the generated application in fresh processes from an installed wheel."""

import json
import sqlite3
from contextlib import closing

import pytest

from .test_starter import installed_wheel as _installed_wheel
from .test_starter import subprocess_result

installed_wheel = _installed_wheel


@pytest.fixture
def application(tmp_path, installed_wheel):
    python, ralf = installed_wheel
    project = tmp_path / "project's $diagnosis"
    generated = json.loads(
        subprocess_result([ralf, "init", project, "--template", "interactive"], cwd=tmp_path)
    )
    assert generated["module"] == "agent_app"

    def call(*arguments, returncode=0):
        return subprocess_result(
            [python, "-m", "agent_app", *arguments], cwd=project, returncode=returncode
        )

    return call, project


def start(call, command_id="submission"):
    return json.loads(call("start", "--command-id", command_id))


def controls(report, kind):
    (pending,) = report["pending"]
    assert pending["kind"] == kind
    assert pending["ref"] == report["ref"]
    return pending


def response(call, run_id, question, value="staging"):
    return json.loads(
        call(
            "reply",
            run_id,
            question["pending_id"],
            value,
            "--digest",
            question["target_digest"],
            "--command-id",
            "environment",
        )
    )


def approval_args(run_id, action):
    return (
        "approve",
        run_id,
        action["action_id"],
        "--digest",
        action["digest"],
        "--command-id",
        "approve",
    )


def registrations(project):
    ledger = project / ".ralf/runs.sqlite.registrations.sqlite"
    if not ledger.is_file():
        return []
    with closing(sqlite3.connect(ledger)) as connection:
        return [
            json.loads(row[0]) for row in connection.execute("SELECT result FROM registrations")
        ]


@pytest.mark.parametrize("crash_after_commit", [False, True])
def test_diagnosis_clarification_approval_and_cursor_reconnect(application, crash_after_commit):
    call, project = application
    runtime = project / "agent_app/runtime.py"
    if crash_after_commit:
        text = runtime.read_text(encoding="utf-8")
        needle = "    return result\n\n\ndef create_engine"
        assert text.count(needle) == 1
        lookup = "def _lookup(ledger, effect_key):\n"
        assert text.count(lookup) == 1
        text = text.replace(lookup, lookup + "    import time\n    time.sleep(0.2)\n")
        runtime.write_text(
            text.replace(
                needle,
                '    if ledger.with_suffix(".crash").exists():\n'
                "        import os\n"
                "        os._exit(87)\n" + needle,
            ),
            encoding="utf-8",
        )

    first = start(call)
    run_id = first["ref"]["run_id"]
    assert first["state"] == "waiting_input"
    question = controls(first, "input")
    assert registrations(project) == []
    assert start(call)["receipt"] == first["receipt"]
    observed = json.loads(call("inspect", run_id))
    assert observed["state"] == "waiting_input" and observed["pending"] == first["pending"]

    before = [json.loads(row) for row in call("events", run_id).splitlines()]
    assert before and all(row["event"]["run_id"] == run_id for row in before)
    cursor = before[-1]["cursor_token"]
    assert call("events", run_id, "--after-cursor", cursor) == ""
    assert registrations(project) == []

    receipt = response(call, run_id, question)
    assert receipt["kind"] == "send_input" and receipt["apply_state"] == "applied"
    assert response(call, run_id, question) == receipt
    waiting = json.loads(call("inspect", run_id))
    assert waiting["state"] == "waiting_approval"
    action = controls(waiting, "approval")
    assert action["arguments"]["environment"] == "staging"
    assert action["arguments"]["diagnostic_sha256"]
    assert registrations(project) == []
    approve = approval_args(run_id, action)

    if crash_after_commit:
        marker = project / ".ralf/runs.sqlite.registrations.crash"
        marker.touch()
        call(*approve, returncode=87)
        assert len(registrations(project)) == 1
        # Keep the failure armed. Recovery must query the original write and
        # would crash again if it dispatched the registered handler a second time.
        done = json.loads(call("resume", run_id))
        assert done["state"] == "succeeded"

    approved = json.loads(call(*approve))
    assert approved["apply_state"] == "applied" and json.loads(call(*approve)) == approved
    done = json.loads(call("inspect", run_id))
    assert done["state"] == "succeeded"
    assert done["result"]["diagnosis"] == "cache=stale"
    rows = registrations(project)
    assert len(rows) == 1
    assert done["result"]["registration_id"] == rows[0]["registration_id"]
    assert rows[0]["environment"] == "staging"
    assert (project / "project/cache.status").read_text(encoding="utf-8") == "cache=stale\n"

    after = [
        json.loads(row) for row in call("events", run_id, "--after-cursor", cursor).splitlines()
    ]
    assert after
    assert [row["event"]["seq"] for row in before + after] == list(
        range(1, before[-1]["event"]["seq"] + len(after) + 1)
    )
    assert call("events", run_id, "--after-cursor", after[-1]["cursor_token"]) == ""


@pytest.mark.parametrize("waiting_for", ["input", "approval"])
def test_cancel_and_late_control_cannot_register(application, waiting_for):
    call, project = application
    opened = start(call)
    run_id = opened["ref"]["run_id"]
    question = controls(opened, "input")
    if waiting_for == "approval":
        response(call, run_id, question)
        waiting = json.loads(call("inspect", run_id))
        late = approval_args(run_id, controls(waiting, "approval"))
    else:
        late = (
            "reply",
            run_id,
            question["pending_id"],
            "staging",
            "--digest",
            question["target_digest"],
            "--command-id",
            "late-reply",
        )

    cursor = json.loads(call("events", run_id, "--limit", "1"))["cursor_token"]
    other = start(call, "other")["ref"]["run_id"]
    call("events", other, "--after-cursor", cursor, returncode=2)
    cancel = ("cancel", run_id, "--command-id", "cancel")
    cancelled = json.loads(call(*cancel))
    assert cancelled["kind"] == "cancel" and json.loads(call(*cancel)) == cancelled
    rejected = json.loads(call(*late))
    assert rejected["apply_state"] == "rejected"
    finished = json.loads(call("inspect", run_id))
    assert finished["state"] == "cancelled" and finished["pending"] == []
    assert registrations(project) == []
