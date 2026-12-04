import asyncio
import json
import shlex
import sqlite3
from contextlib import closing

import pytest

import relf_agent as r
from relf_agent.cli import main

from .cli_runtime import create_unconfirmed_engine
from .test_cli import cli


@pytest.mark.parametrize("cancelled", [False, True], ids=["continue", "cancelled"])
def test_cli_reconcile_confirms_one_original_effect_after_process_exit(tmp_path, cancelled):
    db = tmp_path / "team's effects.sqlite"
    factory = ("--factory", "tests.cli_runtime:create_unconfirmed_engine")
    with create_unconfirmed_engine(db) as engine:
        graph = r.GraphWorkflowSpec(
            "record", [r.GraphNode("write", tool="record")], output=r.ValueRef("write")
        )
        run = engine.submit(graph, {"value": 42}, command_id="submit")
        [pending] = asyncio.run(engine.drive(run.run_id)).pending
        engine.approve(run.run_id, pending["action_id"], pending["digest"], command_id="approve")
    crashed = cli(db, *factory, "resume", run.run_id, check=False)
    assert crashed.returncode == 73
    before_recovery = json.loads(cli(db, *factory, "inspect", run.run_id).stdout)
    [unsettled] = before_recovery["unresolved_effects"]
    assert unsettled["reconcile_command"] is None
    waiting = json.loads(cli(db, *factory, "resume", run.run_id).stdout)
    assert waiting["state"] == "waiting_reconciliation"
    if cancelled:
        cli(db, *factory, "cancel", run.run_id, "--command-id", "stop")
    report = json.loads(cli(db, *factory, "inspect", run.run_id).stdout)
    [unknown] = report["unresolved_effects"]
    assert unknown["action_id"] == pending["action_id"]
    hint = shlex.split(unknown["reconcile_command"])
    assert hint[:4] == ["relf", "--db", str(db), "--factory"]
    assert hint[5:8] == ["reconcile", run.run_id, pending["action_id"]]
    assert "--result-file" in hint
    assert (
        unknown["reconcile_command"]
        in cli(db, *factory, "--format", "text", "inspect", run.run_id).stdout
    )
    ledger_path = str(db) + ".ledger.sqlite"
    with closing(sqlite3.connect(ledger_path)) as ledger:
        effect_key, value = ledger.execute("SELECT effect_key, value FROM effects").fetchone()
    assert effect_key == unknown["effect_key"]
    result = {"value": value, "receipt": effect_key}
    evidence = tmp_path / "verified receipt.json"
    evidence.write_text(json.dumps(result))
    wrong = cli(
        db,
        *factory,
        "reconcile",
        run.run_id,
        "wrong-action",
        "--result-file",
        str(evidence),
        "--command-id",
        "wrong",
        check=False,
    )
    assert wrong.returncode == 2 and json.loads(wrong.stderr)["code"] == "validation_error"
    prefix = (*factory, "reconcile", run.run_id, pending["action_id"], "--command-id", "confirm")
    receipt = json.loads(cli(db, *prefix, "--result-file", str(evidence)).stdout)
    assert receipt["kind"] == "reconcile" and receipt["run_id"] == run.run_id
    assert json.loads(cli(db, *prefix, "--result-json", json.dumps(result)).stdout) == receipt
    conflict = cli(db, *prefix, "--result-json", "null", check=False)
    assert (
        conflict.returncode == 2 and json.loads(conflict.stderr)["code"] == "idempotency_conflict"
    )
    done = json.loads(cli(db, *factory, "resume", run.run_id).stdout)
    assert done["state"] == ("cancelled" if cancelled else "succeeded")
    if not cancelled:
        assert done["result"] == result
    assert json.loads(cli(db, "inspect", run.run_id).stdout)["unresolved_effects"] == []
    with closing(sqlite3.connect(ledger_path)) as ledger:
        assert ledger.execute("SELECT effect_key, value FROM effects").fetchall() == [
            (effect_key, value)
        ]


@pytest.mark.parametrize(
    "option,value,message",
    [
        ("--result-json", "{", "valid JSON"),
        ("--result-json", "NaN", "finite JSON"),
        ("--result-json", '"\\ud800"', "UTF-8 JSON"),
        ("--result-file", "absent.json", "read effect receipt"),
    ],
)
def test_cli_reconcile_invalid_receipt_precedes_factory_loading(
    tmp_path, capsys, option, value, message
):
    db = tmp_path / "unopened.sqlite"
    if option == "--result-file":
        value = str(tmp_path / value)
    assert (
        main(
            [
                "--db",
                str(db),
                "--factory",
                "unavailable:factory",
                "reconcile",
                "source",
                "action",
                "--command-id",
                "verify",
                option,
                value,
            ]
        )
        == 2
    )
    assert message in json.loads(capsys.readouterr().err)["message"]
    assert not db.exists()
