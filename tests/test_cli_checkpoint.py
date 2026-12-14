import asyncio
import json

import relf_agent as r
from relf_agent.cli import main

from .cli_runtime import create_engine


def write_catalog(path, *, original=True, default="original"):
    profiles = [{"name": "other", "version": "1", "providers": {}}]
    if original:
        profiles.append(
            {
                "name": "original",
                "version": "1",
                "providers": {},
                "components": {"workflow_executors": {"adapter": "identity"}},
            }
        )
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "default": {"name": default, "version": "1"},
                "profiles": profiles,
            }
        )
    )


def graph():
    return r.GraphWorkflowSpec(
        "fork",
        [
            r.GraphNode("seed", executor="identity", input=r.Literal("confirmed")),
            r.GraphNode(
                "finish",
                executor="identity",
                depends_on=("seed",),
                input=r.InputMap({"seed": r.ValueRef("seed"), "variant": r.ValueRef()}),
            ),
        ],
        output=r.ValueRef("finish"),
    )


def test_cli_checkpoint_and_fork_reopen_original_profile_and_receipt(tmp_path, capsys):
    db, catalog = tmp_path / "runs.sqlite", tmp_path / "runtime.json"
    write_catalog(catalog)
    profile = r.load_catalog(catalog).default
    with r.RuntimeBuilder(base_dir=tmp_path).build(profile, db) as runtime:
        source = runtime.submit(graph(), "original", command_id="source")
        original = asyncio.run(runtime.drive(source.run_id))
        assert original.state == "succeeded"
    db_args = ["--db", str(db)]
    assert (
        main([*db_args, "--factory", "unavailable:factory", "checkpoint", source.run_id, "seed"])
        == 0
    )
    view = json.loads(capsys.readouterr().out)
    assert view["run_id"] == source.run_id
    assert "seed" in view["result_digests"]

    write_catalog(catalog, default="other")
    controls = [*db_args, "--config", str(catalog)]
    fork = [*controls, "fork", source.run_id, "seed", "--command-id", "branch"]
    assert main([*fork, "--input-json", "null"]) == 0
    accepted = json.loads(capsys.readouterr().out)
    branch_id = accepted["run_id"]
    assert branch_id != source.run_id and accepted["receipt"]["kind"] == "fork_graph"
    assert main([*db_args, "status", branch_id]) == 0
    waiting = json.loads(capsys.readouterr().out)
    assert waiting["state"] not in {"succeeded", "failed"} and not waiting["pending"]
    assert main([*controls, "resume", branch_id]) == 0
    done = json.loads(capsys.readouterr().out)
    assert done["state"] == "succeeded"
    assert done["result"] == {"seed": "confirmed", "variant": None}

    write_catalog(catalog, original=False, default="other")
    assert main([*fork, "--input-json", "null"]) == 0
    assert json.loads(capsys.readouterr().out) == accepted
    assert main(fork) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "idempotency_conflict"


def test_cli_checkpoint_is_local_owner_read_only(tmp_path, capsys):
    db, catalog = tmp_path / "runs.sqlite", tmp_path / "runtime.json"
    write_catalog(catalog)
    with r.RuntimeBuilder(base_dir=tmp_path).build(
        r.load_catalog(catalog).default, db, scope=r.Scope("workspace", "another-owner")
    ) as runtime:
        source = runtime.submit(graph(), "foreign", command_id="source")
        assert asyncio.run(runtime.drive(source.run_id)).state == "succeeded"
    assert main(["--db", str(db), "checkpoint", source.run_id, "seed"]) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "authorization_denied"


def test_cli_session_fork_returns_new_turn_and_can_continue(tmp_path, capsys):
    db, catalog = tmp_path / "runs.sqlite", tmp_path / "runtime.json"
    write_catalog(catalog)
    profile = r.load_catalog(catalog).default

    async def source_turn():
        instance = r.RuntimeBuilder(base_dir=tmp_path).build(profile, db)
        async with r.Runtime(instance, owned=True) as runtime:
            session = await runtime.open_session(graph(), "main", command_id="open")
            source = await session.submit("original", command_id="source")
            result = await source.wait(terminal_only=True, wait_timeout=5)
            assert result.snapshot.state == "succeeded"
            return source.ref.run_id

    source = asyncio.run(source_turn())
    cli = ["--db", str(db), "--config", str(catalog)]
    fork = [*cli, "fork", source, "seed", "--command-id", "branch-turn"]
    assert main(fork) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "validation_error"
    assert main([*fork, "--session-id", "branch"]) == 0
    handle = json.loads(capsys.readouterr().out)
    turn = handle["receipt"]["outcome"]["turn"]
    assert turn["session"]["key"]["session_id"] == "branch"
    assert turn["run"]["run_id"] == handle["run_id"]
    assert main([*cli, "resume", handle["run_id"]]) == 0
    assert json.loads(capsys.readouterr().out)["result"] == {
        "seed": "confirmed",
        "variant": "original",
    }


def test_cli_fork_rejects_missing_config_and_invalid_json_before_opening_database(tmp_path, capsys):
    db = tmp_path / "missing.sqlite"
    fork = ["--db", str(db), "fork", "source", "node", "--command-id", "branch"]
    assert main(fork) == 2
    assert "--config or --factory" in json.loads(capsys.readouterr().err)["message"]
    assert main(["--factory", "unavailable:factory", *fork, "--input-json", "{"]) == 2
    assert "valid JSON" in json.loads(capsys.readouterr().err)["message"]
    assert not db.exists()


def test_cli_can_replay_sdk_fork_and_exposes_only_fresh_approval(tmp_path, capsys):
    db = tmp_path / "runs.sqlite"
    definition = r.GraphWorkflowSpec(
        "fork-with-approval",
        [
            r.GraphNode("seed", tool="custom_change", input=r.Literal({"value": 1})),
            r.GraphNode("finish", tool="custom_change", depends_on=("seed",), input=r.ValueRef()),
        ],
        output=r.ValueRef("finish"),
    )
    with create_engine(db) as engine:
        source = engine.submit(definition, {"value": 2}, command_id="source")
        for name in ("seed", "finish"):
            [original] = asyncio.run(engine.drive(source.run_id)).pending
            engine.approve(
                source.run_id, original["action_id"], original["digest"], command_id=name
            )
        assert asyncio.run(engine.drive(source.run_id)).state == "succeeded"
        release = engine.diagnostics(source.run_id).release_digest
        handle = engine.fork_from_checkpoint(
            source.run_id,
            "seed",
            command_id="branch",
            release_digest=release,
            input={"value": 3},
        )
    cli = ["--db", str(db), "--factory", "tests.cli_runtime:create_engine"]
    assert (
        main(
            [
                *cli,
                "fork",
                source.run_id,
                "seed",
                "--source-release-digest",
                release,
                "--input-json",
                '{"value": 3}',
                "--command-id",
                "branch",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["run_id"] == handle.run_id
    assert main([*cli, "resume", handle.run_id]) == 0
    waiting = json.loads(capsys.readouterr().out)
    assert waiting["state"] == "waiting_approval"
    [fresh] = waiting["pending"]
    assert fresh["action_id"] != original["action_id"] and fresh["arguments"] == {"value": 3}
    assert (
        main(
            [
                *cli,
                "approve",
                handle.run_id,
                original["action_id"],
                "--digest",
                original["digest"],
                "--command-id",
                "wrong-target",
            ]
        )
        == 2
    )
    assert json.loads(capsys.readouterr().err)["code"] == "validation_error"
