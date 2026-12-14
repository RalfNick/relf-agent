"""Read the original Run after reconnecting and fence unsupported native approvals."""

import asyncio
import json
import os
import subprocess
import sys
from contextlib import aclosing
from pathlib import Path

import pytest

from relf_agent import RunSnapshot, Runtime
from relf_agent.coding_view import coding_status

from .test_codex_runner import original_engine


def local_command(tmp_path, module, *arguments):
    env = {"PATH": os.environ["PATH"]}
    source = Path(__file__).resolve().parents[1] / "src"
    if source.is_dir():
        env["PYTHONPATH"] = str(source)
    result = subprocess.run(
        [sys.executable, "-m", module, "--db", str(tmp_path / "runs.sqlite"), *arguments],
        cwd=tmp_path,
        env=env,
        text=True,
        capture_output=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_coding_view_resolves_the_original_bound_step():
    tool = {"config": {"delegated_runner": {"runner": {"kind": "codex-coding-runner"}}}}
    manifest = {
        "kernel": "local-bindings-1",
        "delegated_execution_protocol": 1,
        "agent_bindings": {"steps": {"agent": {"manifest": {"tools": {"coding": tool}}}}},
    }
    action = {
        "id": "a" * 32,
        "kind": "tool",
        "node": 0,
        "tool": "coding",
        "status": "waiting_approval",
    }
    snapshot = RunSnapshot("run", "waiting_approval", 1, None, None, (), (action,))
    (view,) = coding_status(snapshot, manifest)["actions"]
    assert view["action_id"] == action["id"] and view["approval"] == "waiting"


@pytest.mark.parametrize("mode", ["completed", "unsafe_preview"])
def test_coding_status_and_safe_progress_use_the_same_run_after_reconnect(tmp_path, mode):
    engine, run_id, runner, journal = original_engine(tmp_path, mode=mode, timeout=10)

    async def scenario():
        async with Runtime(engine) as runtime:
            run = await runtime.aattach(await runtime.areference(run_id))
            await run.resume()
            (pending,) = (await run.wait(wait_timeout=10)).snapshot.pending
            report = await run.coding_status()
            (item,) = report["actions"]
            assert item["action_id"] == pending["action_id"]
            assert item["approval"] == "waiting"
            assert item["stop"]["state"] == "not_started"
            receipt = await run.approve(
                pending["action_id"], pending["digest"], command_id="approve"
            )
            assert (
                await run.approve(pending["action_id"], pending["digest"], command_id="approve")
                == receipt
            )
            done = await run.wait(wait_timeout=12, terminal_only=True)
            assert done.snapshot.state == "succeeded"
            return await run.coding_status()

    try:
        report = asyncio.run(scenario())
        (item,) = report["actions"]
        assert item["progress"] == "result_recorded"
        assert item["effect"] == "confirmed"
        assert item["stop"] == {
            "state": "fenced",
            "transport_closed": True,
            "cancel_requested": False,
        }
        assert item["changes"]["files"][0]["path"] == "answer.txt"
        assert item["changes"]["files"][0]["size"] == len("fixture artifact\n")
        assert item["changes"]["omitted"] == int(mode == "unsafe_preview")
        engine.close()
        assert json.loads(local_command(tmp_path, "relf_agent", "coding-status", run_id)) == report
        raw = json.dumps(report)
        for private in (
            "fixture task",
            "fixture solution",
            "thread-original",
            "container_id",
            "name",
        ):
            assert private not in raw
        output = local_command(
            tmp_path,
            "relf_agent.event_watch",
            "--run-id",
            run_id,
            "--coding",
        )
        records = [json.loads(line) for line in output.splitlines()]
        assert records and all(row["event"]["run_id"] == run_id for row in records)
        assert any(row["event"]["data"].get("kind") == "stop" for row in records)
        reconnect = local_command(
            tmp_path,
            "relf_agent.event_watch",
            "--run-id",
            run_id,
            "--coding",
            "--after-cursor",
            records[0]["cursor_token"],
        )
        assert [json.loads(line) for line in reconnect.splitlines()] == records[1:]
        assert "fixture task" not in output and "fixture solution" not in output
    finally:
        journal.close()
        engine.close()


@pytest.mark.parametrize(
    "mode",
    [
        "file_approval",
        "wrong_file_approval",
        "file_approval_missing_timestamp",
        "file_approval_extra_root",
        "late_file_approval",
        "file_approval_disconnect",
    ],
)
def test_native_file_approval_stays_unanswered_even_after_reconnect(tmp_path, mode):
    engine, run_id, runner, journal = original_engine(tmp_path, mode=mode, timeout=10)

    async def scenario():
        async with Runtime(engine) as runtime:
            run = await runtime.aattach(await runtime.areference(run_id))
            await run.resume()
            (pending,) = (await run.wait(wait_timeout=10)).snapshot.pending
            receipt = await run.approve(
                pending["action_id"], pending["digest"], command_id="approve"
            )
            uncertain = await run.wait(wait_timeout=12)
            assert uncertain.snapshot.state == "waiting_reconciliation"
            (item,) = (await run.coding_status())["actions"]
            assert item["error_code"] in (
                {"runner_unavailable", "runner_outcome_unknown"}
                if mode == "file_approval_disconnect"
                else {"runner_unavailable"}
            )
            assert item["stop"]["state"] == "fenced" and item["effect"] == "unknown"
            assert item["changes"] is None
            count = (tmp_path / "native-submissions.jsonl").read_text()
            assert len(count.splitlines()) == 2
            assert (
                await run.approve(pending["action_id"], pending["digest"], command_id="approve")
                == receipt
            )
            await run.resume()
            assert (await run.wait(wait_timeout=10)).snapshot.state == "waiting_reconciliation"
            assert (tmp_path / "native-submissions.jsonl").read_text() == count
            assert not (tmp_path / "native-replies.jsonl").exists()
            observations = journal.conn.execute("SELECT record FROM runner_effects").fetchone()[0]
            for private in (
                "file-edit-private-request",
                "private-item",
                "private approval reason",
                "/private extra scope",
            ):
                assert private not in observations
            assert runner.active_operations == 0
            return item

    try:
        item = asyncio.run(scenario())
        engine.close()
        (reconnected,) = json.loads(local_command(tmp_path, "relf_agent", "coding-status", run_id))[
            "actions"
        ]
        # A cold stop confirms the namespace fence, but has no live transport to observe.
        assert reconnected["stop"] == {**item["stop"], "transport_closed": None}
        assert reconnected == {
            **item,
            "error_code": "runner_outcome_unknown",
            "stop": reconnected["stop"],
        }
    finally:
        journal.close()
        engine.close()


def test_closing_observation_only_then_explicit_cancel_preserves_original_fence(tmp_path):
    engine, run_id, runner, journal = original_engine(tmp_path, mode="hang_turn", timeout=12)

    async def scenario():
        async with Runtime(engine) as runtime:
            run = await runtime.aattach(await runtime.areference(run_id))
            await run.resume()
            (pending,) = (await run.wait(wait_timeout=10)).snapshot.pending
            await run.approve(pending["action_id"], pending["digest"], command_id="approve")
            async with asyncio.timeout(10), aclosing(run.subscribe_events()) as events:
                async for record in events:
                    if (
                        record.event.kind == "delegated_receipt_adopted"
                        and record.event.data["kind"] == "turn"
                    ):
                        break
            (item,) = (await run.coding_status())["actions"]
            assert item["stop"]["state"] == "unconfirmed"
            assert not item["stop"]["cancel_requested"]
            cancel = await run.cancel(command_id="cancel")
            assert cancel == await run.cancel(command_id="cancel")
            assert (
                await run.wait(wait_timeout=12, terminal_only=True)
            ).snapshot.state == "cancelled"
            (item,) = (await run.coding_status())["actions"]
            assert item["stop"] == {
                "state": "fenced",
                "transport_closed": True,
                "cancel_requested": True,
            }
            assert item["effect"] == "unknown" and item["changes"] is None
            assert runner.active_operations == 0

    try:
        asyncio.run(scenario())
    finally:
        journal.close()
        engine.close()
