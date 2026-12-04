"""Original Action file approval across installed observers and native stdio."""

import asyncio
import json

import pytest

from relf_agent import Runtime
from relf_agent.errors import IdempotencyConflict

from .test_codex_connected_runner import connection
from .test_codex_runner import original_engine
from .test_coding_view import local_command


@pytest.mark.parametrize(
    "mode",
    [
        "bridge_accept",
        "bridge_decline",
        "bridge_cancel",
        "bridge_disconnect",
        "bridge_decided_disconnect",
        "bridge_resolved",
        "bridge_duplicate",
        "bridge_replaced",
        "bridge_outside",
    ],
)
def test_native_file_approval_keeps_the_original_action_and_connection(tmp_path, monkeypatch, mode):
    monkeypatch.setenv("CODING_TEST_KEY", "fixture-approval-key")
    engine, run_id, resource, journal = original_engine(
        tmp_path, mode=mode, timeout=25, connection=connection()
    )

    async def exercise():
        async with Runtime(engine) as runtime:
            ref = await runtime.areference(run_id)
            run = await runtime.aattach(ref)
            await run.resume()
            (outer,) = (await run.wait(wait_timeout=10)).snapshot.pending
            first = await run.approve(outer["action_id"], outer["digest"], command_id="outer")
            result = await run.wait(wait_timeout=19)
            if mode == "bridge_outside":
                assert result.snapshot.state == "waiting_reconciliation"
                assert not result.snapshot.pending
                return
            assert result.wait_reason == "control_available"
            (pending,) = await run.pending()
            assert pending["kind"] == "coding_file_approval"
            if mode == "bridge_accept":
                control = await run.wait_for_control(wait_timeout=0)
                assert control.wait_reason == "control_available" and control.controls == (pending,)
            assert (
                pending["action_id"] == outer["action_id"] and pending["digest"] != outer["digest"]
            )
            assert pending["files"] == [{"path": "answer.txt", "operation": "add"}]
            observe = await asyncio.to_thread(
                local_command, tmp_path, "relf_agent", "coding-status", run_id
            )
            (view,) = json.loads(observe)["actions"]
            assert view["file_approval"]["state"] == "pending"
            assert view["file_approval"]["digest"] == pending["digest"]
            for private in (
                "private patch contents",
                "private approval reason",
                "private-item",
                "file-edit-private-request",
                "fixture-approval-key",
            ):
                assert private not in observe
            assert first == await run.approve(
                outer["action_id"], outer["digest"], command_id="outer"
            )
            assert not (tmp_path / "native-replies.jsonl").exists()
            reattached = await runtime.aattach(ref)
            approve = reattached.approve
            if mode == "bridge_accept":
                inspection = await asyncio.to_thread(
                    local_command, tmp_path, "relf_agent", "--format", "text", "status", run_id
                )
                assert "add answer.txt" in inspection and "live Runtime owner" in inspection
                args = ("--run-id", run_id, "--coding")
                events = await asyncio.to_thread(
                    local_command, tmp_path, "relf_agent.event_watch", *args
                )
                records = [json.loads(line) for line in events.splitlines()]
                assert records[-1]["event"]["kind"] == "coding_file_approval_requested"
                restarted = await asyncio.to_thread(
                    local_command,
                    tmp_path,
                    "relf_agent.event_watch",
                    *args,
                    "--after-cursor",
                    records[-2]["cursor_token"],
                )
                assert [json.loads(line) for line in restarted.splitlines()] == records[-1:]
            if mode == "bridge_cancel":
                cancellation = await reattached.cancel(command_id="cancel")
                assert cancellation == await reattached.cancel(command_id="cancel")
                late = await approve(pending["action_id"], pending["digest"], command_id="late")
                assert late.apply_state == "rejected"
                final = await reattached.wait(wait_timeout=18, terminal_only=True)
                assert final.snapshot.state == "cancelled"
            elif mode in (
                "bridge_disconnect",
                "bridge_decided_disconnect",
                "bridge_resolved",
                "bridge_duplicate",
                "bridge_replaced",
            ):
                recorded = None
                if mode == "bridge_decided_disconnect":
                    owner = resource._active
                    transport, event = owner["transport"], owner["file_approval_event"]
                    async with transport._write_lock:
                        recorded = await approve(
                            pending["action_id"], pending["digest"], command_id="native"
                        )
                        assert recorded.apply_state == "applied"
                        (tmp_path / "approval-peer-control").touch()
                        await asyncio.wait_for(asyncio.shield(transport._reader_task), timeout=10)
                        assert not transport.is_live(event)
                    assert recorded == await approve(
                        pending["action_id"], pending["digest"], command_id="native"
                    )
                else:
                    (tmp_path / "approval-peer-control").touch()
                final = await reattached.wait(wait_timeout=18)
                async with asyncio.timeout(18):
                    while final.snapshot.state == "running":
                        await asyncio.sleep(0.05)
                        final = await reattached.wait(wait_timeout=18)
                assert final.snapshot.state == "waiting_reconciliation"
                (stopped,) = (await reattached.coding_status())["actions"]
                assert stopped["file_approval"]["state"] == "closed"
                assert stopped["stop"]["state"] == "fenced"
                late = await approve(pending["action_id"], pending["digest"], command_id="late")
                assert late.apply_state == "rejected"
                await reattached.resume()
                assert (
                    await reattached.wait(wait_timeout=10)
                ).snapshot.state == "waiting_reconciliation"
                return pending, recorded
            else:
                allowed = mode == "bridge_accept"
                approval = await approve(
                    pending["action_id"], pending["digest"], command_id="native", approved=allowed
                )
                assert approval.apply_state == "applied"
                assert approval == await approve(
                    pending["action_id"], pending["digest"], command_id="native", approved=allowed
                )
                with pytest.raises(IdempotencyConflict):
                    await approve(
                        pending["action_id"],
                        pending["digest"],
                        command_id="native",
                        approved=not allowed,
                    )
                late = await approve(
                    pending["action_id"],
                    pending["digest"],
                    command_id="second",
                    approved=not allowed,
                )
                assert late.apply_state == "rejected"
                final = await reattached.wait(wait_timeout=18, terminal_only=True)
                assert final.snapshot.state == "succeeded"
                (status,) = (await reattached.coding_status())["actions"]
                assert status["file_approval"]["decision"] == (
                    "approved" if allowed else "rejected"
                )
                assert bool(status["changes"]["files"]) is allowed
                assert status["stop"]["state"] == "fenced"

    try:
        result = asyncio.run(exercise())
        if mode == "bridge_decided_disconnect":
            from relf_agent import LocalEngine
            from relf_agent.storage import SQLiteStore

            pending, recorded = result
            engine.close()
            cold = LocalEngine(
                SQLiteStore(tmp_path / "runs.sqlite"),
                tools=engine.tools,
                providers=engine.providers,
            )
            try:
                assert (
                    cold.approve(
                        run_id, pending["action_id"], pending["digest"], command_id="native"
                    )
                    == recorded
                )
                assert (
                    cold.approve(
                        run_id, pending["action_id"], pending["digest"], command_id="cold"
                    ).apply_state
                    == "rejected"
                )
            finally:
                cold.close()
        sent = tmp_path / "native-replies.jsonl"
        if mode in ("bridge_accept", "bridge_decline"):
            assert [json.loads(line) for line in sent.read_text().splitlines()] == [
                {
                    "id": "file-edit-private-request",
                    "result": {"decision": "accept" if mode == "bridge_accept" else "decline"},
                }
            ]
        else:
            assert not sent.exists()
        assert len((tmp_path / "native-submissions.jsonl").read_text().splitlines()) == 2
        assert resource.active_operations == 0
    finally:
        journal.close()
        engine.close()
