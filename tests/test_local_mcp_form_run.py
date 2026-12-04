"""Local owns MCP form questions across host replacement, approval and effects."""

import asyncio
import json
import sqlite3
import subprocess
import sys
import time
from contextlib import asynccontextmanager, closing
from pathlib import Path

import pytest

import relf_agent as r

from .mcp_form_fixture import STATE, peer
from .test_mcp_form_elicitation import REVISION, operations


def graph(*, max_concurrency=1):
    return r.GraphWorkflowSpec(
        "write",
        [r.GraphNode("apply", tool="apply")],
        output=r.ValueRef("apply"),
        max_concurrency=max_concurrency,
    )


def answer(key):
    return {key: {"action": "accept", "content": {key: "west"}}}


def pending(status):
    (value,) = status.pending
    assert value["kind"] == "input" and value["source"]["kind"] == "mcp-form"
    return value


async def observe(engine, run_id):
    status = await engine.drive(run_id)
    assert status.state == "waiting_input", status
    (action,) = (action for action in status.actions if action["kind"] == "tool")
    assert len(action["attempts"]) == 1 and action["status"] == "waiting_input"
    assert pending(status)["source"]["action_id"] == action["id"]
    events = json.dumps([event.data for event in engine.events(run_id)])
    assert STATE not in events and "request_state" not in json.dumps(status.actions)
    return action, pending(status)


def deliver(engine, run_id, request, answers, command_id):
    return engine.send_input(
        run_id, request["pending_id"], request["target_digest"], answers, command_id=command_id
    )


@asynccontextmanager
async def engine_at(path, url, *, providers=None):
    wire = r.MCPHTTPTransport(url, version="fixture", protocol_version=REVISION)
    try:
        forms = r.MCPFormPolicy(version="fixture", allowed_fields=["region", "zone"])
        source = r.MCPToolSource(wire, durable_forms=forms)
        tools = r.ToolRegistry()
        await r.register_tool_source(
            tools,
            source,
            policies={
                "apply": r.ToolPolicy(
                    "fixture",
                    effect="idempotent_write",
                    effect_key_argument="effect_key",
                )
            },
        )
        with r.LocalEngine(r.SQLiteStore(path), providers=providers or {}, tools=tools) as engine:
            yield engine
    finally:
        await wire.aclose()


@pytest.mark.parametrize("max_concurrency", [1, 2])
def test_local_mcp_uses_the_original_approved_action_after_two_reopens(tmp_path, max_concurrency):
    async def run(url):
        spec = graph(max_concurrency=max_concurrency)
        path = tmp_path / "execution.sqlite"
        async with engine_at(path, url) as engine:
            handle = engine.submit(spec, {"value": 7}, command_id="same", budget=1)
            approval = await engine.drive(handle.run_id)
            (required,) = approval.pending
            assert approval.state == "waiting_approval" and not operations(tmp_path)
            engine.approve(
                handle.run_id, required["action_id"], required["digest"], command_id="approve"
            )
            original, first = await observe(engine, handle.run_id)
            assert engine.store.budget(handle.run_id) == {"limit": 1, "spent": 0, "held": 1}
        async with engine_at(path, url) as engine:
            assert len(operations(tmp_path)) == 1
            restored, restored_pending = await observe(engine, handle.run_id)
            assert restored == original and restored_pending == first
            bad = deliver(engine, handle.run_id, first, answer("zone"), "bad")
            assert bad.apply_state == "rejected" and bad.outcome["reason"] == "invalid_input"
            ok = deliver(engine, handle.run_id, first, answer("region"), "region")
            assert ok.apply_state == "applied"
            assert deliver(engine, handle.run_id, first, answer("region"), "region") == ok
            continued, second = await observe(engine, handle.run_id)
            assert continued["attempts"] == original["attempts"] and second != first
        async with engine_at(path, url) as engine:
            duplicate = deliver(engine, handle.run_id, first, answer("region"), "region")
            assert duplicate == ok and len(operations(tmp_path)) == 2
            assert (
                deliver(engine, handle.run_id, second, answer("zone"), "zone").apply_state
                == "applied"
            )
            done = await engine.drive(handle.run_id)
            assert done.state == "succeeded", done
            (final,) = done.actions
            assert final["id"] == original["id"]
            assert final["attempts"][0]["id"] == original["attempts"][0]["id"]
            assert len(final["attempts"]) == 1
            assert engine.store.budget(handle.run_id) == {"limit": 1, "spent": 1, "held": 0}
            assert "inputResponses" not in json.dumps(final["result"])
        rows = operations(tmp_path)
        assert [row["params"].get("requestState") for row in rows] == [
            None,
            STATE + "0",
            STATE + "1",
        ]
        assert all(
            row["params"]["arguments"]["effect_key"] == original["effect_key"] for row in rows
        )
        with closing(sqlite3.connect(tmp_path / "business.sqlite")) as db:
            assert db.execute("SELECT key,value FROM effects").fetchall() == [
                (original["effect_key"], 7)
            ]

    with peer(tmp_path, "write-twice") as url:
        asyncio.run(run(url))


@pytest.mark.parametrize("mode", ["cancel", "lost", "abandoned"])
def test_local_mcp_uncertain_writes_never_automatically_resend(tmp_path, mode):
    async def run(url):
        spec, path = graph(), tmp_path / "execution.sqlite"
        async with engine_at(path, url) as engine:
            handle = engine.submit(spec, {"value": 7}, command_id="same", budget=1)
            (required,) = (await engine.drive(handle.run_id)).pending
            engine.approve(
                handle.run_id, required["action_id"], required["digest"], command_id="approve"
            )
            action, request = await observe(engine, handle.run_id)
            if mode == "cancel":
                engine.cancel(handle.run_id, command_id="cancel")
                assert engine.status(handle.run_id).state == "cancelled"
                assert (
                    deliver(engine, handle.run_id, request, answer("region"), "late").apply_state
                    == "rejected"
                )
            else:
                deliver(engine, handle.run_id, request, answer("region"), "reply")
                if mode == "lost":
                    assert (await engine.drive(handle.run_id)).state == "waiting_reconciliation"
                else:
                    # Simulate a process that fails after the persisted continuation intent.
                    # The original store already owns both the answer and the reservation.
                    with engine.store.transaction():
                        run = engine.store.run(handle.run_id)
                        run["actions"][0]["status"] = "executing"
                        run["actions"][0]["attempts"][-1]["status"] = "executing"
                        engine.store.save_run(run)
        async with engine_at(path, url) as engine:
            snapshot = await engine.drive(handle.run_id)
            expected = "cancelled" if mode == "cancel" else "waiting_reconciliation"
            assert snapshot.state == expected and snapshot.actions[0]["status"] == "outcome_unknown"
            assert len(operations(tmp_path)) == (2 if mode == "lost" else 1)
            if mode == "lost":
                with closing(sqlite3.connect(tmp_path / "business.sqlite")) as db:
                    assert db.execute("SELECT key,value FROM effects").fetchall() == [
                        (action["effect_key"], 7)
                    ]
                engine.reconcile(
                    handle.run_id, action["id"], {"applied": 7}, command_id="confirmed"
                )
                assert (await engine.drive(handle.run_id)).state == "succeeded"
                assert len(operations(tmp_path)) == 2

    with peer(tmp_path, "write-continuation-lost" if mode == "lost" else "write") as url:
        asyncio.run(run(url))


def test_managed_mcp_forms_have_an_explicit_registration():
    wire = r.MCPHTTPTransport(
        "http://127.0.0.1:80/mcp", version="fixture", protocol_version=REVISION
    )
    try:
        source = r.MCPToolSource(
            wire, durable_forms=r.MCPFormPolicy(version="fixture", allowed_fields=["region"])
        )
        assert source.identity["durable_forms"]["version"] == "fixture"
    finally:
        asyncio.run(wire.aclose())


def test_local_agent_resume_uses_the_original_tool_call_and_only_publishes_the_result(tmp_path):
    from .helpers import ScriptedProvider

    async def run(url):
        path = tmp_path / "execution.sqlite"
        spec = r.AgentSpec("writer", "Use the registered tool", ("apply",))
        initial = ScriptedProvider(
            [
                r.ModelResponse(tool_calls=(r.ToolCall("apply", {"value": 7}, "call-7"),)),
            ]
        )
        async with engine_at(path, url, providers={"default": initial}) as engine:
            run_id = engine.submit(spec, "Apply 7", command_id="same", budget=3).run_id
            status = await engine.drive(run_id)
            assert status.state == "waiting_approval"
            (approval,) = status.pending
            engine.approve(run_id, approval["action_id"], approval["digest"], command_id="approve")
            original, request = await observe(engine, run_id)
            assert len(initial.messages) == 1

        resumed = ScriptedProvider([r.ModelResponse(output="applied")])
        async with engine_at(path, url, providers={"default": resumed}) as engine:
            assert (await engine.drive(run_id)).state == "waiting_input"
            assert not resumed.messages
            receipt = deliver(engine, run_id, request, answer("region"), "reply")
            assert receipt.apply_state == "applied"
            result = await engine.drive(run_id)
            assert result.state == "succeeded" and result.result == "applied", result
            (model_request,) = resumed.messages
            (tool_message,) = [message for message in model_request if message["role"] == "tool"]
            assert tool_message["tool_call_id"] == "call-7"
            assert json.loads(tool_message["content"])["structuredContent"] == {"value": 7}
            assert (
                "inputResponses" not in tool_message["content"]
                and STATE not in tool_message["content"]
            )
            (tool_action,) = [action for action in result.actions if action["kind"] == "tool"]
            assert tool_action["id"] == original["id"]
            assert [item["id"] for item in tool_action["attempts"]] == [
                original["attempts"][0]["id"]
            ]
            assert engine.store.budget(run_id) == {"limit": 3, "spent": 3, "held": 0}

    with peer(tmp_path, "write") as url:
        asyncio.run(run(url))
    assert len(operations(tmp_path)) == 2


@pytest.mark.parametrize("answered", [False, True])
def test_local_mcp_parked_write_blocks_same_arguments_until_effect_settles(tmp_path, answered):
    async def run(url):
        spec, path = graph(), tmp_path / "execution.sqlite"
        async with engine_at(path, url) as engine:
            first = engine.submit(spec, {"value": 7}, command_id="first", budget=1).run_id
            (approval,) = (await engine.drive(first)).pending
            engine.approve(
                first, approval["action_id"], approval["digest"], command_id="approve-first"
            )
            action, request = await observe(engine, first)
            if answered:
                assert (
                    deliver(engine, first, request, answer("region"), "reply").apply_state
                    == "applied"
                )

        async with engine_at(path, url) as engine:
            second = engine.submit(spec, {"value": 7}, command_id="second", budget=1).run_id
            blocked = await engine.drive(second)
            assert blocked.state == "waiting_reconciliation"
            assert blocked.error == {
                "code": "prior_effect_unknown",
                "run_id": first,
                "action_id": action["id"],
            }
            assert blocked.actions[0]["attempts"] == []
            assert len(operations(tmp_path)) == 1
            if not answered:
                assert (
                    deliver(engine, first, request, answer("region"), "reply").apply_state
                    == "applied"
                )
            assert (await engine.drive(first)).state == "succeeded"
            assert (await engine.drive(second)).state == "waiting_approval"
            assert len(operations(tmp_path)) == 2

    with peer(tmp_path, "write") as url:
        asyncio.run(run(url))


@pytest.mark.parametrize("answered", [False, True])
def test_local_mcp_sibling_approval_rejection_preserves_uncertain_write(tmp_path, answered):
    async def run(url):
        path = tmp_path / "execution.sqlite"
        spec = r.GraphWorkflowSpec(
            "parallel-write",
            [
                r.GraphNode("apply", tool="apply"),
                r.GraphNode("sibling", tool="apply", input=r.Literal({"value": 8})),
            ],
            max_concurrency=2,
        )
        async with engine_at(path, url) as engine:
            first = engine.submit(spec, {"value": 7}, command_id="first", budget=1).run_id
            approvals = {
                entry["arguments"]["value"]: entry for entry in (await engine.drive(first)).pending
            }
            engine.approve(
                first, approvals[7]["action_id"], approvals[7]["digest"], command_id="approve"
            )
            parked = await engine.drive(first)
            request = next(entry for entry in parked.pending if entry.get("kind") == "input")
            assert request["source"]["action_id"] == approvals[7]["action_id"]
            if answered:
                assert (
                    deliver(engine, first, request, answer("region"), "reply").apply_state
                    == "applied"
                )

            engine.approve(
                first,
                approvals[8]["action_id"],
                approvals[8]["digest"],
                command_id="reject",
                approved=False,
            )
            failed = engine.status(first)
            assert failed.state == "failed" and failed.error == {"code": "approval_rejected"}
            action = next(
                item for item in failed.actions if item["id"] == approvals[7]["action_id"]
            )
            assert action["status"] == "outcome_unknown"
            assert action["attempts"][0]["status"] == "unknown"
            assert engine.store.budget(first) == {"limit": 1, "spent": 0, "held": 1}
            record = engine.store.run(first)["workflow"]["nodes"]["apply"]["execution"][
                "input_requests"
            ][request["pending_id"]]
            assert record["state"] == ("answered" if answered else "cancelled")

        async with engine_at(path, url) as engine:
            second = engine.submit(graph(), {"value": 7}, command_id="second", budget=1).run_id
            blocked = await engine.drive(second)
            assert blocked.state == "waiting_reconciliation"
            assert blocked.error == {
                "code": "prior_effect_unknown",
                "run_id": first,
                "action_id": action["id"],
            }
            assert blocked.actions[0]["attempts"] == []
            assert len(operations(tmp_path)) == 1

    with peer(tmp_path, "write") as url:
        asyncio.run(run(url))


async def drive_worker(path, url, run_id):
    async with engine_at(path, url) as engine:
        await engine.drive(run_id)


def test_local_mcp_process_crash_after_continuation_write_requires_reconciliation(tmp_path):
    path = tmp_path / "execution.sqlite"

    async def prepare(url):
        spec = graph()
        async with engine_at(path, url) as engine:
            handle = engine.submit(spec, {"value": 7}, command_id="same", budget=1)
            (required,) = (await engine.drive(handle.run_id)).pending
            engine.approve(
                handle.run_id, required["action_id"], required["digest"], command_id="approve"
            )
            action, request = await observe(engine, handle.run_id)
            assert (
                deliver(engine, handle.run_id, request, answer("region"), "reply").apply_state
                == "applied"
            )
            return handle.run_id, action

    async def recover(url, run_id, action):
        async with engine_at(path, url) as engine:
            unknown = await engine.drive(run_id)
            assert unknown.state == "waiting_reconciliation"
            assert unknown.actions[0]["status"] == "outcome_unknown"
            assert engine.store.budget(run_id) == {"limit": 1, "spent": 0, "held": 1}
            engine.reconcile(run_id, action["id"], {"applied": 7}, command_id="verified")
            assert (await engine.drive(run_id)).state == "succeeded"

    with peer(tmp_path, "write-continuation-blocked") as url:
        run_id, action = asyncio.run(prepare(url))
        child = subprocess.Popen(
            [sys.executable, "-m", "tests.test_local_mcp_form_run", str(path), url, run_id]
        )
        try:
            deadline = time.monotonic() + 10
            while not (tmp_path / "effect-committed").exists() and time.monotonic() < deadline:
                assert child.poll() is None
                time.sleep(0.02)
            assert (tmp_path / "effect-committed").exists()
        finally:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=5)
            (tmp_path / "release-effect").touch()
        asyncio.run(recover(url, run_id, action))
    assert len(operations(tmp_path)) == 2
    with closing(sqlite3.connect(tmp_path / "business.sqlite")) as db:
        assert db.execute("SELECT key,value FROM effects").fetchall() == [(action["effect_key"], 7)]


if __name__ == "__main__":
    asyncio.run(drive_worker(Path(sys.argv[1]), sys.argv[2], sys.argv[3]))
