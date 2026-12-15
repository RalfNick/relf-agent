"""Scoped Coding tree deadlines use original child identities and stop receipts."""

import asyncio
import os
import time
from dataclasses import asdict

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict

from .test_temporal_coding_deadlines import coding, definition
from .test_temporal_coding_service import wait_until

pytestmark = pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)


def tree(kind):
    leaf = definition()
    graph = r.GraphWorkflowSpec("graph", [r.GraphNode("work", agent=leaf)])
    if kind == "graph":
        return graph
    if kind == "team":
        return r.TeamSpec("team", {"work": leaf})
    if kind == "dynamic":
        return r.DynamicWorkflowSpec("plan", {"work": leaf}, plan_mode="dag")
    return r.TeamSpec(
        "outer", {"first": graph, "later": leaf}, strategy="sequential", child_budget=24
    )


async def view(client, engine, run_id, kind):
    return await client.get_workflow_handle(run_id).query(
        "view", {"scope": asdict(engine.scope), "kind": kind}
    )


async def evidence(client, run_id, name, tmp_path, *, parent):
    history = await client.get_workflow_handle(run_id).fetch_history()
    first = history.events[0].workflow_execution_started_event_attributes
    assert first.workflow_type.name == (
        "ralf.temporal.parent.v1" if parent else "ralf.temporal.run.v1"
    )
    await r.replay_temporal_history(history, namespace=client.namespace)
    (tmp_path / f"{name}-history.json").write_text(history.to_json())
    return first


@pytest.mark.parametrize("kind", ["graph", "team", "dynamic"])
def test_expired_coding_tree_has_original_admission_and_no_children(tmp_path, monkeypatch, kind):
    async def scenario():
        async with coding(tmp_path, monkeypatch, composition=True) as (
            client,
            engine,
            worker,
            journal,
            targets,
        ):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                spec, cutoff = tree(kind), time.time() - 1
                run = await runtime.submit(spec, "task", command_id="expire", deadline_at=cutoff)
                ident = run.ref.run_id
                targets.append(ident)
                done = (await run.wait(wait_timeout=20, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
                proof = await view(client, engine, ident, "coding_composition_proof")
                assert proof["physical_stopped"] and proof["namespace"]["id"]
                assert await view(client, engine, ident, "coding_composition_children") == []
                assert await journal.pending_resources(engine.scope) == ()
                assert not (tmp_path / "native-submissions.jsonl").exists()
                duplicate = await runtime.submit(
                    spec, "task", command_id="expire", deadline_at=cutoff
                )
                assert (duplicate.ref, duplicate.receipt) == (run.ref, run.receipt)
                with pytest.raises(IdempotencyConflict):
                    await runtime.submit(spec, "task", command_id="expire")
                await evidence(client, ident, "root", tmp_path, parent=True)

    asyncio.run(asyncio.wait_for(scenario(), 90))


def test_nested_coding_deadline_preserves_inflight_stop_and_skips_later_member(
    tmp_path, monkeypatch
):
    async def scenario():
        async with coding(tmp_path, monkeypatch, composition=True) as (
            client,
            engine,
            worker,
            journal,
            targets,
        ):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                cutoff = time.time() + 32
                run = await runtime.submit(
                    tree("nested"), "task", command_id="nested", budget=64, deadline_at=cutoff
                )
                root = run.ref.run_id
                targets.append(root)
                waiting = await wait_until(
                    run.status, lambda value: value.state == "waiting_approval", wait_seconds=25
                )
                (item,) = waiting.pending
                (inner,) = await view(client, engine, root, "coding_composition_children")
                inner_id, leaf_id = inner["run_id"], item["run_id"]
                targets.extend((inner_id, leaf_id))
                assert inner_id != leaf_id
                fail_kill = tmp_path / "fail-kill"
                fail_kill.touch()
                counter = tmp_path / "native-submissions.jsonl"
                try:
                    await engine.approve(
                        leaf_id, item["action_id"], item["digest"], command_id="approve"
                    )
                    await wait_until(
                        lambda: asyncio.to_thread(
                            lambda: counter.read_text() if counter.exists() else ""
                        ),
                        lambda value: len(value.splitlines()) == 2,
                        wait_seconds=max(0, cutoff - time.time()),
                    )
                    assert time.time() < cutoff
                    await wait_until(run.status, lambda value: value.state == "cancelling")
                    proof = await view(client, engine, root, "coding_composition_proof")
                    assert not proof["physical_stopped"]
                    assert len(await journal.pending_resources(engine.scope)) == 1
                    info = await run.diagnostics()
                    assert info.budget["reserved"] + info.budget["unknown"] > 0
                finally:
                    fail_kill.unlink(missing_ok=True)
                await engine.drive(leaf_id)
                await engine.drive(root)
                done = await wait_until(
                    run.status, lambda value: value.state == "cancelled", wait_seconds=45
                )
                assert done.error == {"code": "deadline_exceeded"}
                proof = await view(client, engine, root, "coding_composition_proof")
                assert proof["physical_stopped"]
                links = await view(client, engine, root, "coding_composition_children")
                assert [entry["run_id"] for entry in links] == [inner_id]
                requests = [
                    (await view(client, engine, ident, "coding_composition_proof"))["request"]
                    for ident in (root, inner_id, leaf_id)
                ]
                assert {item["deadline_at"] for item in requests} == {cutoff}
                assert requests[1]["coding_parent"]["parent_run_id"] == root
                assert requests[2]["coding_parent"]["parent_run_id"] == inner_id
                assert len(counter.read_text().splitlines()) == 2
                await evidence(client, root, "root", tmp_path, parent=True)
                await evidence(client, inner_id, "inner", tmp_path, parent=True)
                await evidence(client, leaf_id, "leaf", tmp_path, parent=False)

    asyncio.run(asyncio.wait_for(scenario(), 135))


@pytest.mark.parametrize("timed", [False, True], ids=["untimed", "future"])
def test_coding_graph_adopts_original_child_and_keeps_receipt(tmp_path, monkeypatch, timed):
    async def scenario():
        async with coding(tmp_path, monkeypatch, mode="completed", composition=True) as (
            client,
            engine,
            worker,
            journal,
            targets,
        ):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                spec = tree("graph")
                cutoff = time.time() + 60 if timed else None
                run = await runtime.submit(spec, "task", command_id="complete", deadline_at=cutoff)
                root = run.ref.run_id
                targets.append(root)
                waiting = await wait_until(
                    run.status, lambda value: value.state == "waiting_approval"
                )
                (item,) = waiting.pending
                child = item["run_id"]
                targets.append(child)
                await engine.approve(child, item["action_id"], item["digest"], command_id="approve")
                done = (await run.wait(wait_timeout=25, terminal_only=True)).snapshot
                assert done.state == "succeeded" and done.result == {"work": "finished"}
                duplicate = await runtime.submit(
                    spec, "task", command_id="complete", deadline_at=cutoff
                )
                assert (duplicate.ref, duplicate.receipt) == (run.ref, run.receipt)
                child_proof = await view(client, engine, child, "coding_composition_proof")
                assert child_proof["request"].get("deadline_at") == cutoff
                assert (
                    child_proof["physical_stopped"]
                    and await journal.pending_resources(engine.scope) == ()
                )
                assert len((tmp_path / "native-submissions.jsonl").read_text().splitlines()) == 2
                await evidence(client, root, "root", tmp_path, parent=True)
                await evidence(client, child, "leaf", tmp_path, parent=False)

    asyncio.run(asyncio.wait_for(scenario(), 100))
