"""Absolute Coding deadlines preserve the native Action and physical stop evidence."""

import asyncio
import os
import socket
import sys
import time
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict
from tests import temporal_coding_worker_fixture as fixture
from tests.test_codex_runner import native_fixture
from tests.test_temporal_coding_service import wait_until

pytestmark = pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)


@asynccontextmanager
async def coding(tmp_path, monkeypatch, *, mode="hang_turn", composition=False):
    import psycopg
    from psycopg import sql
    from temporalio.client import Client, WorkflowExecutionStatus

    suffix = uuid4().hex
    queue, schema = "coding-deadline-" + suffix, "coding_deadline_" + suffix
    root = tmp_path / "runner"
    root.mkdir(mode=0o700)
    executable = native_fixture(tmp_path, mode)
    sock_path = Path("/private/tmp") / ("relf-duration-" + suffix[:12] + ".sock")
    host = "unix://" + str(sock_path)
    executable.write_text(executable.read_text().replace("unix:///fixture/docker.sock", host))
    for name, value in {
        "ROOT": str(root),
        "DOCKER": str(executable),
        "HOST": host,
        "SCHEMA": schema,
        "QUEUE": queue,
    }.items():
        monkeypatch.setenv("RALF_CODING_" + name, value)

    async with await psycopg.AsyncConnection.connect(
        os.environ["RALF_TEST_POSTGRES_DSN"], autocommit=True
    ) as admin:
        with socket.socket(socket.AF_UNIX) as sock:
            sock.bind(str(sock_path))
            await admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            try:
                published, native, journal = await fixture.runtime(request_timeout=45)
                if composition:
                    published = r.TemporalRuntime(
                        providers=published.providers,
                        tools=published.tools,
                        journal=published.journal,
                        binding_catalog=published.binding_catalog,
                        coding_execution=True,
                        coding_composition=True,
                    )
                client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
                engine = r.TemporalEngine(
                    client,
                    task_queue=queue,
                    release=published.orchestration_release if composition else published.manifest,
                    scope=r.Scope("coding-service", queue),
                    activity_timeout=45,
                )

                @asynccontextmanager
                async def worker():
                    async with r.build_temporal_worker(
                        client, task_queue=queue, runtime=published, release=engine.release
                    ) as running:
                        try:
                            yield running
                        finally:
                            if composition:
                                # The native owner still verifies the original tree
                                # while retiring. Keep Workflow pollers available.
                                await native.aclose()

                targets = []
                try:
                    yield client, engine, worker, journal, targets
                finally:
                    for run_id in targets:
                        handle = client.get_workflow_handle(run_id)
                        if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:
                            await handle.terminate("owned Coding deadline fixture cleanup")
                    await engine.aclose()
                    await native.aclose()
                    await journal.aclose()
                    await published.journal.aclose()
            finally:
                await admin.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
                )
                sock_path.unlink(missing_ok=True)


def definition(sequence=False):
    first = r.AgentSpec("code", "Perform the approved project action.", tools=("coding",))
    return r.WorkflowSpec("sequence", (first, first)) if sequence else first


async def history(client, run_id, tmp_path):
    record = await client.get_workflow_handle(run_id).fetch_history()
    await r.replay_temporal_history(record, namespace=client.namespace)
    (tmp_path / "run-history.json").write_text(record.to_json())
    assert record.events[0].workflow_execution_started_event_attributes.workflow_type.name == (
        "ralf.temporal.run.v1"
    )
    return record


@pytest.mark.parametrize("sequence", [False, True], ids=["agent", "sequence"])
def test_expired_coding_run_preserves_receipt_without_native_claim(tmp_path, monkeypatch, sequence):
    async def scenario():
        async with coding(tmp_path, monkeypatch) as (client, engine, worker, journal, targets):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                spec = definition(sequence)
                cutoff = time.time() - 1
                run = await runtime.submit(spec, "task", command_id="original", deadline_at=cutoff)
                targets.append(run.ref.run_id)
                done = (await run.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
                assert not done.actions and await journal.pending_resources(engine.scope) == ()
                assert not (tmp_path / "native-submissions.jsonl").exists()
                duplicate = await runtime.submit(
                    spec, "task", command_id="original", deadline_at=cutoff
                )
                assert (duplicate.ref, duplicate.receipt) == (run.ref, run.receipt)
                with pytest.raises(IdempotencyConflict):
                    await runtime.submit(spec, "task", command_id="original")
                await history(client, run.ref.run_id, tmp_path)

    asyncio.run(asyncio.wait_for(scenario(), 80))


def test_coding_deadline_holds_original_action_until_physical_stop(tmp_path, monkeypatch):
    async def scenario():
        async with coding(tmp_path, monkeypatch) as (client, engine, worker, journal, targets):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                cutoff = time.time() + 18
                run = await runtime.submit(
                    definition(), "task", command_id="original", deadline_at=cutoff
                )
                targets.append(run.ref.run_id)
                waiting = await wait_until(
                    run.status, lambda value: value.state == "waiting_approval"
                )
                pending = waiting.pending[0]
                counter = tmp_path / "native-submissions.jsonl"
                fail_kill = tmp_path / "fail-kill"
                fail_kill.touch()
                try:
                    await engine.approve(
                        run.ref.run_id,
                        pending["action_id"],
                        pending["digest"],
                        command_id="approve",
                    )
                    await wait_until(
                        lambda: asyncio.to_thread(
                            lambda: counter.read_text() if counter.exists() else ""
                        ),
                        lambda value: len(value.splitlines()) == 2,
                        wait_seconds=14,
                    )
                    await wait_until(run.status, lambda value: value.state == "cancelling")
                    info = await run.diagnostics()
                    action = next(
                        a for a in info.snapshot.actions if a["id"] == pending["action_id"]
                    )
                    assert info.snapshot.error == {"code": "deadline_exceeded"}
                    assert not action["delegated_execution"]["fenced"]
                    assert len(action["attempts"]) == 1
                    assert info.budget["reserved"] + info.budget["unknown"] == 1
                    assert len(await journal.pending_resources(engine.scope)) == 1
                finally:
                    fail_kill.unlink(missing_ok=True)
                await engine.drive(run.ref.run_id)
                done = await wait_until(run.status, lambda value: value.state == "cancelled")
                action = next(a for a in done.actions if a["id"] == pending["action_id"])
                assert done.error == {"code": "deadline_exceeded"}
                assert action["delegated_execution"]["fenced"]
                assert not action["delegated_execution"]["pending_stop"]
                assert len(action["attempts"]) == 1 and len(counter.read_text().splitlines()) == 2
                await history(client, run.ref.run_id, tmp_path)

    asyncio.run(asyncio.wait_for(scenario(), 105))


@asynccontextmanager
async def old_worker(tmp_path):
    # The old SDK may retain its abandoned initialization coroutine after the
    # expected KeyError. Keep that legacy path in its own Worker process.
    log = tmp_path / "old-worker.log"
    program = """
import asyncio
import os
from relf_agent.temporal import build_temporal_worker
from temporalio.client import Client
from tests.temporal_coding_worker_fixture import runtime

async def main():
    client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
    published, _, _ = await runtime(request_timeout=45)
    async with build_temporal_worker(
        client, task_queue=os.environ["RALF_CODING_QUEUE"], runtime=published
    ):
        print("OLD_DEADLINE_WORKER_READY", flush=True)
        await asyncio.Event().wait()

asyncio.run(main())
"""
    with log.open("w") as output:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-c", program, stdout=output, stderr=output
        )
        try:
            await wait_until(
                lambda: asyncio.to_thread(log.read_text),
                lambda value: "OLD_DEADLINE_WORKER_READY" in value,
                wait_seconds=15,
            )
            yield
        finally:
            if process.returncode is None:
                process.terminate()
            await asyncio.wait_for(process.wait(), 10)


def test_coding_deadline_start_is_parked_on_old_worker_then_recovers(tmp_path, monkeypatch):
    from dataclasses import asdict

    from relf_agent.temporal_absolute_deadlines import CODING_START
    from relf_agent.temporal_bindings import normalize_request
    from relf_agent.types import digest, submission_request

    async def scenario():
        async with coding(tmp_path, monkeypatch) as (client, engine, worker, journal, targets):
            spec, cutoff = definition(), time.time() - 1
            command = "needs-compatible-worker"
            scope = asdict(engine.scope)
            ident = "ralf-temporal-" + digest([scope, command])
            request = normalize_request(submission_request(spec, "task"), engine.release)
            request["deadline_at"] = cutoff
            # Configure the previously published Worker registration with its unchanged native class.
            async with old_worker(tmp_path):
                handle = await client.start_workflow(
                    "ralf.temporal.run.v1",
                    {
                        "scope": scope,
                        "command_id": command,
                        CODING_START: request,
                        "manifest": engine.release,
                        "activity_timeout": engine.activity_timeout,
                    },
                    id=ident,
                    task_queue=engine.task_queue,
                )
                targets.append(ident)
                stalled = await wait_until(
                    handle.fetch_history,
                    lambda saved: any(
                        event.HasField("workflow_task_failed_event_attributes")
                        for event in saved.events
                    ),
                    wait_seconds=15,
                )
                assert not any(
                    e.HasField("activity_task_scheduled_event_attributes") for e in stalled.events
                )
                (tmp_path / "old-worker.json").write_text(stalled.to_json())
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                run = await runtime.submit(spec, "task", command_id=command, deadline_at=cutoff)
                assert run.ref.run_id == ident
                done = (await run.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
                assert not done.actions and await journal.pending_resources(engine.scope) == ()
                assert not (tmp_path / "native-submissions.jsonl").exists()
                await history(client, ident, tmp_path)

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_original_pending_coding_approval_expires_across_worker_replacement(tmp_path, monkeypatch):
    async def scenario():
        async with coding(tmp_path, monkeypatch) as (client, engine, worker, journal, targets):
            cutoff = time.time() + 12
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                run = await runtime.submit(
                    definition(), "task", command_id="waiting", deadline_at=cutoff
                )
                targets.append(run.ref.run_id)
                waiting = await wait_until(
                    run.status, lambda value: value.state == "waiting_approval"
                )
                pending = waiting.pending[0]
            await asyncio.sleep(max(0, cutoff - time.time()))
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                resumed = await runtime.aattach(run.ref)
                receipt = await engine.approve(
                    run.ref.run_id,
                    pending["action_id"],
                    pending["digest"],
                    command_id="late-approval",
                )
                assert receipt.outcome == {"rejected": True, "reason": "target_closed"}
                done = (await resumed.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert done.state == "cancelled" and done.error == {"code": "deadline_exceeded"}
                assert not done.pending and await journal.pending_resources(engine.scope) == ()
                assert not (tmp_path / "native-submissions.jsonl").exists()
                await history(client, run.ref.run_id, tmp_path)

    asyncio.run(asyncio.wait_for(scenario(), 80))


def test_untimed_coding_keeps_original_native_receipt_and_history(tmp_path, monkeypatch):
    async def scenario():
        async with coding(tmp_path, monkeypatch, mode="completed") as (
            client,
            engine,
            worker,
            journal,
            targets,
        ):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                run = await runtime.submit(definition(), "task", command_id="untimed")
                targets.append(run.ref.run_id)
                waiting = await wait_until(
                    run.status, lambda value: value.state == "waiting_approval"
                )
                pending = waiting.pending[0]
                receipt = await engine.approve(
                    run.ref.run_id,
                    pending["action_id"],
                    pending["digest"],
                    command_id="approve",
                )
                done = (await run.wait(wait_timeout=20, terminal_only=True)).snapshot
                assert done.state == "succeeded" and done.result == "finished"
                assert len((tmp_path / "native-submissions.jsonl").read_text().splitlines()) == 2
                assert await journal.pending_resources(engine.scope) == ()
                assert (
                    await engine.approve(
                        run.ref.run_id,
                        pending["action_id"],
                        pending["digest"],
                        command_id="approve",
                    )
                    == receipt
                )
                await history(client, run.ref.run_id, tmp_path)

    asyncio.run(asyncio.wait_for(scenario(), 90))
