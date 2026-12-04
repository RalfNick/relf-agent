import asyncio
import os
from pathlib import Path
from uuid import uuid4

import pytest

from relf_agent import (
    AgentSpec,
    ModelResponse,
    Runtime,
    Scope,
    TemporalExecutionPolicy,
    ToolCall,
    ToolRegistry,
    ToolSpec,
    WorkflowSpec,
)
from relf_agent.errors import SessionBusy
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_activities import TemporalRuntime
from relf_agent.temporal_journal import PostgresEffectJournal
from tests.temporal_worker_fixture import runtime as write_fixture
from tests.test_local_parallel_reads import SCHEMA, LookupModel

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)


def assemble(model, handler):
    tools = ToolRegistry()
    tools.register(
        ToolSpec("lookup", "Read a test value.", SCHEMA, config={"relf_parallel_safe": True}),
        handler,
    )
    return TemporalRuntime(
        providers={"default": model},
        tools=tools,
        execution_policy=TemporalExecutionPolicy(max_parallel_read_tools=2),
    )


async def histories(client, engine, run_id, workspace):
    for name, workflow_id in (("agent", run_id), ("registry", engine.command_registry_id)):
        history = await client.get_workflow_handle(workflow_id).fetch_history()
        (workspace / f"{name}.json").write_text(history.to_json(), encoding="utf-8")
        await replay_temporal_history(history, namespace=client.namespace)


@pytest.mark.parametrize("disposition", ["resume", "cancel", "expire"])
def test_parallel_read_capacity_waits_before_original_tool_admission(tmp_path, disposition):
    async def run():
        from temporalio.client import Client

        held, release = asyncio.Event(), asyncio.Event()
        calls = []
        active = peak = 0

        async def lookup(args, context):
            nonlocal active, peak
            key = args["key"]
            calls.append(key)
            active += 1
            peak = max(peak, active)
            try:
                if key.startswith("holder:"):
                    if active == 2:
                        held.set()
                    await release.wait()
                return key
            finally:
                active -= 1

        class Model:
            identity = {"kind": "parallel-capacity-probe", "version": "1"}

            async def complete(self, messages, tools):
                results = [
                    message["tool_call_id"] for message in messages if message["role"] == "tool"
                ]
                if results:
                    return ModelResponse(output=results)
                task = messages[1]["content"]
                return ModelResponse(
                    tool_calls=tuple(
                        ToolCall("lookup", {"key": f"{task}:{name}"}, name)
                        for name in ("one", "two")
                    )
                )

        runtime = assemble(Model(), lookup)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "parallel-capacity-" + uuid4().hex
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.manifest,
            scope=Scope("parallel-capacity", queue),
            activity_timeout=20,
            drive_timeout=20,
        )
        observer = TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.manifest,
            scope=engine.scope,
            activity_timeout=2 if disposition == "expire" else 8,
            drive_timeout=20,
        )
        definition = AgentSpec("lookup", "Lookup.", ("lookup",))
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                holder = await engine.submit(definition, "holder", command_id="holder")
                try:
                    await asyncio.wait_for(held.wait(), 6)
                    waiter = await observer.submit(definition, "waiter", command_id="waiter")
                    for _ in range(150):
                        pending = await engine.diagnostics(waiter.run_id)
                        if pending.snapshot.state in {"failed", "cancelled"} or any(
                            action.get("node_capacity", {}).get("phase") == "waiting"
                            for action in pending.snapshot.actions
                        ):
                            break
                        await asyncio.sleep(0.04)
                    assert pending.snapshot.state == "running", pending.snapshot.error
                    assert pending.budget["reserved"] == 2 and pending.budget["unknown"] == 0
                    assert sorted(calls) == ["holder:one", "holder:two"]
                    assert not any(
                        "invocation_id" in entry for entry in pending.workflow["tool_executions"]
                    )
                    if disposition == "cancel":
                        receipt = await engine.cancel(waiter.run_id, command_id="cancel")
                        assert await engine.cancel(waiter.run_id, command_id="cancel") == receipt
                        stopped = await engine.diagnostics(waiter.run_id)
                        assert stopped.snapshot.state == "cancelled"
                        assert stopped.workflow["remote_stop_confirmed"]
                        assert stopped.budget["reserved"] == stopped.budget["unknown"] == 0
                    if disposition == "expire":
                        expired = await observer.drive(waiter.run_id)
                        assert expired.state == "failed" and expired.error == {
                            "code": "node_capacity_timeout"
                        }
                        for _ in range(80):
                            stopped = await engine.diagnostics(waiter.run_id)
                            if stopped.workflow["remote_stop_confirmed"]:
                                break
                            await asyncio.sleep(0.04)
                        assert stopped.workflow["remote_stop_confirmed"]
                        assert stopped.budget["reserved"] == stopped.budget["unknown"] == 0
                        assert stopped.budget["spent"] == 1 and active == 2
                finally:
                    release.set()
                assert (await engine.drive(holder.run_id)).state == "succeeded"
                done = await engine.drive(waiter.run_id)
                assert (
                    done.state
                    == {"cancel": "cancelled", "resume": "succeeded", "expire": "failed"}[
                        disposition
                    ]
                )
                if disposition == "resume":
                    assert done.result == ["one", "two"]
                actions = [action for action in done.actions if action["kind"] == "tool"]
                assert [len(action["attempts"]) for action in actions] == [1, 1]
                assert peak == 2
                assert sorted(calls) == (
                    ["holder:one", "holder:two"]
                    if disposition != "resume"
                    else ["holder:one", "holder:two", "waiter:one", "waiter:two"]
                )
            await histories(client, engine, waiter.run_id, tmp_path)
        finally:
            await observer.aclose()
            await engine.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("cancel", [False, True], ids=["approve", "cancel"])
def test_sequence_turn_keeps_session_busy_until_parallel_reads_and_controls_finish(
    tmp_path, cancel
):
    async def run():
        from temporalio.client import Client

        from relf_agent.temporal_session_state import workflow_id
        from relf_agent.types import canonical

        started, returned, approved_calls, summaries = [], [], [], []
        both_started, release_reads, second_returned = (
            asyncio.Event(),
            asyncio.Event(),
            asyncio.Event(),
        )

        async def lookup(args, context):
            key = args["key"]
            started.append(key)
            if len(started) == 2:
                both_started.set()
            await release_reads.wait()
            if key == "one":
                await second_returned.wait()
            returned.append(key)
            if key == "two":
                second_returned.set()
            return key

        async def review(args, context):
            approved_calls.append(context.action_id)
            return "verified"

        class Provider:
            identity = {"kind": "sequence-parallel-read-session", "version": "1"}

            async def complete(self, messages, tools):
                task = messages[1]["content"]
                if messages[0]["content"] == "Summarize.":
                    summaries.append(task)
                    return ModelResponse(output="summary")
                if task == "follow up":
                    return ModelResponse(output="follow-up result")
                results = [m["tool_call_id"] for m in messages if m["role"] == "tool"]
                if results:
                    assert results == ["one", "two", "review"]
                    return ModelResponse(output=results)
                return ModelResponse(
                    tool_calls=(
                        ToolCall("lookup", {"key": "one"}, "one"),
                        ToolCall("lookup", {"key": "two"}, "two"),
                        ToolCall("review", {}, "review"),
                    )
                )

        class InterruptedAcknowledgement(TemporalRuntime):
            async def acknowledge_evidence(self, request):
                return {"ok": False, "code": "test_ack_interrupted"}

        def execution(runtime_type=TemporalRuntime):
            tools = ToolRegistry()
            tools.register(
                ToolSpec("lookup", "Lookup.", SCHEMA, config={"relf_parallel_safe": True}), lookup
            )
            tools.register(
                ToolSpec("review", "Review.", {"type": "object"}, requires_approval=True), review
            )
            return runtime_type(
                providers={"default": Provider()},
                tools=tools,
                enable_sessions=True,
                execution_policy=TemporalExecutionPolicy(max_parallel_read_tools=2),
            )

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "parallel-sequence-session-" + uuid4().hex
        initial = execution(InterruptedAcknowledgement if cancel else TemporalRuntime)
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=initial.manifest,
            scope=Scope("parallel-sequence", queue),
            activity_timeout=10,
        )
        host = Runtime.from_temporal(engine)
        definition = WorkflowSpec(
            "sequence",
            (AgentSpec("read", "Read.", ("lookup", "review")), AgentSpec("summary", "Summarize.")),
        )
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=initial):
                entry = await host.open_session(definition, "chat", command_id="open")
                turn = await entry.submit("go", command_id="first")
                run_id = turn.turn.run.run_id
                try:
                    await asyncio.wait_for(both_started.wait(), 6)
                    diagnostics = await engine.diagnostics(run_id)
                    assert len(diagnostics.workflow["active_read_tools"]) == 2
                    if cancel:
                        receipt = await turn.cancel(command_id="cancel")
                        assert await turn.cancel(command_id="cancel") == receipt
                        assert not (await engine.diagnostics(run_id)).workflow[
                            "remote_stop_confirmed"
                        ]
                    with pytest.raises(SessionBusy):
                        await entry.submit("later", command_id="busy")
                finally:
                    release_reads.set()
                    if not both_started.is_set():
                        second_returned.set()
                before = await turn.wait(wait_timeout=20)
                assert before.snapshot.state == ("cancelled" if cancel else "waiting_approval")
                if cancel:
                    for _ in range(100):
                        diagnostics = await engine.diagnostics(run_id)
                        if diagnostics.workflow["deferred_evidence_acks"] == 2:
                            break
                        await asyncio.sleep(0.05)
                    assert diagnostics.workflow["deferred_evidence_acks"] == 2, diagnostics
                    assert diagnostics.workflow["remote_stop_confirmed"]
                    assert (await entry.status()).busy

            replacement = execution()
            assert replacement.manifest == initial.manifest
            async with build_temporal_worker(client, task_queue=queue, runtime=replacement):
                entry = await host.aattach_session(entry.ref)
                assert (await entry.submit("go", command_id="first")).turn == turn.turn
                attached = await host.aattach(turn.ref)
                if not cancel:
                    pending = (await attached.pending())[0]
                    assert await attached.pending() == await turn.pending()
                    target = (pending["action_id"], pending["digest"])
                    receipt = await attached.approve(*target, command_id="approve")
                    assert await attached.approve(*target, command_id="approve") == receipt
                    result = await attached.wait(wait_timeout=20, terminal_only=True)
                    assert (
                        result.snapshot.state == "succeeded" and result.snapshot.result == "summary"
                    )
                    assert approved_calls == [target[0]]
                    assert summaries == [canonical(["one", "two", "review"])]
                else:
                    assert approved_calls == summaries == []
                    await engine.drive(run_id)
                assert sorted(started) == ["one", "two"] and returned == ["two", "one"]
                for _ in range(160):
                    if not (await entry.status()).busy:
                        break
                    await asyncio.sleep(0.05)
                diagnostics = await engine.diagnostics(run_id)
                assert not (await entry.status()).busy, (
                    await entry.diagnostics(),
                    diagnostics,
                )
                assert diagnostics.workflow["remote_stop_confirmed"]
                assert diagnostics.workflow["deferred_evidence_acks"] == 0
                assert diagnostics.budget["reserved"] == diagnostics.budget["unknown"] == 0
                second = await entry.submit("follow up", command_id="second")
                assert second.turn.turn_seq == 2
                assert (
                    await second.wait(wait_timeout=20, terminal_only=True)
                ).snapshot.state == "succeeded"

            await histories(client, engine, run_id, tmp_path)
            session = await client.get_workflow_handle(workflow_id(entry.ref.key)).fetch_history()
            (tmp_path / "session.json").write_text(session.to_json(), encoding="utf-8")
            await replay_temporal_history(session, namespace=client.namespace)
        finally:
            release_reads.set()
            await host.aclose()
            await engine.aclose()

    asyncio.run(run())


def test_later_read_receipt_survives_worker_replacement(tmp_path):
    async def run():
        from temporalio.client import Client

        reads, released = [], asyncio.Event()

        async def lookup(args, context):
            reads.append(args["key"])
            if args["key"] == "one":
                await released.wait()
                raise RuntimeError("Read receipt lost")
            released.set()
            return "known result"

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "parallel-reads-" + uuid4().hex
        runtime = assemble(LookupModel(("one", "two")), lookup)
        scope = Scope("parallel", queue)
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.manifest,
            scope=scope,
            activity_timeout=5,
            drive_timeout=15,
        )
        definition = AgentSpec("lookups", "Read two values.", ("lookup",))
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                receipt = await engine.submit(definition, "go", command_id="submit")
                waiting = await engine.drive(receipt.run_id)
                assert waiting.state == "waiting_reconciliation", waiting
                assert [a["status"] for a in waiting.actions if a["kind"] == "tool"] == [
                    "outcome_unknown",
                    "receipt_received",
                ]
                first = next(a["id"] for a in waiting.actions if a["kind"] == "tool")
                assert sorted(reads) == ["one", "two"] and runtime.providers["default"].calls == 1
            replacement = assemble(LookupModel(("one", "two")), lookup)
            assert replacement.manifest == runtime.manifest
            async with build_temporal_worker(client, task_queue=queue, runtime=replacement):
                assert await engine.submit(definition, "go", command_id="submit") == receipt
                confirmed = await engine.reconcile(
                    receipt.run_id, first, "operator evidence", command_id="resolve"
                )
                assert (
                    await engine.reconcile(
                        receipt.run_id, first, "operator evidence", command_id="resolve"
                    )
                    == confirmed
                )
                done = await engine.drive(receipt.run_id)
                assert done.state == "succeeded" and done.result == ["one", "two"], done
                assert (
                    sorted(reads) == ["one", "two"] and replacement.providers["default"].calls == 1
                )
            await histories(client, engine, receipt.run_id, tmp_path)
        finally:
            await engine.aclose()

    asyncio.run(run())


def test_cancelled_batch_drains_original_calls_and_leaves_next_read_undispatched(tmp_path: Path):
    async def run():
        from temporalio.client import Client

        calls = []
        two_started, finish = asyncio.Event(), asyncio.Event()

        async def lookup(args, context):
            calls.append(args["key"])
            if len(calls) == 2:
                two_started.set()
            await finish.wait()
            return args["key"]

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "parallel-reads-" + uuid4().hex
        runtime = assemble(LookupModel(("one", "two", "three")), lookup)
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.manifest,
            scope=Scope("parallel", queue),
            activity_timeout=8,
            drive_timeout=15,
        )
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                receipt = await engine.submit(
                    AgentSpec("lookups", "Read three values.", ("lookup",)),
                    "go",
                    command_id="submit",
                )
                try:
                    await asyncio.wait_for(two_started.wait(), 5)
                    info = await engine.diagnostics(receipt.run_id)
                    assert len(info.workflow["active_read_tools"]) == 2
                    await engine.cancel(receipt.run_id, command_id="cancel")
                    info = await engine.diagnostics(receipt.run_id)
                    assert (
                        info.snapshot.state == "cancelled"
                        and not info.workflow["remote_stop_confirmed"]
                    )
                finally:
                    finish.set()
                for _ in range(100):
                    info = await engine.diagnostics(receipt.run_id)
                    if info.workflow["remote_stop_confirmed"]:
                        break
                    await asyncio.sleep(0.05)
                assert info.workflow["remote_stop_confirmed"]
                assert sorted(calls) == ["one", "two"] and runtime.providers["default"].calls == 1
                assert info.budget["reserved"] == info.budget["unknown"] == 0
            await histories(client, engine, receipt.run_id, tmp_path)
        finally:
            await engine.aclose()

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_POSTGRES_DSN"), reason="requires actual PostgreSQL")
@pytest.mark.parametrize("approved", [True, False])
def test_shared_journal_keeps_parallel_reads_and_approved_write_independent(tmp_path, approved):
    async def run():
        from psycopg import AsyncConnection
        from temporalio.client import Client

        queue = "pg-parallel-reads-" + uuid4().hex
        scope = Scope("pg-parallel", queue)
        read_order = []
        first_started, second_started = asyncio.Event(), asyncio.Event()

        async def lookup(args, context):
            if args["key"] == "one":
                first_started.set()
                await second_started.wait()
            else:
                await first_started.wait()
                second_started.set()
            read_order.append(args["key"])
            return args["key"]

        class Model:
            identity = {"kind": "mixed-pg-read-write", "version": "1"}

            async def complete(self, messages, tools):
                replies = [m["tool_call_id"] for m in messages if m["role"] == "tool"]
                if replies:
                    assert replies == ["one", "two", "write"]
                    return ModelResponse(output=replies)
                return ModelResponse(
                    tool_calls=(
                        ToolCall("lookup", {"key": "one"}, "one"),
                        ToolCall("lookup", {"key": "two"}, "two"),
                        ToolCall("write", {"label": queue}, "write"),
                    )
                )

        original = await write_fixture()
        journals = [original.journal]
        tools = original.tools
        tools.register(
            ToolSpec("lookup", "Read one item.", SCHEMA, config={"relf_parallel_safe": True}),
            lookup,
        )
        policy = TemporalExecutionPolicy(max_parallel_read_tools=2)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        definition = AgentSpec("read-and-write", "Read then request a write.", ("lookup", "write"))

        async def journal_rows(connection, run_id):
            cursor = await connection.execute(
                "SELECT effect, state, effect_key FROM ralf_temporal_effects "
                "WHERE workspace=%s AND principal=%s AND run_id=%s ORDER BY effect_key",
                (scope.workspace, scope.principal, run_id),
            )
            return await cursor.fetchall()

        async def writes(connection):
            cursor = await connection.execute(
                "SELECT effect_key, writes FROM ralf_temporal_probe_effects WHERE label=%s",
                (queue,),
            )
            return await cursor.fetchall()

        runtime = TemporalRuntime(
            providers={"default": Model()},
            tools=tools,
            journal=journals[0],
            execution_policy=policy,
        )
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.manifest,
            scope=scope,
            activity_timeout=6,
            drive_timeout=15,
        )
        try:
            async with await AsyncConnection.connect(dsn, autocommit=True) as audit:
                async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                    receipt = await engine.submit(definition, "go", command_id="submit")
                    waiting = await engine.drive(receipt.run_id)
                    assert waiting.state == "waiting_approval", waiting
                    assert read_order == ["two", "one"] and await writes(audit) == []
                    assert len(waiting.pending) == 1 and waiting.pending[0]["tool"] == "write"
                    write_action = next(a for a in waiting.actions if a.get("tool") == "write")
                    rows = await journal_rows(audit, receipt.run_id)
                    assert [(effect, state) for effect, state, _ in rows] == [
                        ("read_only", "adopted")
                    ] * 2

                journals.append(await PostgresEffectJournal.connect(dsn))
                await journals[-1].initialize()
                replacement = TemporalRuntime(
                    providers={"default": Model()},
                    tools=tools,
                    journal=journals[-1],
                    execution_policy=policy,
                )
                assert replacement.manifest == runtime.manifest
                async with build_temporal_worker(client, task_queue=queue, runtime=replacement):
                    assert await engine.submit(definition, "go", command_id="submit") == receipt
                    assert (await engine.status(receipt.run_id)).pending == waiting.pending
                    target = (receipt.run_id, write_action["id"], write_action["digest"])
                    decision = await engine.approve(
                        *target, command_id="decision", approved=approved
                    )
                    assert (
                        await engine.approve(*target, command_id="decision", approved=approved)
                        == decision
                    )
                    done = await engine.drive(receipt.run_id)
                    assert read_order == ["two", "one"]
                    observed = await journal_rows(audit, receipt.run_id)
                    durable_writes = await writes(audit)
                    if approved:
                        assert done.state == "succeeded" and done.result == ["one", "two", "write"]
                        assert set(observed) - set(rows) == {
                            ("queryable_write", "adopted", write_action["effect_key"])
                        }
                        assert durable_writes == [(write_action["effect_key"], 1)]
                    else:
                        assert done.state == "failed" and done.error == {
                            "code": "approval_rejected"
                        }
                        assert observed == rows and durable_writes == []
                    for name, data in (
                        ("journal-rows", observed),
                        ("business-writes", durable_writes),
                    ):
                        (tmp_path / f"{name}.txt").write_text(repr(data), encoding="utf-8")
                await histories(client, engine, receipt.run_id, tmp_path)
        finally:
            await engine.aclose()
            for journal in journals:
                await journal.aclose()

    asyncio.run(run())
