import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_graph_shared_state import pause


class Source:
    identity = {"kind": "stream-fixture-source", "version": "1"}

    def __init__(self, reads):
        self.reads = reads
        self.source = r.SequenceRecordSource(
            [r.StreamRecord(key, i) for i, key in enumerate("abc")]
        )

    async def execute(self, input, config, context):
        self.reads.append(input["cursor"])
        return await self.source.execute(input, config, context)


class Operator:
    identity = {"kind": "stream-fixture-operator", "version": "1"}

    async def execute(self, input, config, context):
        return input["value"] + 10


class Sink:
    identity = {"kind": "stream-fixture-sink", "version": "1"}

    def __init__(self, calls, entered=None):
        self.calls = calls
        self.entered = entered

    async def execute(self, input, config, context):
        self.calls.append((input, context.effect_key))
        if self.entered is not None:
            self.entered.set()
        return {"recorded": True}


def fixture(
    reads,
    calls,
    *,
    page_size=2,
    max_pages=3,
    max_windows=None,
    approval=True,
    effect="read_only",
    operator=None,
    entered=None,
    sink=None,
    source=None,
):
    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec("read", "Page of order records", "read_only"), source or Source(reads)
    )
    nodes.register(
        r.NodeExecutorSpec("map", "Map order value", "read_only"), operator or Operator()
    )
    nodes.register(
        r.NodeExecutorSpec("apply", "Commit record", effect, requires_approval=approval),
        sink or Sink(calls, entered),
    )
    options = {} if max_windows is None else {"max_windows": max_windows}
    policy = r.RecordStreamPolicy(page_size=page_size, max_pages=max_pages, **options)
    spec = policy.workflow(
        "orders", nodes, source="read", operator="map", sink="apply", max_concurrency=2
    )
    resources = dict(
        providers={},
        tools=r.ToolRegistry(),
        workflow_executors=nodes,
        planners={"record-stream": policy},
        plan_verifiers={"record-stream": policy},
    )
    return spec, resources


async def approved(host, pending):
    owner = await host.aattach(r.RunRef.from_dict(pending["ref"]))
    command = "approve-" + pending["action_id"]
    receipt = await owner.approve(pending["action_id"], pending["digest"], command_id=command)
    assert (
        await owner.approve(pending["action_id"], pending["digest"], command_id=command) == receipt
    )


def test_local_single_window_does_not_pull_next_page_before_sink_drains(tmp_path):
    async def run():
        reads, calls = [], []
        spec, resources = fixture(reads, calls, max_pages=1, effect="idempotent_write")

        def open_host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources), owned=True
            )

        async with open_host() as host:
            handle = await host.create_agent(spec).submit({}, budget=12, command_id="stream")
            ref = handle.ref
            assert (await handle.wait(wait_timeout=10)).snapshot.state == "waiting_approval"
            pending = await handle.pending()
            assert len(pending) == 2 and reads == [None] and not calls
            with pytest.raises(ValidationError, match="external plan patches"):
                host.engine.patch_plan(
                    ref.run_id,
                    r.DAGProposal([r.DAGNode("page", "source")]),
                    expected_plan_revision=1,
                    command_id="patch",
                )
            await approved(host, pending[0])
            assert (await handle.wait(wait_timeout=10)).snapshot.state == "waiting_approval"
            assert len(await handle.pending()) == 1 and reads == [None]
        async with open_host() as host:
            handle = await host.aattach(ref)
            (remaining,) = await handle.pending()
            await approved(host, remaining)
            terminal = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert terminal.state == "succeeded", terminal
            assert terminal.result == {
                "pages": 1,
                "records": 2,
                "closed": False,
                "next_cursor": "2",
            }
            continued = await host.create_agent(spec).submit(
                {"cursor": terminal.result["next_cursor"]}, budget=12, command_id="remaining"
            )
            await approved(host, await pause(continued, 10))
            terminal = (await continued.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert terminal.state == "succeeded", terminal
            assert terminal.result == {
                "pages": 1,
                "records": 1,
                "closed": True,
                "next_cursor": None,
            }
        assert reads == [None, "2"]
        assert sorted(e[0]["id"] for e in calls) == list("abc")
        assert len({e[1] for e in calls}) == 3

    asyncio.run(asyncio.wait_for(run(), 40))


@pytest.mark.parametrize("mode", ["closed", "limit", "cancel", "budget"])
def test_local_windows_advance_after_original_sink_settlement_and_restore(mode, tmp_path):
    async def run():
        reads, calls = [], []
        max_windows = 2 if mode == "limit" else 3
        spec, resources = fixture(
            reads,
            calls,
            page_size=1,
            max_pages=1,
            max_windows=max_windows,
            effect="idempotent_write",
        )

        def open_host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources), owned=True
            )

        async with open_host() as host:
            handle = await host.create_agent(spec).submit(
                {}, budget=3 if mode == "budget" else 12, command_id="multi"
            )
            ref = handle.ref
            (first,) = await pending_count(handle, 1, state="waiting_approval")
            assert reads == [None] and not calls
            first_window = (await handle.diagnostics()).workflow["children"][0]["run_id"]
            with pytest.raises(ValidationError, match="external plan patches"):
                host.engine.patch_plan(
                    ref.run_id,
                    r.DAGProposal([r.DAGNode("window", "window")]),
                    expected_plan_revision=0,
                    command_id="replace-window-input",
                )
            await approved(host, first)
            if mode == "budget":
                stopped = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
                assert stopped.state == "failed" and stopped.error == {"code": "budget_exceeded"}
                assert reads == [None] and [item[0]["id"] for item in calls] == ["a"]
                return
            (second,) = await pending_count(handle, 1, state="waiting_approval")
            assert reads == [None, "1"]
            assert [item[0]["id"] for item in calls] == ["a"]

        async with open_host() as host:
            handle = await host.aattach(ref)
            assert (await handle.diagnostics()).workflow["children"][0]["run_id"] == first_window
            assert await pending_count(handle, 1, state="waiting_approval") == [second]
            if mode == "cancel":
                await handle.cancel(command_id="cancel-middle-window")
                failed = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
                assert failed.state == "cancelled"
                assert reads == [None, "1"] and len(calls) == 1
                return
            await approved(host, second)
            if mode == "closed":
                (third,) = await pending_count(handle, 1, state="waiting_approval")
                await approved(host, third)
            terminal = (await handle.wait(wait_timeout=12, terminal_only=True)).snapshot
            assert terminal.state == "succeeded", terminal
            assert terminal.result == {
                "windows": max_windows,
                "pages": max_windows,
                "records": max_windows,
                "closed": mode == "closed",
                "next_cursor": None if mode == "closed" else "2",
            }
            assert len((await handle.diagnostics()).workflow["children"]) == max_windows
            assert reads == [None, "1", "2"][:max_windows]
            assert [item[0]["id"] for item in calls] == list("abc")[:max_windows]
            assert len({item[1] for item in calls}) == max_windows

    asyncio.run(asyncio.wait_for(run(), 40))


@pytest.mark.parametrize("bad_page", ["cursor", "record"])
def test_windows_refuse_repeated_evidence_before_starting_later_sink(bad_page, tmp_path):
    async def run():
        reads, calls = [], []

        class RepeatingSource:
            identity = {"kind": "test-repeating-source", "version": "1"}

            async def execute(self, input, config, context):
                cursor = input["cursor"]
                reads.append(cursor)
                if cursor is None:
                    record, next_cursor = "a", "middle"
                elif cursor == "middle":
                    record, next_cursor = "b", "checkpoint"
                elif bad_page == "cursor":
                    record, next_cursor = "c", "middle"
                else:
                    record, next_cursor = "a", None
                return r.RecordPage([r.StreamRecord(record, 1)], next_cursor).to_dict()

        spec, resources = fixture(
            reads,
            calls,
            page_size=1,
            max_pages=2,
            max_windows=2,
            approval=False,
            source=RepeatingSource(),
        )
        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources), owned=True
        ) as host:
            result = await host.create_agent(spec).run({}, budget=12, command_id="duplicate")
            assert result.snapshot.state == "failed"
            assert reads == [None, "middle", "checkpoint"]
            assert [call[0]["id"] for call in calls] == ["a", "b"]

    asyncio.run(asyncio.wait_for(run(), 25))


def test_local_record_stream_has_independent_records_and_backpressures_source(tmp_path):
    async def run():
        reads, calls = [], []
        blocked, entered = asyncio.Event(), asyncio.Event()

        class OperatorGate(Operator):
            identity = {"kind": "stream-fixture-slow-operator", "version": "1"}

            async def execute(self, input, config, context):
                if input["id"] == "a":
                    await blocked.wait()
                return await super().execute(input, config, context)

        spec, resources = fixture(
            reads, calls, approval=False, operator=OperatorGate(), entered=entered
        )
        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources), owned=True
        ) as host:
            handle = await host.create_agent(spec).submit({}, budget=12, command_id="stream")
            try:
                await asyncio.wait_for(entered.wait(), 8)
                assert reads == [None] and [call[0] for call in calls] == [{"id": "b", "value": 11}]
            finally:
                blocked.set()
            done = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert done.result == {"pages": 2, "records": 3, "closed": True, "next_cursor": None}, (
                done
            )
            assert reads == [None, "2"] and len(calls) == 3

    asyncio.run(asyncio.wait_for(run(), 25))


def test_verifier_rejects_cycle_and_refuses_checkpoint_without_sink_ack():
    policy = r.RecordStreamPolicy(page_size=1, max_pages=2)
    record = r.StreamRecord("a", 3)
    page = r.RecordPage([record], "repeat").to_dict()
    task = {"cursor": "repeat"}
    members = ["source", "operator", "sink"]
    source = {"id": "page", "member": "source", "result": page}
    with pytest.raises(ValidationError, match="repeated a stream cursor"):
        policy.verify(r.PlanningRequest(task, members, [source], 0))
    operator = {"id": "op", "member": "operator", "result": {"id": "a", "value": 3}}
    with pytest.raises(ValidationError, match="all original sink results"):
        policy.verify(r.PlanningRequest({}, members, [source, operator], 1))
    with pytest.raises(ValidationError):
        r.RecordPage([], "resume")


@pytest.mark.parametrize("windowed", [False, True])
def test_stream_defaults_can_be_loaded_from_a_profile(tmp_path, windowed):
    options = {"page_size": 1, "max_pages": 3}
    records = [{"id": "one", "value": 1}]
    if windowed:
        options.update(max_pages=1, max_windows=2)
        records.append({"id": "two", "value": 2})
    roles = {
        name: {"adapter": "record-stream", "config": options}
        for name in ("planners", "plan_verifiers")
    }
    profile = r.RuntimeProfile(
        "stream",
        "1",
        {},
        {
            **roles,
            "workflow_executors": {
                "adapter": "record-sequence",
                "config": {"records": records},
            },
        },
    )
    with r.RuntimeBuilder().build(profile, tmp_path / "config.sqlite") as engine:
        spec = r.RecordStreamPolicy(**options).workflow(
            "profile-stream",
            engine.workflow_executors,
            source="records",
            operator="value",
            sink="value",
        )
        handle = engine.submit(spec, {}, budget=6 if windowed else 3, command_id="first")
        done = asyncio.run(engine.drive(handle.run_id))
        assert done.state == "succeeded", done
        assert done.result == {
            "pages": len(records),
            "records": len(records),
            "closed": True,
            "next_cursor": None,
            **({"windows": 2} if windowed else {}),
        }


def test_assembly_refuses_mismatched_planner_and_verifier(tmp_path):
    spec, resources = fixture([], [])
    resources["plan_verifiers"]["record-stream"] = r.RecordStreamPolicy(page_size=1)
    with r.LocalEngine(r.SQLiteStore(tmp_path / "mismatch.sqlite"), **resources) as engine:
        with pytest.raises(ValidationError, match="same planner and verifier"):
            engine.submit(spec, {}, command_id="mismatch")


def test_local_unknown_sink_result_holds_cursor_until_original_effect_is_confirmed(tmp_path):
    async def run():
        reads, calls = [], []

        class LostResponse(Sink):
            identity = {"kind": "stream-fixture-lost-response", "version": "1"}

            async def execute(self, input, config, context):
                result = await super().execute(input, config, context)
                if input["id"] == "a":
                    raise RuntimeError("lost sink receipt")
                return result

        spec, resources = fixture(
            reads,
            calls,
            page_size=1,
            max_pages=2,
            effect="unqueryable_write",
            sink=LostResponse(calls),
        )
        engine = r.LocalEngine(r.SQLiteStore(tmp_path / "unknown.sqlite"), **resources)
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(spec).submit({}, command_id="stream", budget=6)
            await approved(host, await pause(handle, 5))
            (proof,) = await pending_count(handle, 1, state="waiting_reconciliation")
            assert reads == [None] and len(calls) == 1
            assert (await handle.diagnostics()).budget["held"] == 1
            assert proof["kind"] == "reconciliation"
            owner = await host.aattach(r.RunRef.from_dict(proof["ref"]))
            await owner.reconcile(proof["action_id"], {"recorded": True}, command_id="confirmed")
            (review,) = await pending_count(handle, 1, state="waiting_approval")
            await approved(host, review)
            done = (await handle.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert done.result == {"pages": 2, "records": 2, "closed": False, "next_cursor": "2"}
            assert reads == [None, "1"] and [entry[0]["id"] for entry in calls] == ["a", "b"]

    asyncio.run(asyncio.wait_for(run(), 25))


async def pending_count(handle, count, *, state=None):
    async with asyncio.timeout(20):
        while True:
            pending = await handle.pending()
            snapshot = await handle.status()
            if len(pending) == count and (state is None or snapshot.state == state):
                return pending
            assert snapshot.state not in {"succeeded", "failed", "cancelled"}, snapshot
            await asyncio.sleep(0.05)


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("cancel", [False, True])
def test_temporal_record_stream_preserves_cursor_and_original_sink_actions(cancel):
    async def run():
        from temporalio.client import Client

        reads, calls = [], []
        spec, resources = fixture(reads, calls)
        runtime = r.TemporalRuntime(**resources)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "record-stream-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.orchestration_release,
            scope=r.Scope("record-stream", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    first = await host.create_agent(spec).submit({}, budget=15, command_id="stream")
                    ref = first.ref
                    pending = await pending_count(first, 2)
                    assert reads == [None] and not calls
                    await approved(host, pending[0])
                    remaining = await pending_count(first, 1)
                    assert reads == [None]
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    assert await pending_count(handle, 1) == remaining
                    if cancel:
                        await handle.cancel(command_id="cancel")
                    else:
                        await approved(host, remaining[0])
                        (last,) = await pending_count(handle, 1)
                        assert reads == [None, "2"]
                        await approved(host, last)
                    done = (await handle.wait(wait_timeout=25, terminal_only=True)).snapshot
                    if cancel:
                        assert done.state == "cancelled" and reads == [None] and len(calls) == 1
                    else:
                        assert done.state == "succeeded", done
                        assert done.result == {
                            "pages": 2,
                            "records": 3,
                            "closed": True,
                            "next_cursor": None,
                        }
                        assert sorted(entry[0]["value"] for entry in calls) == [10, 11, 12]
                    assert len(calls) == len({entry[1] for entry in calls})
                todo = [ref.run_id]
                while todo:
                    run_id = todo.pop()
                    info = await engine.diagnostics(run_id)
                    todo.extend(
                        child["run_id"] for child in (info.workflow or {}).get("children", ())
                    )
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 100))
