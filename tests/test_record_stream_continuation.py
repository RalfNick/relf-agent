import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, IdempotencyConflict, ValidationError

from .test_partitioned_record_stream import fixture as partition_fixture
from .test_record_stream import approved, fixture, pending_count


def test_resume_original_batch_after_lost_receipt_and_share_successor(tmp_path):
    async def run():
        reads, calls = [], []
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1)
        lost = []

        class LostReceipt(r.SQLiteInbox):
            def complete(self, scope, message, result):
                if "ref" in result:
                    lost.append(r.RunRef.from_dict(result["ref"]))
                    raise r.HandoffError("lost batch receipt")
                return super().complete(scope, message, result)

        def host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources), owned=True
            )

        def series(runtime, inbox):
            return r.RecordStreamContinuation(
                runtime.create_agent(definition), inbox, series_id="orders", budget=3
            )

        path = tmp_path / "inbox.sqlite"
        with LostReceipt(path) as inbox:
            async with host() as runtime:
                with pytest.raises(r.HandoffError, match="lost batch receipt"):
                    await series(runtime, inbox).advance(0)
                assert len(lost) == 1
                original = await runtime.aattach(lost[0])
                (review,) = await pending_count(original, 1, state="waiting_approval")
                assert reads == [None] and not calls

        with r.SQLiteInbox(path) as inbox:
            async with host() as runtime:
                chain = series(runtime, inbox)
                first = await chain.run(max_batches=3, wait_timeout=5)
                assert first.ref == lost[0] and first.index == 0 and first.next_index is None
                assert first.snapshot.state == "waiting_approval"
                with pytest.raises(ValidationError, match="settled"):
                    await chain.advance(1)
                assert reads == [None]
                await approved(runtime, review)
                joined = await asyncio.gather(
                    chain.run(max_batches=2, wait_timeout=10),
                    chain.run(max_batches=2, wait_timeout=10),
                )
                assert joined[0].ref == joined[1].ref and joined[0].index == 1
                assert reads == [None, "1"] and len(calls) == 1
                second = await runtime.aattach(joined[0].ref)
                (review,) = await pending_count(second, 1, state="waiting_approval")
                await approved(runtime, review)
                third = await chain.run(start=1, max_batches=2, wait_timeout=10)
                assert third.index == 2 and third.ref != joined[0].ref
                (_,) = await pending_count(
                    await runtime.aattach(third.ref), 1, state="waiting_approval"
                )
                assert reads == [None, "1", "2"]
                assert [item[0]["id"] for item in calls] == ["a", "b"]

    asyncio.run(asyncio.wait_for(run(), 35))


def test_changed_release_cannot_start_successor(tmp_path):
    async def run():
        reads, calls = [], []
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1, approval=False)
        path = tmp_path / "stream.sqlite"
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(path), **resources), owned=True
            ) as host:
                chain = r.RecordStreamContinuation(
                    host.create_agent(definition), inbox, series_id="fixed", budget=3
                )
                first = await chain.run(max_batches=1, wait_timeout=5)
                assert first.next_index == 1
            changed = r.RecordStreamPolicy(page_size=1, max_pages=1, version="2")
            resources["planners"] = resources["plan_verifiers"] = {"record-stream": changed}
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(path), **resources), owned=True
            ) as host:
                chain = r.RecordStreamContinuation(
                    host.create_agent(definition), inbox, series_id="fixed", budget=3
                )
                with pytest.raises((DefinitionMismatch, IdempotencyConflict)):
                    await chain.advance(1)
                assert reads == [None] and len(calls) == 1

    asyncio.run(asyncio.wait_for(run(), 20))


def test_live_drift_is_refused_inside_original_local_submission(tmp_path):
    async def run():
        reads, calls = [], []
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1, approval=False)
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources), owned=True
            ) as host:
                chain = r.RecordStreamContinuation(
                    host.create_agent(definition),
                    inbox,
                    series_id="drift",
                    budget=3,
                )
                first = await chain.run(max_batches=1, wait_timeout=5)
                assert first.next_index == 1
                attach = host.aattach

                async def without_predecessor(ref):
                    assert ref != first.ref, "the accepted cursor has its own durable checkpoint"
                    return await attach(ref)

                host.aattach = without_predecessor
                runtime = host.engine._orchestration
                old = runtime.planners["record-stream"]
                new = r.RecordStreamPolicy(page_size=1, max_pages=1, version="2")
                runtime.planners["record-stream"] = runtime.verifiers["record-stream"] = new
                with pytest.raises(DefinitionMismatch, match="original Release"):
                    await chain.advance(1, wait_timeout=5)
                assert reads == [None] and len(calls) == 1
                runtime.planners["record-stream"] = runtime.verifiers["record-stream"] = old
                recovered = await chain.advance(1, wait_timeout=5)
                assert recovered.snapshot.state == "succeeded" and recovered.next_index == 2
                assert reads == [None, "1"] and len(calls) == 2

    asyncio.run(asyncio.wait_for(run(), 25))


def test_series_blocks_a_cross_root_cursor_cycle_before_sink(tmp_path):
    async def run():
        reads, calls = [], []

        class CyclingSource:
            identity = {"kind": "cycling-source", "version": "1"}

            async def execute(self, input, config, context):
                cursor = input["cursor"]
                reads.append(cursor)
                return r.RecordPage(
                    [r.StreamRecord(cursor, 1)], "b" if cursor == "a" else "a"
                ).to_dict()

        definition, resources = fixture(
            reads, calls, page_size=1, max_pages=1, approval=False, source=CyclingSource()
        )
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources), owned=True
            ) as host:
                chain = r.RecordStreamContinuation(
                    host.create_agent(definition),
                    inbox,
                    series_id="cycle",
                    input={"cursor": "a"},
                    budget=3,
                )
                last = await chain.run(max_batches=2, wait_timeout=5)
                assert last.index == 1 and last.next_index == 2
                with pytest.raises(IdempotencyConflict):
                    await chain.advance(2, wait_timeout=5)
                assert reads == ["a", "b"] and [row[0]["id"] for row in calls] == reads

    asyncio.run(asyncio.wait_for(run(), 20))


def test_series_removes_closed_partitions_from_new_roots(tmp_path):
    async def run():
        calls = []
        definition, resources = partition_fixture(calls, west_two=True)
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "partition.sqlite"), **resources), owned=True
            ) as host:
                chain = r.RecordStreamContinuation(
                    host.create_agent(definition),
                    inbox,
                    series_id="regional",
                    budget=6,
                )
                first = await chain.run(max_batches=3, wait_timeout=8)
                assert first.snapshot.state == "waiting_approval" and first.next_index is None
                root = await host.aattach(first.ref)
                (review,) = await pending_count(root, 1, state="waiting_approval")
                await approved(host, review)
                last = await chain.run(max_batches=3, wait_timeout=8)
                assert last.index == 1 and last.next_index is None
                assert last.snapshot.state == "succeeded" and last.snapshot.result["closed"]
                assert set(last.snapshot.result["partitions"]) == {"west"}
                assert sorted(row[0]["id"] for row in calls) == ["east", "west", "west-last"]

    asyncio.run(asyncio.wait_for(run(), 30))


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS") or not os.getenv("RALF_TEST_POSTGRES_DSN"),
    reason="requires actual Temporal and PostgreSQL",
)
def test_temporal_reconnects_series_and_reuses_concurrently_accepted_successor():
    from temporalio.client import Client

    async def run():
        reads, calls, lost = [], [], []
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1)
        scope = r.Scope("series", uuid.uuid4().hex)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "series-" + scope.principal
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]

        class LostReceipt(r.PostgresInbox):
            async def complete(self, scope, message, result):
                if "ref" in result:
                    lost.append(r.RunRef.from_dict(result["ref"]))
                    raise r.HandoffError("lost batch receipt")
                await super().complete(scope, message, result)

        worker = r.TemporalRuntime(**resources)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=scope,
            release=worker.orchestration_release,
            activity_timeout=15,
        )

        def series(host, inbox):
            return r.RecordStreamContinuation(
                host.create_agent(definition),
                inbox,
                series_id="orders",
                budget=3,
            )

        try:
            async with await LostReceipt.connect(dsn, backend_id="series") as inbox:
                await inbox.initialize()
                async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                    async with r.Runtime.from_temporal(engine) as host:
                        with pytest.raises(r.HandoffError, match="lost batch receipt"):
                            await series(host, inbox).advance(0)
                        (ref,) = lost
                        original = await host.aattach(ref)
                        (review,) = await pending_count(original, 1, state="waiting_approval")
                        assert reads == [None] and not calls
            async with await r.PostgresInbox.connect(dsn, backend_id="series") as inbox:
                replacement = r.TemporalRuntime(**resources)
                assert replacement.orchestration_release == engine.release
                async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
                    async with r.Runtime.from_temporal(engine) as host:
                        chain = series(host, inbox)
                        recovered = await chain.run(max_batches=3, wait_timeout=10)
                        assert (
                            recovered.ref == ref and recovered.snapshot.state == "waiting_approval"
                        )
                        original = await host.aattach(ref)
                        assert await pending_count(original, 1, state="waiting_approval") == [
                            review
                        ]
                        await approved(host, review)
                        assert (
                            await original.wait(wait_timeout=25, terminal_only=True)
                        ).snapshot.state == "succeeded"
                        left, right = await asyncio.gather(
                            chain.advance(1, wait_timeout=15), chain.advance(1, wait_timeout=15)
                        )
                        assert left.ref == right.ref and left.ref != ref
                        assert left.snapshot.state == "waiting_approval"
                        assert reads == [None, "1"] and [entry[0]["id"] for entry in calls] == ["a"]
                        successor = await host.aattach(left.ref)
                        (review_next,) = await pending_count(successor, 1, state="waiting_approval")
                        await approved(host, review_next)
                        assert (
                            await successor.wait(wait_timeout=25, terminal_only=True)
                        ).snapshot.state == "succeeded"
                    for run_id in (ref.run_id, successor.ref.run_id, review["ref"]["run_id"]):
                        history = await client.get_workflow_handle(run_id).fetch_history()
                        await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 110))
