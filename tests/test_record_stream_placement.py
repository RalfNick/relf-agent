import asyncio
import json
import os
import sys
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch

from .test_record_stream import approved, fixture, pending_count


def test_default_placement_is_capacity_bounded_and_order_independent():
    from relf_agent.record_stream_placement import _assign

    parts = ("r1", "r2", "r3", "r4", "r5", "r6")
    members = {"west": 2, "east": 5}
    placed = _assign("cohort", parts, members)
    assert _assign("cohort", parts[::-1], dict(reversed(list(members.items())))) == placed
    assert set(placed) == set(parts)
    assert list(placed.values()).count("west") == 2
    assert list(placed.values()).count("east") == 4
    assert len(_assign("cohort", parts, {"west": 2})) == 2
    assert _assign("cohort", parts, {}) == {}


@pytest.mark.skipif(not os.getenv("RALF_TEST_POSTGRES_DSN"), reason="requires actual PostgreSQL")
def test_shared_membership_fences_tokens_and_retains_catalog_revision():
    async def run():
        scope = r.Scope("stream-placement", uuid.uuid4().hex)
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        first, second, replacement = [uuid.uuid4().hex for _ in range(3)]
        group = "orders"
        async with (
            await r.PostgresRecordStreamMembershipStore.connect(dsn) as a,
            await r.PostgresRecordStreamMembershipStore.connect(dsn) as b,
        ):
            await a.initialize()
            await b.initialize(create=False)

            async def heartbeat(store, host, token, revision, digest, *, join=True, duration=3):
                return await store.announce(
                    scope,
                    group,
                    member_id=host,
                    token=token,
                    capacity=2,
                    lease_seconds=duration,
                    revision=revision,
                    commitment=digest,
                    join=join,
                )

            assert (await heartbeat(a, "a", first, 1, "1" * 64)).members == {"a": 2}
            assert await heartbeat(b, "a", replacement, 1, "1" * 64) is None
            with pytest.raises(DefinitionMismatch):
                await heartbeat(b, "b", second, 1, "2" * 64)
            current = await heartbeat(b, "b", second, 2, "2" * 64)
            assert current.revision == 2 and current.members == {"b": 2}
            stale = await heartbeat(a, "a", first, 1, "1" * 64, join=False)
            assert stale.revision == 2 and stale.members == {"b": 2}
            assert not await a.release(scope, group, "b", first)
            assert await b.release(scope, group, "b", second)
            expired = await heartbeat(a, "a", first, 2, "2" * 64, join=False, duration=0.1)
            assert expired.members == {"a": 2}
            async with asyncio.timeout(5):
                while await heartbeat(b, "a", replacement, 2, "2" * 64) is None:  # noqa: ASYNC110
                    await asyncio.sleep(0.05)
            assert await heartbeat(a, "a", first, 2, "2" * 64, join=False) is None
            assert not await a.release(scope, group, "a", first)
            assert await b.release(scope, group, "a", replacement)
            empty = await heartbeat(a, "a", first, 1, "1" * 64)
            assert empty.revision == 2 and empty.members == {}
            assert await a.release(scope, group, "a", first)

    asyncio.run(asyncio.wait_for(run(), 20))


def test_stale_catalog_observes_watermark_without_admitting_a_partition(tmp_path):
    async def run():
        reads, writes = [], []
        definition, resources = fixture(reads, writes)

        class Store:
            released = 0

            async def announce(self, scope, group_id, **registration):
                return r.RecordStreamMembershipView(7, "7" * 64, {"updated": 2})

            async def release(self, scope, group_id, member_id, token):
                self.released += 1
                return True

            async def acquire(self, *args, **kwargs):
                pytest.fail("A stale catalog attempted to acquire a partition")

            renew = is_current = acquire

        store = Store()
        with r.SQLiteInbox(tmp_path / "stale-inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "stale-runs.sqlite"), **resources),
                owned=True,
            ) as host:
                sequence = r.RecordStreamContinuation(
                    host.create_agent(definition),
                    inbox,
                    series_id="stale",
                    budget=3,
                )
                catalog = r.InMemoryRecordStreamCatalog({"stale": sequence}, revision=6)
                scheduler = r.BalancedRecordStreamScheduler(
                    catalog,
                    scope=host.scope,
                    group_id="orders",
                    member_id="stale",
                    membership_store=store,
                    lease_store=store,
                    poll_interval=0.02,
                )
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as tasks:
                    worker = tasks.create_task(scheduler.run(stop_event=stop))
                    async with asyncio.timeout(5):
                        while scheduler.placement() is None:  # noqa: ASYNC110
                            await asyncio.sleep(0.02)
                    placed = scheduler.placement()
                    assert (placed.catalog_revision, placed.caught_up) == (7, False)
                    assert placed.assignments == scheduler.status() == {}
                    stop.set()
                assert worker.result() == {} and reads == writes == []
                assert store.released == 1

    asyncio.run(asyncio.wait_for(run(), 12))


@pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)
def test_balanced_scheduler_moves_existing_partitions_on_member_join_and_loss(tmp_path):
    from temporalio.client import Client

    from .record_stream_placement_worker import PartitionSource, make_catalog

    async def waiting(scheduler, names):
        async with asyncio.timeout(20):
            while True:
                ready = scheduler.status()
                if ready.keys() == names and all(
                    row.run_state == "waiting_approval" for row in ready.values()
                ):
                    return ready
                assert all(
                    row.state not in {"error", "failed", "cancelled"} for row in ready.values()
                ), ready
                await asyncio.sleep(0.05)

    async def run():
        scope = r.Scope("stream-placement-process", uuid.uuid4().hex)
        queue = "stream-placement-" + scope.principal
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        reads, writes = [], []
        spec, resources = fixture(
            [],
            writes,
            source=PartitionSource(reads),
            page_size=1,
            max_pages=1,
        )
        worker = r.TemporalRuntime(**resources)
        engine = r.TemporalEngine(
            client, task_queue=queue, scope=scope, release=worker.orchestration_release
        )
        stop = asyncio.Event()
        try:
            async with (
                await r.PostgresInbox.connect(dsn, backend_id="placement-test-inbox") as inbox,
                await r.PostgresRecordStreamLeaseStore.connect(dsn) as leases,
                await r.PostgresRecordStreamMembershipStore.connect(dsn) as membership,
                r.build_temporal_worker(client, task_queue=queue, runtime=worker),
                r.Runtime.from_temporal(engine) as host,
            ):
                await inbox.initialize()
                await leases.initialize()
                await membership.initialize()
                owner = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-c",
                    "import asyncio; from tests.record_stream_placement_worker import main; asyncio.run(main())",
                    scope.principal,
                    queue,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                try:
                    ready = await asyncio.wait_for(owner.stdout.readline(), 25)
                    assert ready, (await owner.stderr.read()).decode()
                    refs = {
                        name: r.RunRef.from_dict(ref) for name, ref in json.loads(ready).items()
                    }
                    catalog = make_catalog(host, inbox, spec)
                    scheduler = r.BalancedRecordStreamScheduler(
                        catalog,
                        scope=scope,
                        group_id="test",
                        member_id="survivor",
                        membership_store=membership,
                        lease_store=leases,
                        max_partitions=2,
                        poll_interval=0.05,
                        operation_seconds=6,
                        membership_seconds=12,
                        lease_seconds=12,
                    )
                    async with asyncio.TaskGroup() as group:
                        runner = group.create_task(scheduler.run(stop_event=stop))
                        async with asyncio.timeout(20):
                            while True:
                                placed = scheduler.placement()
                                if placed is not None and placed.members.keys() == {
                                    "original",
                                    "survivor",
                                }:
                                    break
                                await asyncio.sleep(0.05)
                        assert not placed.unassigned and set(placed.assignments.values()) == {
                            "original",
                            "survivor",
                        }
                        assigned = {
                            name
                            for name, member in placed.assignments.items()
                            if member == "survivor"
                        }
                        inherited = await waiting(scheduler, assigned)
                        assert len(inherited) == 1
                        assert all(value.ref == refs[name] for name, value in inherited.items())
                        assert owner.returncode is None and not writes
                        owner.kill()
                        assert await asyncio.wait_for(owner.wait(), 5) != 0

                        recovered = await waiting(scheduler, {"east", "west"})
                        assert scheduler.placement().members == {"survivor": 2}
                        assert {name: item.ref for name, item in recovered.items()} == refs
                        for ref in refs.values():
                            original = await host.aattach(ref)
                            (review,) = await pending_count(original, 1, state="waiting_approval")
                            await approved(host, review)
                            assert (
                                await original.wait(wait_timeout=15, terminal_only=True)
                            ).snapshot.state == "succeeded"
                        async with asyncio.timeout(15):
                            while not all(  # noqa: ASYNC110
                                row.state == "completed" for row in scheduler.status().values()
                            ):
                                await asyncio.sleep(0.05)
                        for name, sequence in (await catalog.snapshot()).series.items():
                            checkpoint = await sequence.position()
                            assert checkpoint.closed and checkpoint.ref == refs[name]
                        stop.set()
                    assert recovered.keys() == runner.result().keys()
                    assert sorted(reads) == ["east", "west"]
                    assert sorted(item[0]["id"] for item in writes) == ["east", "west"]
                    for name, ref in refs.items():
                        history = await client.get_workflow_handle(ref.run_id).fetch_history()
                        (tmp_path / f"placement-{name}-history.json").write_text(history.to_json())
                        await r.replay_temporal_history(history, namespace=client.namespace)
                finally:
                    stop.set()
                    if owner.returncode is None:
                        owner.kill()
                    await owner.communicate()
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 120))
