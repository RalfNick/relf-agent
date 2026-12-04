import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .record_stream_placement_worker import PartitionSource, make_catalog
from .test_record_stream import approved, fixture, pending_count
from .test_record_stream_scheduler import until_retired


def test_capacity_hysteresis_cooldown_and_failed_sample(monkeypatch):
    from relf_agent import record_stream_capacity as capacity

    ticks = [0.0]
    monkeypatch.setattr(capacity, "monotonic", lambda: ticks[0])
    samples = iter((0.9, None, 0.9, 0.9, 0.2, 0.2, 0.2, 0.9, 0.2, 0.2))

    async def probe():
        value = next(samples)
        if value is None:
            raise RuntimeError("Metric unavailable")
        return value

    async def run():
        policy = r.RecordStreamLoadPolicy(
            high=0.8, low=0.4, consecutive_samples=2, cooldown_seconds=5
        )
        controller = capacity._RecordStreamCapacityController(3, probe, policy, 0.1)
        assert await controller.capacity_for_heartbeat() == 3
        assert await controller.capacity_for_heartbeat() == 3
        assert controller.status.probe_available is False
        assert await controller.capacity_for_heartbeat() == 3
        assert await controller.capacity_for_heartbeat() == 2
        ticks[0] = 4.9
        assert await controller.capacity_for_heartbeat() == 2
        ticks[0] = 5.0
        assert await controller.capacity_for_heartbeat() == 2
        assert await controller.capacity_for_heartbeat() == 3
        controller.set_limit(0)
        ticks[0] = 10
        assert await controller.capacity_for_heartbeat() == 0
        assert controller.status.adaptive_limit == 3
        assert controller.status.partition_limit == 0
        with pytest.raises(ValidationError):
            controller.set_limit(4)
        controller.set_limit(2)
        assert await controller.capacity_for_heartbeat() == 2
        assert controller.status.effective_capacity == 2

    asyncio.run(run())


def test_zero_capacity_is_a_live_member_without_partition_slots():
    from relf_agent.record_stream_placement import _assign

    membership = r.RecordStreamMembershipView(1, "1" * 64, {"draining": 0, "active": 1})
    assigned = _assign("orders", ("east", "west"), membership.members)
    assert len(assigned) == 1 and set(assigned.values()) == {"active"}
    assert _assign("orders", ("east",), {"draining": 0}) == {}


def test_a_slow_probe_preserves_capacity_and_a_manual_drain():
    from relf_agent.record_stream_capacity import _RecordStreamCapacityController

    async def blocked():
        await asyncio.Event().wait()

    async def run():
        controller = _RecordStreamCapacityController(2, blocked, None, 0.01)
        assert await controller.capacity_for_heartbeat() == 2
        assert controller.status.probe_available is False
        controller.set_limit(0)
        assert await controller.capacity_for_heartbeat() == 0
        assert controller.status.pressure is None

    asyncio.run(asyncio.wait_for(run(), 1))


def test_limit_change_during_heartbeat_uses_the_capacity_actually_published():
    async def run():
        entered, release, drained = asyncio.Event(), asyncio.Event(), asyncio.Event()
        seen = []

        class Store:
            async def announce(self, scope, group_id, *, revision, commitment, **entry):
                seen.append(entry["capacity"])
                if len(seen) == 1:
                    entered.set()
                    await release.wait()
                if entry["capacity"] == 0:
                    drained.set()
                return r.RecordStreamMembershipView(
                    revision, commitment, {entry["member_id"]: entry["capacity"]}
                )

            async def release(self, scope, group_id, member_id, token):
                return True

            async def acquire(self, *args, **kwargs):
                pytest.fail("The empty catalog has no partitions")

            renew = is_current = acquire

        store = Store()
        scheduler = r.BalancedRecordStreamScheduler(
            r.InMemoryRecordStreamCatalog(),
            scope=r.Scope(),
            group_id="g",
            member_id="a",
            membership_store=store,
            lease_store=store,
            max_partitions=2,
            poll_interval=0.02,
        )
        stop = asyncio.Event()
        async with asyncio.TaskGroup() as tasks:
            worker = tasks.create_task(scheduler.run(stop_event=stop))
            await entered.wait()
            scheduler.set_partition_limit(0)
            release.set()
            await drained.wait()
            assert seen[:2] == [2, 0]
            assert scheduler.placement().members == {"a": 0}
            stop.set()
        assert worker.result() == {}

    asyncio.run(asyncio.wait_for(run(), 5))


@pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)
def test_load_and_live_capacity_changes_preserve_original_batch_and_cursor(tmp_path):
    from temporalio.client import Client

    async def matching(read, predicate):
        async with asyncio.timeout(20):
            while True:
                value = read()
                if predicate(value):
                    return value
                await asyncio.sleep(0.05)

    async def waiting(scheduler, count):
        return await matching(
            scheduler.status,
            lambda rows: (
                len(rows) == count
                and all(item.run_state == "waiting_approval" for item in rows.values())
            ),
        )

    async def run():
        scope = r.Scope("placement-capacity", uuid.uuid4().hex)
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "placement-capacity-" + scope.principal
        reads, writes = [], []
        spec, resources = fixture(
            [], writes, source=PartitionSource(reads), page_size=1, max_pages=1
        )
        worker = r.TemporalRuntime(**resources)
        engine_a, engine_b = [
            r.TemporalEngine(
                client, task_queue=queue, scope=scope, release=worker.orchestration_release
            )
            for _ in range(2)
        ]
        pressure = 0.7

        async def load_probe():
            return pressure

        try:
            async with (
                await r.PostgresInbox.connect(dsn, backend_id="capacity-inbox") as inbox_a,
                await r.PostgresInbox.connect(dsn, backend_id="capacity-inbox") as inbox_b,
                await r.PostgresRecordStreamMembershipStore.connect(dsn) as mem_a,
                await r.PostgresRecordStreamMembershipStore.connect(dsn) as mem_b,
                await r.PostgresRecordStreamLeaseStore.connect(dsn) as lease_a,
                await r.PostgresRecordStreamLeaseStore.connect(dsn) as lease_b,
                r.build_temporal_worker(client, task_queue=queue, runtime=worker),
                r.Runtime.from_temporal(engine_a) as host_a,
                r.Runtime.from_temporal(engine_b) as host_b,
            ):
                await inbox_a.initialize()
                await inbox_b.initialize()
                await mem_a.initialize()
                await lease_a.initialize()
                await mem_b.initialize(create=False)
                await lease_b.initialize(create=False)
                catalog_a, catalog_b = (
                    make_catalog(host_a, inbox_a, spec),
                    make_catalog(host_b, inbox_b, spec),
                )
                a = r.BalancedRecordStreamScheduler(
                    catalog_a,
                    scope=scope,
                    group_id="orders",
                    member_id="a",
                    membership_store=mem_a,
                    lease_store=lease_a,
                    max_partitions=3,
                    poll_interval=0.05,
                    load_probe=load_probe,
                    load_policy=r.RecordStreamLoadPolicy(
                        high=0.8,
                        low=0.4,
                        consecutive_samples=2,
                        cooldown_seconds=10,
                    ),
                )
                b = r.BalancedRecordStreamScheduler(
                    catalog_b,
                    scope=scope,
                    group_id="orders",
                    member_id="b",
                    membership_store=mem_b,
                    lease_store=lease_b,
                    max_partitions=2,
                    poll_interval=0.05,
                )
                b.set_partition_limit(1)
                stop_a, stop_b = asyncio.Event(), asyncio.Event()
                async with asyncio.TaskGroup() as tasks:
                    tasks.create_task(a.run(stop_event=stop_a))
                    initial = await waiting(a, 2)
                    refs = {name: row.ref for name, row in initial.items()}
                    tasks.create_task(b.run(stop_event=stop_b))
                    placed = await matching(
                        b.placement,
                        lambda view: view is not None and view.members == {"a": 3, "b": 1},
                    )
                    assert set(placed.assignments.values()) == {"a"}
                    pressure = 0.95
                    await matching(a.capacity_status, lambda state: state.adaptive_limit == 2)
                    pressure = 0.7
                    moved = await waiting(b, 1)
                    assert all(row.ref == refs[name] for name, row in moved.items())
                    assert b.placement().members == {"a": 2, "b": 1}
                    assert not writes

                    a.set_partition_limit(0)
                    drained = await matching(
                        b.placement, lambda view: view.members == {"a": 0, "b": 1}
                    )
                    assert len(drained.unassigned) == 1
                    for name in refs:
                        await until_retired(a, name)
                    assert a.status() == {}
                    b.set_partition_limit(2)
                    recovered = await waiting(b, 2)
                    assert b.placement().members == {"a": 0, "b": 2}
                    assert {name: row.ref for name, row in recovered.items()} == refs

                    for ref in refs.values():
                        original = await host_b.aattach(ref)
                        (review,) = await pending_count(original, 1, state="waiting_approval")
                        await approved(host_b, review)
                    await matching(
                        b.status,
                        lambda rows: all(row.state == "completed" for row in rows.values()),
                    )
                    for name, sequence in (await catalog_b.snapshot()).series.items():
                        position = await sequence.position()
                        assert position.closed and position.ref == refs[name]
                    assert sorted(reads) == ["east", "west"]
                    assert sorted(item[0]["id"] for item in writes) == ["east", "west"]
                    stop_a.set()
                    stop_b.set()
                for name, ref in refs.items():
                    history = await client.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / f"capacity-{name}-history.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine_a.aclose()
            await engine_b.aclose()

    asyncio.run(asyncio.wait_for(run(), 105))
