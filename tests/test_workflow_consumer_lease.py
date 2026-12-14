"""Active consumer replicas keep ownership without delaying failed-peer recovery."""

import asyncio

import pytest

import relf_agent as r

from . import test_redis_memory_adapter as redis_helpers
from .test_record_stream import approved, pending_count
from .test_workflow_consumer_service import (
    fixture,
    observe_status,
    open_host,
    publish,
    route,
    waiting,
)

redis_service = redis_helpers.redis_service


def test_active_consumer_renews_during_slow_observation_then_allows_takeover(tmp_path):
    class TracedBus(r.InMemoryMessageBus):
        def __init__(self):
            super().__init__()
            self.renewed = 0
            self.four_renewals = asyncio.Event()

        async def renew(self, *args, **kwargs):
            current = await super().renew(*args, **kwargs)
            self.renewed += len(current)
            if self.renewed >= 4:
                self.four_renewals.set()
            return current

    async def exercise():
        scope, bus = r.Scope(), TracedBus()
        await bus.ensure_group(scope, "records", "workers")
        await publish(bus, "paused", 1)
        graph, nodes, effects = fixture()
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with open_host(tmp_path / "run.sqlite", nodes) as host:
                consumer = route(bus, inbox, host, graph)
                observe = consumer._observe_ref
                entered, finish = asyncio.Event(), asyncio.Event()

                async def slow(*args, **kwargs):
                    entered.set()
                    await finish.wait()
                    return await observe(*args, **kwargs)

                service = r.WorkflowConsumerService(
                    consumer, "healthy", min_idle_ms=150, poll_interval=0.01
                )
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as tasks:
                    task = tasks.create_task(service.run(stop_event=stop))
                    ref = (await waiting(service)).pending[0].ref
                    consumer._observe_ref = slow
                    await entered.wait()
                    await asyncio.wait_for(bus.four_renewals.wait(), 2)
                    assert (
                        await bus.claim(scope, "records", "workers", "peer", min_idle_ms=150) == []
                    )
                    stop.set()
                    finish.set()
                assert task.result().state == "stopped"

                replacement = r.WorkflowConsumerService(
                    route(bus, inbox, host, graph), "peer", min_idle_ms=150, poll_interval=0.01
                )
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as tasks:
                    task = tasks.create_task(replacement.run(stop_event=stop))
                    item = (await waiting(replacement)).pending[0]
                    assert item.ref == ref and item.delivery.consumer == "peer"
                    stop.set()
                assert task.result().state == "stopped"
                assert effects == []
        await bus.aclose()

    asyncio.run(asyncio.wait_for(exercise(), 12))


def test_forced_takeover_discards_local_observation_without_ending_run(tmp_path):
    async def exercise():
        scope, bus = r.Scope(), r.InMemoryMessageBus()
        await bus.ensure_group(scope, "records", "workers")
        await publish(bus, "paused", 1)
        graph, nodes, effects = fixture()
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with open_host(tmp_path / "run.sqlite", nodes) as host:
                consumer = route(bus, inbox, host, graph)
                service = r.WorkflowConsumerService(
                    consumer, "original", min_idle_ms=2000, poll_interval=0.01
                )
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as tasks:
                    task = tasks.create_task(service.run(stop_event=stop))
                    original = (await waiting(service)).pending[0]
                    (other,) = await bus.claim(scope, "records", "workers", "other", min_idle_ms=0)
                    await observe_status(service, lambda s: not s.pending)
                    stop.set()
                assert task.result().state == "stopped"
                recovered = await consumer.consume(other, wait_timeout=2)
                assert recovered.ref == original.ref
                assert recovered.snapshot.state == "waiting_approval" and not effects
        await bus.aclose()

    asyncio.run(asyncio.wait_for(exercise(), 10))


async def renew_original_only(bus):
    scope = r.Scope()
    await bus.ensure_group(scope, "records", "workers")
    await publish(bus, "leased", 1)
    (original,) = await bus.receive(scope, "records", "workers", "first")
    initial = await bus.renew(scope, "records", "workers", "first", deliveries=(original,))
    assert initial == (original.broker_id,)
    (other,) = await bus.claim(scope, "records", "workers", "second", min_idle_ms=0)
    assert await bus.renew(scope, "records", "workers", "first", deliveries=(original,)) == ()
    new = await bus.renew(scope, "records", "workers", "second", deliveries=(other,))
    assert new == (other.broker_id,)
    assert await bus.ack(scope, "records", "workers", original) == 0
    assert await bus.ack(scope, "records", "workers", other) == 1
    assert await bus.renew(scope, "records", "workers", "second", deliveries=(other,)) == ()


def test_memory_renew_checks_original_broker_owner():
    asyncio.run(renew_original_only(r.InMemoryMessageBus()))


@pytest.mark.parametrize("decode", [False, True])
def test_redis_renew_checks_original_broker_owner(redis_service, decode):
    from redis.asyncio import Redis

    async def exercise():
        async with Redis.from_url(redis_service, decode_responses=decode) as redis:
            await renew_original_only(r.RedisStreamsBus(redis, backend_id="lease-test"))

    asyncio.run(exercise())


async def reject_replaced_lease(bus, *, bounded):
    scope = r.Scope()
    await bus.ensure_group(scope, "records", "workers")
    await publish(bus, "reassigned", 1)
    args = (scope, "records", "workers")
    if bounded:
        (original,) = await bus.receive_bounded(*args, "first", max_pending=1)
    else:
        (original,) = await bus.receive(*args, "first")
    assert await bus.renew(*args, "first", deliveries=(original,)) == (original.broker_id,)
    (intermediate,) = await bus.claim(*args, "second", min_idle_ms=0)
    (current,) = await bus.claim(*args, "first", min_idle_ms=0)
    assert current.broker_id == original.broker_id == intermediate.broker_id
    assert current.message == original.message == intermediate.message
    assert await bus.ack(*args, original) == 0
    assert await bus.renew(*args, "first", deliveries=(original,)) == ()
    assert await bus.renew(*args, "second", deliveries=(intermediate,)) == ()
    assert await bus.renew(*args, "first", deliveries=(current,)) == (current.broker_id,)
    (reacquired,) = await bus.claim(*args, "first", min_idle_ms=0)
    assert await bus.ack(*args, current) == 0
    assert await bus.ack(*args, reacquired) == 1


@pytest.mark.parametrize("bounded", [False, True])
def test_memory_lease_is_fenced_after_reassignment(bounded):
    asyncio.run(reject_replaced_lease(r.InMemoryMessageBus(), bounded=bounded))


@pytest.mark.parametrize(("decode", "bounded"), [(False, False), (True, True)])
def test_redis_lease_is_fenced_after_reassignment(redis_service, decode, bounded):
    from redis.asyncio import Redis

    async def exercise():
        async with Redis.from_url(redis_service, decode_responses=decode) as redis:
            bus = r.RedisStreamsBus(redis, backend_id="lease-generation-test")
            await reject_replaced_lease(bus, bounded=bounded)

    asyncio.run(exercise())


def test_reattached_workflow_acknowledges_only_the_current_lease(tmp_path):
    async def exercise():
        scope, bus = r.Scope(), r.InMemoryMessageBus()
        args = (scope, "records", "workers")
        await bus.ensure_group(*args)
        await publish(bus, "paused", 1)
        graph, nodes, effects = fixture(effect="idempotent_write")
        inbox_path, run_path = tmp_path / "inbox.sqlite", tmp_path / "runs.sqlite"
        with r.SQLiteInbox(inbox_path) as inbox:
            async with open_host(run_path, nodes) as host:
                consumer = route(bus, inbox, host, graph)
                (original,) = await bus.receive(*args, "first")
                accepted = await consumer.consume(original)
                run = await host.aattach(accepted.ref)
                await pending_count(run, 1, state="waiting_approval")

        await bus.claim(*args, "peer", min_idle_ms=0)
        (current,) = await bus.claim(*args, "first", min_idle_ms=0)
        with r.SQLiteInbox(inbox_path) as inbox:
            async with open_host(run_path, nodes) as host:
                consumer = route(bus, inbox, host, graph)
                recovered = await consumer.consume(current)
                assert recovered.ref == accepted.ref
                run = await host.aattach(recovered.ref)
                (approval,) = await pending_count(run, 1, state="waiting_approval")
                await approved(host, approval)
                stale = await consumer.observe(original, wait_timeout=3)
                assert stale.snapshot.state == "succeeded" and not stale.acknowledged
                settled = await consumer.observe(current, wait_timeout=3)
                assert settled.ref == stale.ref == accepted.ref
                assert settled.acknowledged
                assert [effect[0]["id"] for effect in effects] == ["paused"]
        await bus.aclose()

    asyncio.run(asyncio.wait_for(exercise(), 10))


def test_broker_renewal_failure_stops_admission_and_keeps_original_pending(tmp_path):
    class UnavailableBus(r.InMemoryMessageBus):
        async def renew(self, *args, **kwargs):
            raise r.MessageBusError("Unavailable broker ownership check")

    async def exercise():
        scope, bus = r.Scope(), UnavailableBus()
        await bus.ensure_group(scope, "records", "workers")
        await publish(bus, "paused", 1)
        graph, nodes, effects = fixture()
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with open_host(tmp_path / "run.sqlite", nodes) as host:
                consumer = route(bus, inbox, host, graph)
                service = r.WorkflowConsumerService(
                    consumer, "owner", min_idle_ms=600, poll_interval=0.01
                )
                stopped = await service.run()
                assert stopped.state == "error" and stopped.error_code == "message_bus_error"
                (tracked,) = stopped.pending
                (other,) = await bus.claim(scope, "records", "workers", "peer", min_idle_ms=0)
                recovered = await consumer.consume(other, wait_timeout=2)
                assert recovered.ref == tracked.ref
                assert recovered.snapshot.state == "waiting_approval"
                assert effects == []
        await bus.aclose()

    asyncio.run(asyncio.wait_for(exercise(), 10))
