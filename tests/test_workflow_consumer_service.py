"""A host service processes broker deliveries under the existing Run authority."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r

from . import test_redis_memory_adapter as redis_helpers
from .test_record_stream import approved, pending_count
from .test_workflow_message_consumer import fixture

redis_service = redis_helpers.redis_service


async def observe_status(service, predicate, *, seconds=8):
    async with asyncio.timeout(seconds):
        while not predicate(status := service.status()):  # noqa: ASYNC110 -- async service observation
            await asyncio.sleep(0.01)
        return status


def open_host(path, nodes):
    return r.Runtime(
        r.LocalEngine(
            r.SQLiteStore(path),
            providers={},
            tools=r.ToolRegistry(),
            workflow_executors=nodes,
        ),
        owned=True,
    )


def route(bus, inbox, host, graph):
    return r.WorkflowMessageConsumer(
        bus, inbox, host.create_agent(graph), topic="records", group="workers", budget=2
    )


async def publish(bus, name, value):
    return await bus.publish(r.Scope(), r.MessageEnvelope(name, "records", {"n": value}))


async def waiting(service, count=1, *, seconds=8):
    return await observe_status(
        service,
        lambda s: (
            len(s.pending) == count
            and all(item.snapshot.state == "waiting_approval" for item in s.pending)
        ),
        seconds=seconds,
    )


def test_service_stop_and_reclaim_uses_original_run_and_observes_without_resume(
    tmp_path, monkeypatch
):
    resumes = []
    original = r.AgentRun.resume

    async def resume(self):
        resumes.append(self.ref)
        return await original(self)

    monkeypatch.setattr(r.AgentRun, "resume", resume)

    async def run():
        graph, nodes, effects = fixture(effect="idempotent_write")
        bus = r.InMemoryMessageBus()
        await bus.ensure_group(r.Scope(), "records", "workers")

        def service(host, identity, inbox):
            return r.WorkflowConsumerService(
                route(bus, inbox, host, graph), identity, poll_interval=0.01, min_idle_ms=0
            )

        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with open_host(tmp_path / "runs.sqlite", nodes) as host:
                first = service(host, "first", inbox)
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as group:
                    running = group.create_task(first.run(stop_event=stop))
                    await observe_status(first, lambda s: s.state == "running")
                    await publish(bus, "first", 1)
                    first_item = (await waiting(first)).pending[0]
                    await publish(bus, "second", 2)
                    assert (
                        await bus.receive_bounded(
                            r.Scope(), "records", "workers", "check", max_pending=1
                        )
                        == []
                    )
                    stop.set()
                assert running.result().state == "stopped"
                assert running.result().pending[0].ref == first_item.ref
                assert not effects and not resumes

            async with open_host(tmp_path / "runs.sqlite", nodes) as host:
                replacement = service(host, "replacement", inbox)
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as group:
                    running = group.create_task(replacement.run(stop_event=stop))
                    reclaimed = (await waiting(replacement)).pending[0]
                    assert (
                        reclaimed.ref == first_item.ref
                        and reclaimed.delivery.consumer == "replacement"
                    )
                    owner = await host.aattach(reclaimed.ref)
                    (approval,) = await pending_count(owner, 1, state="waiting_approval")
                    await approved(host, approval)
                    status = await observe_status(
                        replacement,
                        lambda s: (
                            s.acknowledged == 1
                            and len(s.pending) == 1
                            and s.pending[0].delivery.message.message_id == "second"
                        ),
                    )
                    following = await host.aattach(status.pending[0].ref)
                    await following.cancel(command_id="cancel")
                assert running.result().state == "needs_attention"
                assert running.result().pending[0].snapshot.state == "cancelled"
                assert resumes == [first_item.ref]
                assert [item[0]["id"] for item in effects] == ["first"]
        await bus.aclose()

    asyncio.run(asyncio.wait_for(run(), 30))


@pytest.mark.parametrize("stranded", [False, True])
def test_service_admits_other_messages_while_an_existing_delivery_waits(tmp_path, stranded):
    async def run():
        graph, nodes, effects = fixture()
        bus = r.InMemoryMessageBus()
        await bus.ensure_group(r.Scope(), "records", "workers")
        await publish(bus, "slow", 1)
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with open_host(tmp_path / "runs.sqlite", nodes) as host:
                service = r.WorkflowConsumerService(
                    route(bus, inbox, host, graph),
                    "one",
                    limit=2,
                    max_pending=2,
                    poll_interval=0.01,
                    min_idle_ms=0,
                )
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as group:
                    running = group.create_task(service.run(stop_event=stop))
                    slow = (await waiting(service)).pending[0]
                    await publish(bus, "next", 2)
                    if stranded:
                        (claimed,) = await bus.receive_bounded(
                            r.Scope(), "records", "workers", "offline", max_pending=2
                        )
                        assert claimed.message.message_id == "next"
                    status = await waiting(service, 2)
                    other = next(item for item in status.pending if item.ref != slow.ref)
                    assert other.delivery.message.message_id == "next"
                    owner = await host.aattach(other.ref)
                    (approval,) = await pending_count(owner, 1, state="waiting_approval")
                    await approved(host, approval)
                    await observe_status(
                        service, lambda s: s.acknowledged == 1 and len(s.pending) == 1
                    )
                    stop.set()
                final = running.result()
                assert final.pending[0].ref == slow.ref
                assert [item[0]["id"] for item in effects] == ["next"]
        await bus.aclose()

    asyncio.run(asyncio.wait_for(run(), 30))


def test_service_obeys_timeout_and_keeps_delivery_for_replacement(tmp_path):
    class LostAck(r.InMemoryMessageBus):
        def __init__(self):
            super().__init__()
            self.entered = asyncio.Event()

        async def ack(self, *args, **kwargs):
            self.entered.set()
            await asyncio.Event().wait()

    async def run():
        bus = LostAck()
        graph, nodes, effects = fixture()
        await bus.ensure_group(r.Scope(), "records", "workers")
        await publish(bus, "record", 7)
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with open_host(tmp_path / "runs.sqlite", nodes) as host:
                service = r.WorkflowConsumerService(
                    route(bus, inbox, host, graph),
                    "first",
                    operation_seconds=0.5,
                    poll_interval=0.01,
                    min_idle_ms=0,
                )
                async with asyncio.TaskGroup() as group:
                    running = group.create_task(service.run())
                    item = (await waiting(service)).pending[0]
                    owner = await host.aattach(item.ref)
                    (approval,) = await pending_count(owner, 1, state="waiting_approval")
                    await approved(host, approval)
                    await bus.entered.wait()
                assert running.result().state == "error"
                assert running.result().error_code == "consumer_operation_timeout"
                (claimed,) = await bus.claim(
                    r.Scope(), "records", "workers", "replacement", min_idle_ms=0
                )
                assert claimed.message == item.delivery.message and len(effects) == 1
        await bus.aclose()

    asyncio.run(asyncio.wait_for(run(), 20))


def test_consumer_service_validates_options_and_does_not_own_route(tmp_path):
    async def run():
        graph, nodes, _ = fixture()
        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            bus = r.InMemoryMessageBus()
            async with open_host(tmp_path / "runs.sqlite", nodes) as host:
                consumer = route(bus, inbox, host, graph)
                with pytest.raises(r.errors.ValidationError):
                    r.WorkflowConsumerService(consumer, "first", limit=True)
                service = r.WorkflowConsumerService(consumer, "first")
                already = asyncio.Event()
                already.set()
                assert (await service.run(stop_event=already)).state == "stopped"
                await bus.ensure_group(r.Scope(), "records", "workers")
                await publish(bus, "still-open", 1)
                assert len(await consumer.poll("first", wait_timeout=1)) == 1
            await bus.aclose()

    asyncio.run(run())


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_POSTGRES_DSN") or not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"),
    reason="requires actual PostgreSQL and Temporal",
)
def test_continuous_redis_ingress_resumes_original_temporal_run(tmp_path, redis_service):
    from redis.asyncio import Redis
    from temporalio.client import Client

    class ObservedRedis(r.RedisStreamsBus):
        def __init__(self, redis):
            super().__init__(redis, backend_id="consumer-source", prefix="ingress")
            self.first_renewals = 0
            self.lease_active = asyncio.Event()

        async def renew(self, scope, topic, group, consumer, *, deliveries):
            result = await super().renew(scope, topic, group, consumer, deliveries=deliveries)
            if consumer == "first" and result:
                self.first_renewals += 1
                if self.first_renewals >= 4:
                    self.lease_active.set()
            return result

    async def exercise():
        scope = r.Scope("consumer-service", uuid.uuid4().hex)
        queue = "consumer-service-" + scope.principal
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        graph = r.GraphWorkflowSpec(
            "ingress-write",
            [r.GraphNode("write", executor="sink")],
            output=r.ValueRef("write"),
        )

        @asynccontextmanager
        async def assembly(*, create):
            async with (
                await r.PostgresRecordSink.connect(
                    dsn, backend_id="consumer-sink", projection=scope.principal
                ) as sink,
                await r.PostgresEffectJournal.connect(
                    dsn, backend_id="consumer-journal"
                ) as journal,
                await r.PostgresInbox.connect(dsn, backend_id="consumer-inbox") as inbox,
                await r.PostgresOutbox.connect(dsn, backend_id="consumer-outbox") as outbox,
            ):
                await sink.initialize(create=create)
                await journal.initialize()
                await inbox.initialize()
                await outbox.initialize()
                nodes = r.NodeExecutorRegistry()
                nodes.register(
                    r.NodeExecutorSpec(
                        "sink", "Write admitted record", "queryable_write", requires_approval=True
                    ),
                    sink,
                )
                worker = r.TemporalRuntime(
                    providers={}, tools=r.ToolRegistry(), workflow_executors=nodes, journal=journal
                )
                async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                    try:
                        yield worker, sink, inbox, outbox
                    finally:
                        await worker.close_context_execution(wait_timeout=10)
                        await worker.tool_execution.aclose(wait_timeout=10)

        def service(bus, inbox, outbox, host, name):
            consumer = route(bus, inbox, host, graph)
            return consumer, r.WorkflowConsumerService(
                consumer,
                name,
                poll_interval=0.10,
                min_idle_ms=600,
                operation_seconds=20,
                dead_letter_topic="failed",
                dead_letter_outbox=outbox,
            )

        engine = None
        try:
            async with Redis.from_url(redis_service) as redis:
                bus = ObservedRedis(redis)
                await bus.ensure_group(scope, "records", "workers")
                await bus.ensure_group(scope, "failed", "reviewers")
                async with assembly(create=True) as (worker, _, inbox, outbox):
                    engine = r.TemporalEngine(
                        client,
                        task_queue=queue,
                        release=worker.orchestration_release,
                        scope=scope,
                        activity_timeout=15,
                    )
                    async with r.Runtime.from_temporal(engine) as host:
                        _, running = service(bus, inbox, outbox, host, "first")
                        stop = asyncio.Event()
                        async with asyncio.TaskGroup() as tasks:
                            driver = tasks.create_task(running.run(stop_event=stop))
                            await observe_status(running, lambda s: s.state == "running")
                            await bus.publish(
                                scope, r.MessageEnvelope("one", "records", {"amount": 5})
                            )
                            original = (await waiting(running, seconds=30)).pending[0]
                            await asyncio.wait_for(bus.lease_active.wait(), 6)
                            assert (
                                await bus.claim(
                                    scope, "records", "workers", "peer", min_idle_ms=600
                                )
                                == []
                            )
                            stop.set()
                        assert driver.result().state == "stopped"
                async with assembly(create=False) as (worker, sink, inbox, outbox):
                    assert worker.orchestration_release == engine.release
                    async with r.Runtime.from_temporal(engine) as host:
                        consumer, current = service(bus, inbox, outbox, host, "replacement")
                        stop = asyncio.Event()
                        async with asyncio.TaskGroup() as tasks:
                            driver = tasks.create_task(current.run(stop_event=stop))
                            same = (await waiting(current, seconds=30)).pending[0]
                            assert same.ref == original.ref
                            refused = r.MessageEnvelope("refused", "records", {"amount": 100})
                            await bus.publish(scope, refused)
                            await bus.publish(
                                scope, r.MessageEnvelope("two", "records", {"amount": 8})
                            )
                            assert (
                                await bus.receive_bounded(
                                    scope, "records", "workers", "check", max_pending=1
                                )
                                == []
                            )
                            assert (await consumer.observe(original.delivery)).ref == same.ref
                            persisted = []
                            for expected, acknowledgements, dead_letters in (
                                ("one", 1, 0),
                                ("refused", 1, 1),
                                ("two", 2, 1),
                            ):
                                status = await observe_status(
                                    current,
                                    lambda s, expected=expected: (
                                        len(s.pending) == 1
                                        and s.pending[0].delivery.message.message_id == expected
                                        and s.pending[0].snapshot.state == "waiting_approval"
                                    ),
                                    seconds=30,
                                )
                                item = status.pending[0]
                                handle = await host.aattach(item.ref)
                                (review,) = await pending_count(handle, 1, state="waiting_approval")
                                if expected == "refused":
                                    owner = await host.aattach(r.RunRef.from_dict(review["ref"]))
                                    await owner.approve(
                                        review["action_id"],
                                        review["digest"],
                                        command_id="deny",
                                        approved=False,
                                    )
                                    refused_ref = item.ref
                                else:
                                    await approved(host, review)
                                await observe_status(
                                    current,
                                    lambda s, a=acknowledgements, d=dead_letters: (
                                        (s.acknowledged, s.dead_lettered) == (a, d)
                                    ),
                                    seconds=30,
                                )
                                persisted += [item.ref.run_id, review["ref"]["run_id"]]
                            assert not (await consumer.observe(original.delivery)).acknowledged
                            stop.set()
                        assert driver.result().state == "stopped"
                        assert driver.result().acknowledged == 2
                        assert driver.result().dead_lettered == 1
                        assert driver.result().pending == ()
                        (archived,) = await bus.receive(
                            scope, "failed", "reviewers", "reviewer", limit=4
                        )
                        assert archived.message.payload["ref"] == refused_ref.to_dict()
                        assert archived.message.payload["original"] == refused.to_dict()
                        assert (
                            await outbox.published_message(scope, archived.message)
                            == archived.broker_id
                        )
                        assert (
                            await bus.claim(scope, "records", "workers", "check", min_idle_ms=0)
                            == []
                        )
                        rows = await sink.connection.execute(
                            "SELECT record_id,value_json FROM ralf_stream_records "
                            "WHERE projection=%s ORDER BY record_id",
                            (scope.principal,),
                        )
                        assert await rows.fetchall() == [
                            ("one", '{"amount":5}'),
                            ("two", '{"amount":8}'),
                        ]
                        for index, run_id in enumerate(persisted):
                            history = await client.get_workflow_handle(run_id).fetch_history()
                            (tmp_path / f"history-{index}.json").write_text(
                                history.to_json(), encoding="utf-8"
                            )
                            await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            if engine is not None:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(exercise(), 155))


@pytest.mark.parametrize("decode", [False, True])
def test_real_redis_claim_skips_tracked_delivery_without_exceeding_limit(redis_service, decode):
    from redis.asyncio import Redis

    async def run():
        scope = r.Scope()
        async with Redis.from_url(redis_service, decode_responses=decode) as redis:
            bus = r.RedisStreamsBus(redis, backend_id="claim-service")
            await bus.ensure_group(scope, "records", "workers")
            for n in range(3):
                await publish(bus, "claim-" + str(n), n)
            (active,) = await bus.receive_bounded(
                scope, "records", "workers", "current", max_pending=3
            )
            offline = await bus.receive_bounded(
                scope, "records", "workers", "offline", max_pending=3, limit=2
            )
            (taken,) = await bus.claim_excluding(
                scope,
                "records",
                "workers",
                "current",
                exclude=(active.broker_id,),
                min_idle_ms=0,
                limit=1,
            )
            assert taken.message == offline[0].message
            assert await bus.ack(scope, "records", "workers", offline[0]) == 0
            assert await bus.ack(scope, "records", "workers", offline[1]) == 1
            assert await bus.ack(scope, "records", "workers", active) == 1
            assert await bus.ack(scope, "records", "workers", taken) == 1

    asyncio.run(run())
