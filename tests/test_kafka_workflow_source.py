import asyncio
import json
import os
import sys
import uuid
from contextlib import AsyncExitStack
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError


def test_kafka_envelope_binds_the_trusted_scope_and_topic():
    from relf_agent.kafka_workflows import _decode_envelope

    scope = r.Scope("ops", "customer")
    message = r.MessageEnvelope("T-7", "orders", {"note": "复查"})
    raw = r.encode_kafka_workflow_message(scope, message)
    assert json.loads(raw)["scope"] == {"workspace": "ops", "principal": "customer"}
    assert _decode_envelope(raw, scope, "orders") == message
    with pytest.raises(r.MessageBusError):
        _decode_envelope(raw, r.Scope("ops", "other"), "orders")
    with pytest.raises(r.MessageBusError):
        _decode_envelope(raw, scope, "different")
    with pytest.raises(r.MessageBusError):
        _decode_envelope(b'{"scope":{},"scope":{},"message":{}}', scope, "orders")


def test_kafka_dependency_is_optional_until_a_source_connects(monkeypatch):
    monkeypatch.setitem(sys.modules, "aiokafka", None)
    scope = r.Scope()
    assert r.encode_kafka_workflow_message(scope, r.MessageEnvelope("I-1", "orders", {}))
    with pytest.raises(ValidationError, match=r"relf-agent\[kafka\]"):
        asyncio.run(
            r.KafkaWorkflowSource.connect(
                "127.0.0.1:9092",
                scope=scope,
                topic="orders",
                kafka_topic="orders",
                group="workflow",
                consumer="worker",
                max_pending=1,
            )
        )


async def _temporal_host(stack, scope, nodes):
    from temporalio.client import Client

    client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
    dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
    queue = f"kafka-consumer-{uuid.uuid4().hex}"
    journal = await stack.enter_async_context(
        await r.PostgresEffectJournal.connect(dsn, backend_id="kafka-journal")
    )
    inbox = await stack.enter_async_context(
        await r.PostgresInbox.connect(dsn, backend_id="kafka-inbox")
    )
    await journal.initialize()
    await inbox.initialize()
    worker = r.TemporalRuntime(
        providers={}, tools=r.ToolRegistry(), workflow_executors=nodes, journal=journal
    )
    await stack.enter_async_context(
        r.build_temporal_worker(client, task_queue=queue, runtime=worker)
    )
    stack.push_async_callback(worker.close_context_execution, wait_timeout=10)
    stack.push_async_callback(worker.tool_execution.aclose, wait_timeout=10)
    engine = r.TemporalEngine(
        client,
        task_queue=queue,
        scope=scope,
        release=worker.orchestration_release,
        activity_timeout=15,
    )
    stack.push_async_callback(engine.aclose)
    host = await stack.enter_async_context(r.Runtime.from_temporal(engine))
    return host, inbox, client


@pytest.mark.parametrize("authority", ["local", "temporal"])
def test_kafka_partition_rebalance_recovers_original_workflows(tmp_path, authority):
    if not (address := os.environ.get("RELF_TEST_KAFKA_ADDRESS")):
        pytest.skip("RELF_TEST_KAFKA_ADDRESS is unset")
    pytest.importorskip("aiokafka")
    if authority == "temporal" and not all(
        os.environ.get(name) for name in ("RALF_TEST_TEMPORAL_ADDRESS", "RALF_TEST_POSTGRES_DSN")
    ):
        pytest.skip("Kafka Temporal coverage requires a real Temporal service and PostgreSQL")

    from aiokafka import AIOKafkaProducer, TopicPartition
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic

    from .test_record_stream import approved, pending_count
    from .test_workflow_consumer_service import observe_status, open_host, route, waiting
    from .test_workflow_message_consumer import fixture

    async def run():
        scope = r.Scope()
        physical = f"relf-workflows-{uuid.uuid4().hex}"
        admin = AIOKafkaAdminClient(bootstrap_servers=address)
        try:
            await admin.start()
            await admin.create_topics([NewTopic(physical, 2, 1)])
        finally:
            await admin.close()
        async with AIOKafkaProducer(bootstrap_servers=address) as producer:
            for message_id, partition in (("first", 0), ("other", 1), ("following", 0)):
                envelope = r.MessageEnvelope(message_id, "records", {"partition": partition})
                await producer.send_and_wait(
                    physical, r.encode_kafka_workflow_message(scope, envelope), partition=partition
                )

        async def connect(consumer, max_pending=2):
            return await r.KafkaWorkflowSource.connect(
                address,
                scope=scope,
                topic="records",
                kafka_topic=physical,
                group="workers",
                consumer=consumer,
                max_pending=max_pending,
            )

        with pytest.raises(r.MessageBusError, match="partition limit"):
            await connect("too-small", max_pending=1)

        graph, nodes, effects = fixture(effect="idempotent_write")
        async with AsyncExitStack() as stack:
            if authority == "temporal":
                host, inbox, client = await _temporal_host(stack, scope, nodes)
            else:
                inbox = stack.enter_context(r.SQLiteInbox(tmp_path / "kafka-inbox.sqlite"))
                host = await stack.enter_async_context(
                    open_host(tmp_path / "kafka-runs.sqlite", nodes)
                )
                client = None
            left = await connect("left")
            stack.push_async_callback(left.aclose)
            first = r.WorkflowConsumerService(
                route(left, inbox, host, graph),
                "left",
                limit=2,
                max_pending=2,
                min_idle_ms=0,
                poll_interval=0.025,
            )
            stop_left, stop_right = asyncio.Event(), asyncio.Event()
            async with asyncio.TaskGroup() as tasks:
                try:
                    task_left = tasks.create_task(first.run(stop_event=stop_left))
                    originals = {
                        p.delivery.broker_id: p
                        for p in (await waiting(first, 2, seconds=14)).pending
                    }
                    assert set(originals) == {"kafka:0:0", "kafka:1:0"}
                    assert not effects

                    right = await connect("right")
                    stack.push_async_callback(right.aclose)
                    second = r.WorkflowConsumerService(
                        route(right, inbox, host, graph),
                        "right",
                        limit=2,
                        max_pending=2,
                        min_idle_ms=0,
                        poll_interval=0.025,
                    )
                    task_right = tasks.create_task(second.run(stop_event=stop_right))
                    transferred = (await waiting(second, seconds=18)).pending[0]
                    surviving = (await waiting(first)).pending[0]
                    original = originals[transferred.delivery.broker_id]
                    assert transferred.ref == original.ref
                    assert transferred.delivery.consumer == "right"
                    assert (
                        transferred.delivery.claim_generation != original.delivery.claim_generation
                    )
                    assert surviving.ref != transferred.ref
                    assert surviving.ref == originals[surviving.delivery.broker_id].ref
                    assert await left.ack(scope, "records", "workers", original.delivery) == 0

                    for broker_id, item in originals.items():
                        partition = int(broker_id.split(":")[1])
                        new_source = right if item.ref == transferred.ref else left
                        assert (
                            await new_source._client.committed(TopicPartition(physical, partition))
                            is None
                        )
                        (approval,) = await pending_count(await host.aattach(item.ref), 1)
                        await approved(host, approval)

                    await observe_status(first, lambda s: s.acknowledged == 1)
                    await observe_status(second, lambda s: s.acknowledged == 1)
                    for partition in (0, 1):
                        assert (
                            await right._client.committed(TopicPartition(physical, partition)) == 1
                        )

                    owner = first if surviving.delivery.broker_id == "kafka:0:0" else second
                    follow = (await waiting(owner)).pending[0]
                    assert follow.delivery.broker_id == "kafka:0:1"
                    assert follow.ref not in {item.ref for item in originals.values()}
                    (approval,) = await pending_count(await host.aattach(follow.ref), 1)
                    await approved(host, approval)
                    await observe_status(owner, lambda s: s.acknowledged == 2)
                    assert await right._client.committed(TopicPartition(physical, 0)) == 2
                    assert sorted(value[0]["id"] for value in effects) == [
                        "first",
                        "following",
                        "other",
                    ]
                finally:
                    stop_left.set()
                    stop_right.set()
            assert task_left.result().state == task_right.result().state == "stopped"
            if client is not None:
                for index, item in enumerate([*originals.values(), follow]):
                    history = await client.get_workflow_handle(item.ref.run_id).fetch_history()
                    (tmp_path / f"kafka-history-{index}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 100))


def test_kafka_revocation_and_cancelled_close_wait_for_the_original_commit():
    pytest.importorskip("aiokafka")
    from aiokafka import TopicPartition

    from relf_agent.kafka_workflows import _Head
    from relf_agent.messaging import _binding

    async def run():
        scope = r.Scope()
        partition = TopicPartition("orders", 0)
        commit_entered, commit_finished = asyncio.Event(), asyncio.Event()
        events = []

        class Client:
            def partitions_for_topic(self, topic):
                return {0}

            def assignment(self):
                return {partition}

            async def commit(self, offsets):
                assert offsets == {partition: 8}
                commit_entered.set()
                await commit_finished.wait()
                events.append("committed")

            def resume(self, *_):
                pytest.fail("The previous generation cannot resume a revoked partition")

            async def stop(self):
                events.append("stopped")

        source = r.KafkaWorkflowSource(Client(), scope, "orders", "orders", "group", "one", 1, 2)
        source._assign({partition})
        original = r.Delivery(
            "kafka:0:7",
            r.MessageEnvelope("order-7", "orders", {"amount": 10}),
            "one",
            _binding(scope, "orders", "group"),
            source._epochs[partition],
        )
        source._heads[partition] = _Head(original, 7)
        forged = replace(original, message=r.MessageEnvelope("other", "orders", {}))
        assert await source.renew(scope, "orders", "group", "one", deliveries=[forged]) == ()
        assert await source.ack(scope, "orders", "group", forged) == 0

        async with asyncio.TaskGroup() as tasks:
            observing = tasks.create_task(source.ack(scope, "orders", "group", original))
            await commit_entered.wait()
            observing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await observing
            revoked = tasks.create_task(source._revoke({partition}))
            await asyncio.sleep(0)
            assert not revoked.done()
            assert await source.renew(scope, "orders", "group", "one", deliveries=[original]) == ()

            closing = tasks.create_task(source.aclose())
            await asyncio.sleep(0)
            closing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await closing
            assert not events
            commit_finished.set()
            await revoked
            await source.aclose()
        assert events == ["committed", "stopped"]

    asyncio.run(asyncio.wait_for(run(), 5))


def test_unconfirmed_kafka_offset_is_reported_without_transport_details():
    pytest.importorskip("aiokafka")
    from aiokafka import TopicPartition

    from relf_agent.kafka_workflows import _Head
    from relf_agent.messaging import _binding

    async def run():
        scope = r.Scope()
        partition = TopicPartition("orders", 0)

        class Client:
            def partitions_for_topic(self, topic):
                return {0}

            def assignment(self):
                return {partition}

            async def commit(self, offsets):
                assert offsets == {partition: 8}
                raise ConnectionError("transport detail")

            async def stop(self):
                pass

        source = r.KafkaWorkflowSource(Client(), scope, "orders", "orders", "group", "one", 1, 2)
        source._assign({partition})
        delivery = r.Delivery(
            "kafka:0:7",
            r.MessageEnvelope("order-7", "orders", {"amount": 10}),
            "one",
            _binding(scope, "orders", "group"),
            source._epochs[partition],
        )
        source._heads[partition] = _Head(delivery, 7)

        assert source.unconfirmed_offset is None
        try:
            for _ in range(2):
                with pytest.raises(r.KafkaOffsetCommitUnconfirmed) as caught:
                    await source.ack(scope, "orders", "group", delivery)
                error = caught.value
                assert error.code == "kafka_offset_commit_unconfirmed"
                assert (error.partition, error.next_offset) == (0, 8)
                assert "transport detail" not in str(error)
        finally:
            await source.aclose()
        assert source.unconfirmed_offset == (0, 8)

    asyncio.run(run())
