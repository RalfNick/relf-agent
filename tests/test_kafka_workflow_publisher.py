"""Kafka publication contracts for the existing Workflow handoff."""

import asyncio
import os
import sys
import uuid
from contextlib import AsyncExitStack, contextmanager

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError


def test_kafka_publisher_extra_is_lazy(monkeypatch):
    monkeypatch.setitem(sys.modules, "aiokafka", None)
    with pytest.raises(ValidationError, match=r"relf-agent\[kafka\]"):
        asyncio.run(
            r.KafkaWorkflowPublisher.connect(
                "127.0.0.1:9092", scope=r.Scope(), topics={"orders": "ops-orders"}
            )
        )


@pytest.mark.parametrize("authority", ["local", "temporal"])
def test_kafka_dead_letter_and_redrive_recover_without_rewriting_business(
    tmp_path,
    monkeypatch,
    authority,
):
    if not (address := os.environ.get("RELF_TEST_KAFKA_ADDRESS")):
        pytest.skip("RELF_TEST_KAFKA_ADDRESS is unset")
    pytest.importorskip("aiokafka")
    if authority == "temporal" and not all(
        os.environ.get(name) for name in ("RALF_TEST_TEMPORAL_ADDRESS", "RALF_TEST_POSTGRES_DSN")
    ):
        pytest.skip("Kafka Temporal coverage requires a real Temporal service and PostgreSQL")

    from aiokafka import AIOKafkaConsumer, TopicPartition
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic

    from relf_agent.errors import DefinitionMismatch, IdempotencyConflict
    from relf_agent.kafka_workflows import _decode_envelope

    from .test_kafka_workflow_source import _temporal_host
    from .test_record_stream import approved, pending_count
    from .test_workflow_consumer_service import observe_status, open_host, waiting
    from .test_workflow_message_consumer import fixture

    name = uuid.uuid4().hex
    scope = r.Scope("kafka-handoff", name) if authority == "temporal" else r.Scope()
    routes = {topic: f"handoff-{name}-{topic}" for topic in ("records", "failed", "retry", "other")}
    inbound = r.MessageEnvelope(f"job-{name}", "records", {"value": 7})

    def consumer_group(topic):
        return f"handoff-{name}-{topic}"

    async def make_topics():
        admin = AIOKafkaAdminClient(bootstrap_servers=address)
        try:
            await admin.start()
            brokers = len((await admin.describe_cluster())["brokers"])
            await admin.create_topics(
                [NewTopic(topic, 1, min(3, brokers)) for topic in routes.values()]
            )
            async with asyncio.timeout(15):
                while set(routes.values()) - set(await admin.list_topics()):  # noqa: ASYNC110
                    await asyncio.sleep(0.1)
        finally:
            await admin.close()

    async def source(stack, topic, name, *, physical=None):
        value = await r.KafkaWorkflowSource.connect(
            address,
            scope=scope,
            topic=topic,
            kafka_topic=physical or routes[topic],
            group=consumer_group(topic),
            consumer=name,
            max_pending=1,
        )
        stack.push_async_callback(value.aclose)
        return value

    async def publisher(stack, topics):
        value = await r.KafkaWorkflowPublisher.connect(address, scope=scope, topics=topics)
        stack.push_async_callback(value.aclose)
        return value

    def consumer(host, inbox, bus, output, topic):
        return r.WorkflowMessageConsumer(
            bus,
            inbox,
            host.create_agent(graph),
            topic=topic,
            group=consumer_group(topic),
            publisher=output,
            budget=2,
        )

    @contextmanager
    def lose_publish_response(output, topic):
        send = output._producer.send_and_wait

        async def lose(physical, *args, **kwargs):
            result = await send(physical, *args, **kwargs)
            if physical == routes[topic]:
                raise ConnectionError("injected loss after Kafka accepted the message")
            return result

        with monkeypatch.context() as patch:
            patch.setattr(output._producer, "send_and_wait", lose)
            yield

    async def head(route, worker):
        async with asyncio.timeout(15):
            while True:  # noqa: ASYNC110 -- Kafka polling stops when an assigned head arrives
                deliveries = await route._poll_deliveries(
                    worker, limit=1, max_pending=1, min_idle_ms=0
                )
                if deliveries:
                    (delivery,) = deliveries
                    return delivery
                await asyncio.sleep(0.05)

    async def committed(bus, topic):
        return await bus._client.committed(TopicPartition(routes[topic], 0))

    async def read_archive():
        reader = AIOKafkaConsumer(
            routes["failed"],
            bootstrap_servers=address,
            auto_offset_reset="earliest",
        )
        async with reader:
            records = [await asyncio.wait_for(reader.getone(), 10) for _ in range(2)]
        assert [record.offset for record in records] == [0, 1]
        messages = [_decode_envelope(record.value, scope, "failed") for record in records]
        assert messages[0] == messages[1]
        return messages[0]

    graph, nodes, effects = fixture(effect="idempotent_write")

    async def run():
        await make_topics()
        async with AsyncExitStack() as stack:
            if authority == "temporal":
                host, inbox, client = await _temporal_host(stack, scope, nodes)
            else:
                host = await stack.enter_async_context(open_host(tmp_path / "runs.sqlite", nodes))
                inbox = stack.enter_context(r.SQLiteInbox(tmp_path / "inbox.sqlite"))
                client = None

            if client is None:
                outbox = stack.enter_context(r.SQLiteOutbox(tmp_path / "outbox.sqlite"))
            else:
                outbox = await stack.enter_async_context(
                    await r.PostgresOutbox.connect(
                        os.environ["RALF_TEST_POSTGRES_DSN"],
                        backend_id="kafka-outbox",
                    )
                )
                await outbox.initialize()

            async def pending_messages():
                if client is None:
                    return outbox.pending(scope)
                return await outbox.pending(scope)

            async with AsyncExitStack() as first_stack:
                output = await publisher(first_stack, routes)
                receipt = await output.publish(scope, inbound)
                assert receipt.startswith("kafka-publication:")
                bus = await source(first_stack, "records", "first")
                route = consumer(host, inbox, bus, output, "records")
                service = r.WorkflowConsumerService(
                    route,
                    "first",
                    min_idle_ms=0,
                    poll_interval=0.05,
                    dead_letter_topic="failed",
                    dead_letter_outbox=outbox,
                )
                with lose_publish_response(output, "failed"):
                    async with asyncio.TaskGroup() as tasks:
                        task = tasks.create_task(service.run())
                        original = (await waiting(service, seconds=16)).pending[0]
                        (approval,) = await pending_count(await host.aattach(original.ref), 1)
                        handle = await host.aattach(r.RunRef.from_dict(approval["ref"]))
                        await handle.approve(
                            approval["action_id"],
                            approval["digest"],
                            command_id="reject-original",
                            approved=False,
                        )
                        await observe_status(service, lambda s: s.state == "error", seconds=20)
                    assert task.result().error_code == "message_bus_error"
                assert await committed(bus, "records") is None
                (queued,) = await pending_messages()
                assert await outbox.published_message(scope, queued) is None

            async with AsyncExitStack() as second_stack:
                output = await publisher(
                    second_stack,
                    {**routes, "failed": routes["other"], "other": routes["failed"]},
                )
                bus = await source(second_stack, "records", "moved")
                route = consumer(host, inbox, bus, output, "records")
                delivery = await head(route, "moved")
                with pytest.raises(IdempotencyConflict):
                    await route.dead_letter(delivery, outbox=outbox, topic="failed")
                assert await committed(bus, "records") is None

            output = await publisher(stack, routes)
            bus = await source(stack, "records", "replacement")
            route = consumer(host, inbox, bus, output, "records")
            delivery = await head(route, "replacement")
            moved = await route.dead_letter(delivery, outbox=outbox, topic="failed")
            assert moved.ref == original.ref and moved.acknowledged
            assert await committed(bus, "records") == 1
            assert await outbox.published_message(scope, queued) == moved.broker_id
            assert await read_archive() == moved.message

            mismatched = await source(stack, "retry", "wrong-target", physical=routes["other"])
            with pytest.raises(DefinitionMismatch, match="different topics"):
                await route.redrive(
                    moved.message,
                    outbox=outbox,
                    target=consumer(host, inbox, mismatched, output, "retry"),
                )
            await mismatched.aclose()

            retry_bus = await source(stack, "retry", "reviewer")
            retry = consumer(host, inbox, retry_bus, output, "retry")
            with lose_publish_response(output, "retry"):
                with pytest.raises(r.MessageBusError, match="publication was not confirmed"):
                    await route.redrive(moved.message, outbox=outbox, target=retry)
            sent = await route.redrive(moved.message, outbox=outbox, target=retry)
            assert await route.redrive(moved.message, outbox=outbox, target=retry) == sent

            admitted = await retry.consume(await head(retry, "reviewer"), wait_timeout=10)
            assert admitted.ref != original.ref
            (approval,) = await pending_count(await host.aattach(admitted.ref), 1)
            await approved(host, approval)
            handle = await host.aattach(admitted.ref)
            completed = await handle.wait(wait_timeout=10, terminal_only=True)
            assert completed.snapshot.state == "succeeded"
            checked = await retry.observe(admitted.delivery)
            assert checked.acknowledged and checked.ref == admitted.ref
            duplicate = await retry.consume(await head(retry, "reviewer"), wait_timeout=10)
            assert duplicate.acknowledged and duplicate.ref == admitted.ref
            assert duplicate.delivery.broker_id != admitted.delivery.broker_id
            assert await committed(retry_bus, "retry") == 2
            assert [item[0]["id"] for item in effects] == [inbound.message_id]
            moved_output = await publisher(
                stack, {**routes, "retry": routes["other"], "other": routes["retry"]}
            )
            moved_retry = await source(stack, "retry", "moved-retry", physical=routes["other"])
            with pytest.raises(IdempotencyConflict):
                await consumer(host, inbox, bus, moved_output, "records").redrive(
                    moved.message,
                    outbox=outbox,
                    target=consumer(host, inbox, moved_retry, moved_output, "retry"),
                )

            if client is not None:
                for index, ref in enumerate((original.ref, admitted.ref)):
                    history = await client.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / f"kafka-publication-history-{index}.json").write_text(
                        history.to_json()
                    )
                    await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 130))


def test_kafka_publisher_drains_borrowed_waiters_when_close_is_retried():
    from types import SimpleNamespace

    async def run():
        scope = r.Scope()
        entered, release = asyncio.Event(), asyncio.Event()
        steps = []

        class Producer:
            async def send_and_wait(self, topic, value, *, key):
                assert topic == "ops-orders" and key == b"order-1" and value
                entered.set()
                await release.wait()
                steps.append("acknowledged")
                return SimpleNamespace(topic=topic, partition=0, offset=0)

            async def stop(self):
                steps.append("stopped")

        output = r.KafkaWorkflowPublisher(
            Producer(),
            scope,
            {"orders": "ops-orders"},
            "test-cluster",
            5,
        )
        envelope = r.MessageEnvelope("order-1", "orders", {})
        async with asyncio.TaskGroup() as tasks:
            publishing = tasks.create_task(output.publish(scope, envelope))
            await entered.wait()
            closing = tasks.create_task(output.aclose())
            await asyncio.sleep(0)
            closing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await closing
            release.set()
            await output.aclose()
        assert publishing.result().startswith("kafka-publication:")
        assert steps == ["acknowledged", "stopped"]
        with pytest.raises(r.MessageBusError, match="closed"):
            await output.publish(scope, envelope)

    asyncio.run(run())
