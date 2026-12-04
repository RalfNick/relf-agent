"""Contract for Kafka leader failover and lost offset commit outcomes."""

import asyncio
import json
import os
import sqlite3
import uuid
from contextlib import asynccontextmanager, closing
from pathlib import Path

import pytest

import relf_agent as r

from .test_record_stream import approved, pending_count
from .test_workflow_consumer_service import observe_status, open_host, route, waiting


def test_kafka_leader_failover_keeps_business_and_offsets_consistent(tmp_path, monkeypatch):
    address = os.environ.get("RELF_TEST_KAFKA_ADDRESS")
    control = os.environ.get("RELF_TEST_KAFKA_FAILURE_CONTROL")
    if not address or not control:
        pytest.skip("Kafka failover requires a dedicated three-broker test cluster")
    pytest.importorskip("aiokafka")
    from aiokafka import AIOKafkaProducer, TopicPartition
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic
    from aiokafka.errors import KafkaError

    db = tmp_path / "effects.sqlite"
    with closing(sqlite3.connect(db)) as connection:
        connection.execute("CREATE TABLE effects (effect_key TEXT PRIMARY KEY, business_id TEXT)")
    calls, submissions = [], []
    original_submit = r.Agent.submit

    async def submit(self, payload, **kwargs):
        run = await original_submit(self, payload, **kwargs)
        submissions.append((payload["id"], run.ref))
        return run

    monkeypatch.setattr(r.Agent, "submit", submit)

    class RecordEffect:
        identity = {"kind": "kafka-failover-test-effect", "version": "1"}

        async def execute(self, input, config, context):
            calls.append(input["id"])
            with closing(sqlite3.connect(db)) as connection, connection:
                connection.execute(
                    "INSERT INTO effects VALUES (?, ?) ON CONFLICT(effect_key) DO NOTHING",
                    (context.effect_key, input["id"]),
                )
            return {"record_id": input["id"]}

    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec(
            "writer", "Apply durable record", "idempotent_write", requires_approval=True
        ),
        RecordEffect(),
    )
    graph = r.GraphWorkflowSpec(
        "kafka-failover", [r.GraphNode("writer", executor="writer")], output=r.ValueRef("writer")
    )
    physical = f"failover-{uuid.uuid4().hex}"
    partition = TopicPartition(physical, 0)
    scope = r.Scope()
    request = Path(control) / "kill-broker.request"

    async def check_partition(admin, condition):
        async with asyncio.timeout(24):
            while True:
                try:
                    (topic,) = await admin.describe_topics([physical])
                    partitions = topic["partitions"]
                    if partitions and condition(partitions[0]):
                        return partitions[0]
                except KafkaError:
                    pass
                await asyncio.sleep(0.2)

    async def publish(message_id, n):
        envelope = r.MessageEnvelope(message_id, "records", {"n": n})
        async with AIOKafkaProducer(bootstrap_servers=address, acks="all") as producer:
            return await producer.send_and_wait(
                physical,
                r.encode_kafka_workflow_message(scope, envelope),
                partition=0,
            )

    @asynccontextmanager
    async def host_consumer(name, fault=None):
        source = await r.KafkaWorkflowSource.connect(
            address,
            scope=scope,
            topic="records",
            kafka_topic=physical,
            group="workers",
            consumer=name,
            max_pending=1,
            request_timeout_ms=30000,
        )
        try:
            if fault is not None:
                original_commit = source._client.commit

                async def commit(offsets):
                    assert offsets == {partition: 1}
                    await fault(original_commit, offsets)

                source._client.commit = commit
            with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
                async with open_host(tmp_path / "runs.sqlite", nodes) as host:
                    consumer = route(source, inbox, host, graph)
                    service = r.WorkflowConsumerService(
                        consumer,
                        name,
                        poll_interval=0.025,
                        min_idle_ms=0,
                    )
                    stop = asyncio.Event()
                    async with asyncio.TaskGroup() as tasks:
                        tasks.create_task(service.run(stop_event=stop))
                        try:
                            yield host, source, service, consumer
                        finally:
                            stop.set()
        finally:
            await source.aclose()

    async def run():
        admin = AIOKafkaAdminClient(bootstrap_servers=address, request_timeout_ms=8000)
        try:
            await admin.start()
            await admin.create_topics([NewTopic(physical, 1, 3)])
            before = await check_partition(admin, lambda state: len(state["isr"]) == 3)
            first_write = await publish("original", 1)
            assert first_write.offset == 0
            attempting, release = asyncio.Event(), asyncio.Event()

            async def unsubmitted_commit(commit, offsets):
                attempting.set()
                await release.wait()
                raise ConnectionError(
                    "Injected failure before the broker receives the offset commit"
                )

            async with host_consumer("before-failover", unsubmitted_commit) as (
                host,
                source,
                service,
                _,
            ):
                original = (await waiting(service, seconds=24)).pending[0]
                (approval,) = await pending_count(await host.aattach(original.ref), 1)
                await approved(host, approval)
                try:
                    await asyncio.wait_for(attempting.wait(), 15)
                    assert calls == ["original"]

                    temporary = request.with_suffix(".tmp")
                    temporary.write_text(str(before["leader"]))
                    temporary.replace(request)
                    after = await check_partition(
                        admin,
                        lambda state: (
                            state["leader"] >= 0
                            and state["leader"] != before["leader"]
                            and len(state["isr"]) == 2
                            and before["leader"] not in state["isr"]
                        ),
                    )
                finally:
                    release.set()

                failed = await observe_status(service, lambda current: current.state == "error")
                assert failed.error_code == "kafka_offset_commit_unconfirmed"
                assert failed.acknowledged == 0
                assert source.unconfirmed_offset == (0, 1)
                assert await source._client.committed(partition) is None

            async def lost_reply(commit, offsets):
                await commit(offsets)
                raise ConnectionError(
                    "Injected loss of the broker's successful offset commit reply"
                )

            async with host_consumer("after-failover", lost_reply) as (
                host,
                source,
                service,
                consumer,
            ):
                failed = await observe_status(
                    service,
                    lambda current: current.state == "error",
                    seconds=26,
                )
                assert failed.error_code == "kafka_offset_commit_unconfirmed"
                assert failed.acknowledged == 0
                assert source.unconfirmed_offset == (0, 1)
                assert await source._client.committed(partition) == 1
                ref = await consumer._original_ref(
                    r.MessageEnvelope("original", "records", {"n": 1})
                )
                assert ref == original.ref
                assert (await (await host.aattach(ref)).status()).state == "succeeded"
                assert calls == ["original"]

            assert (await publish("following", 2)).offset == 1
            async with host_consumer("after-lost-reply") as (host, source, service, _):
                following = (await waiting(service, seconds=24)).pending[0]
                assert following.delivery.broker_id == "kafka:0:1"
                assert following.ref != original.ref
                (approval,) = await pending_count(await host.aattach(following.ref), 1)
                await approved(host, approval)
                await observe_status(service, lambda current: current.acknowledged == 1, seconds=20)
                assert await source._client.committed(partition) == 2

            with closing(sqlite3.connect(db)) as connection:
                effects = connection.execute(
                    "SELECT business_id FROM effects ORDER BY rowid"
                ).fetchall()
            assert calls == ["original", "following"]
            assert effects == [("original",), ("following",)]
            assert submissions == [("original", original.ref), ("following", following.ref)]
            (tmp_path / "kafka-failover-evidence.json").write_text(
                json.dumps(
                    {
                        "topic": physical,
                        "before": before,
                        "after": after,
                        "offsets": [None, 1, 2],
                        "effects": calls,
                        "runs": [item[1].to_dict() for item in submissions],
                    },
                    indent=2,
                )
                + "\n"
            )
        finally:
            await admin.close()

    asyncio.run(asyncio.wait_for(run(), 145))
