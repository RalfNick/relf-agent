"""Kafka consumer-group input for the durable Workflow Inbox."""

import asyncio
import json
import re
import secrets
from dataclasses import asdict, dataclass

from .errors import RalfError, ValidationError
from .messaging import (
    MAX_MESSAGE_BYTES,
    Delivery,
    MessageBusError,
    MessageEnvelope,
    _binding,
    _claim_exclusions,
    _delivery,
    _inputs,
    _integer,
    _json,
    _renew_leases,
    _text,
)
from .types import Scope, digest


def _kafka_topic(topic):
    if (
        not isinstance(topic, str)
        or re.fullmatch(r"[a-zA-Z0-9._-]{1,249}", topic) is None
        or topic in {".", ".."}
    ):
        raise ValidationError("Invalid Kafka topic name")


def _topic_binding(scope, logical_topic, cluster_id, physical_topic):
    return "kafka:" + digest([asdict(scope), logical_topic, cluster_id, physical_topic])


async def _kafka_metadata(connection, *, verify_topics=()):
    from aiokafka.admin import AIOKafkaAdminClient

    admin = AIOKafkaAdminClient(**connection)
    try:
        await admin.start()
        cluster_id = (await admin.describe_cluster()).get("cluster_id")
        if not isinstance(cluster_id, str) or not cluster_id:
            raise MessageBusError("Kafka cluster identity is unavailable")
        if verify_topics and set(verify_topics) - set(await admin.list_topics()):
            raise MessageBusError("Kafka Workflow topics must be precreated and visible")
        return cluster_id
    finally:
        await admin.close()


class KafkaOffsetCommitUnconfirmed(MessageBusError):
    """An offset commit could not be confirmed for a partition head."""

    code = "kafka_offset_commit_unconfirmed"

    def __init__(self, partition: int, next_offset: int):
        self.partition = partition
        self.next_offset = next_offset
        super().__init__(
            f"Kafka did not confirm offset {next_offset} for partition {partition}; reconnect"
        )


def encode_kafka_workflow_message(scope: Scope, message: MessageEnvelope) -> bytes:
    """Encode a scoped Workflow envelope for a host-owned Kafka producer."""
    if not isinstance(message, MessageEnvelope):
        raise ValidationError("Kafka Workflow input requires a MessageEnvelope")
    _inputs(scope, message.topic)
    return _json({"scope": asdict(scope), "message": message.to_dict()}).encode("utf-8")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value
    return result


def _decode_envelope(raw, scope, topic):
    if not isinstance(raw, bytes) or len(raw) > MAX_MESSAGE_BYTES:
        raise MessageBusError("Kafka Workflow payload is missing or exceeds its byte limit")
    try:
        document = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
        if set(document) != {"scope", "message"} or document["scope"] != asdict(scope):
            raise ValueError("Scope mismatch")
        message = MessageEnvelope(**document["message"])
        if message.topic != topic:
            raise ValueError("Topic mismatch")
        return message
    except (TypeError, ValueError, ValidationError, RecursionError):
        raise MessageBusError(
            "Kafka record does not contain the scoped Workflow envelope"
        ) from None


@dataclass(frozen=True)
class _Head:
    delivery: Delivery
    offset: int


class KafkaWorkflowSource:
    """Read a precreated, dedicated topic with one unacknowledged head per partition."""

    def __init__(self, client, scope, topic, kafka_topic, group, consumer, max_pending, timeout):
        self._client = client
        self._route = (scope, topic, group, consumer)
        self._topic, self._partition_limit = kafka_topic, max_pending
        self._cluster_id = None
        self._timeout = timeout
        self._generation = secrets.randbits(48)
        self._epochs = {}
        self._heads = {}
        self._commit_lock = asyncio.Lock()
        self._active_commit = None
        self._pump = self._close_task = self._error = None
        self._unconfirmed_offset: tuple[int, int] | None = None

    @property
    def unconfirmed_offset(self) -> tuple[int, int] | None:
        """Return the partition and attempted next offset of the first unconfirmed commit."""
        return self._unconfirmed_offset

    def topic_binding(self, scope: Scope, topic: str) -> str:
        """Return the physical binding of a logical Workflow input topic."""
        if (scope, topic) != self._route[:2] or self._cluster_id is None:
            raise ValidationError("Kafka Workflow input topic does not match the pinned route")
        return _topic_binding(scope, topic, self._cluster_id, self._topic)

    @classmethod
    async def connect(
        cls,
        bootstrap_servers: str,
        *,
        scope: Scope,
        topic: str,
        kafka_topic: str,
        group: str,
        consumer: str,
        max_pending: int,
        request_timeout_ms: int = 8000,
        ssl_context=None,
    ):
        """Join a classic Kafka consumer group with automatic offset commits disabled."""
        _inputs(scope, topic, group, consumer)
        for value, name in (
            (bootstrap_servers, "Bootstrap servers"),
            (group, "Group"),
            (consumer, "Consumer"),
        ):
            _text(value, name)
        _kafka_topic(kafka_topic)
        _integer(max_pending, "Kafka partition limit")
        _integer(request_timeout_ms, "Kafka request timeout", 1000, 30000)
        try:
            from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener
        except ImportError:
            raise ValidationError("Install relf-agent[kafka] to connect a Kafka source") from None

        connection = {
            "bootstrap_servers": bootstrap_servers,
            "request_timeout_ms": request_timeout_ms,
            "security_protocol": "SSL" if ssl_context is not None else "PLAINTEXT",
            "ssl_context": ssl_context,
        }
        client = AIOKafkaConsumer(
            **connection,
            group_id=group,
            client_id=consumer,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            isolation_level="read_committed",
            metadata_max_age_ms=5000,
        )
        source = cls(
            client,
            scope,
            topic,
            kafka_topic,
            group,
            consumer,
            max_pending,
            request_timeout_ms / 1000,
        )

        assignment_ready = asyncio.Event()

        class Assignment(ConsumerRebalanceListener):
            async def on_partitions_revoked(self, revoked):
                await source._revoke(revoked)

            def on_partitions_assigned(self, assigned):
                source._assign(assigned)
                assignment_ready.set()

        try:
            async with asyncio.timeout(source._timeout):
                source._cluster_id = await _kafka_metadata(connection, verify_topics=(kafka_topic,))
                await client.start()
                client.subscribe([kafka_topic], listener=Assignment())
                await assignment_ready.wait()
                source._check_partition_limit()
        except BaseException as exc:
            await client.stop()
            if not isinstance(exc, Exception) or isinstance(exc, RalfError):
                raise
            raise MessageBusError(
                "Kafka Workflow source could not join the configured topic"
            ) from None
        source._pump = asyncio.create_task(source._read_heads())
        return source

    def _route_matches(self, scope, topic, group, consumer):
        _inputs(scope, topic, group, consumer)
        if (scope, topic, group, consumer) != self._route:
            raise ValidationError("Kafka Workflow input does not belong to the pinned route")

    def _open(self):
        if self._close_task is not None:
            raise MessageBusError("Kafka Workflow source is closing or closed")
        if self._unconfirmed_offset is not None:
            raise KafkaOffsetCommitUnconfirmed(*self._unconfirmed_offset)
        if self._error is not None:
            raise MessageBusError(self._error)

    def _check_partition_limit(self):
        partitions = self._client.partitions_for_topic(self._topic)
        if not partitions or len(partitions) > self._partition_limit:
            raise MessageBusError("Kafka Workflow topic is missing or exceeds its partition limit")

    def _assign(self, assigned):
        for partition in assigned:
            self._generation += 1
            self._epochs[partition] = self._generation

    async def _revoke(self, revoked):
        for partition in revoked:
            self._epochs.pop(partition, None)
            self._heads.pop(partition, None)
        # Finish the bounded request for this generation before the listener rejoins.
        if self._active_commit is not None:
            await asyncio.gather(self._active_commit, return_exceptions=True)

    def _current(self, partition, head):
        return (
            self._heads.get(partition) is head
            and self._epochs.get(partition) == head.delivery.claim_generation
            and partition in self._client.assignment()
        )

    async def _read_heads(self):
        scope, topic, group, consumer = self._route
        binding = _binding(scope, topic, group)
        try:
            while self._unconfirmed_offset is None:
                self._check_partition_limit()
                records = await self._client.getmany(timeout_ms=0, max_records=1)
                for partition, values in records.items():
                    generation = self._epochs.get(partition)
                    if generation is None or partition not in self._client.assignment():
                        continue
                    if partition in self._heads or len(values) != 1:
                        raise MessageBusError("Kafka returned multiple Workflow partition heads")
                    record = values[0]
                    message = _decode_envelope(record.value, scope, topic)
                    self._client.pause(partition)
                    delivery = Delivery(
                        f"kafka:{partition.partition}:{record.offset}",
                        message,
                        consumer,
                        binding,
                        generation,
                    )
                    self._heads[partition] = _Head(delivery, record.offset)
                await asyncio.sleep(0.05)
        except MessageBusError as exc:
            self._error = str(exc)
        except Exception:
            self._error = "Kafka Workflow polling failed; reconnect before resuming"

    async def receive_assigned(self, scope, topic, group, consumer, *, limit, max_pending, exclude):
        self._route_matches(scope, topic, group, consumer)
        _integer(limit, "Delivery limit")
        _integer(max_pending, "Pending delivery limit", 1, 1000000)
        if max_pending < self._partition_limit:
            raise ValidationError("Pending delivery limit must cover the Kafka partition limit")
        excluded = _claim_exclusions(exclude)
        self._open()
        self._check_partition_limit()
        deliveries = [
            head.delivery
            for partition, head in self._heads.items()
            if head.delivery.broker_id not in excluded and self._current(partition, head)
        ]
        return deliveries[:limit]

    async def renew(self, scope, topic, group, consumer, *, deliveries):
        self._route_matches(scope, topic, group, consumer)
        _renew_leases(scope, topic, group, consumer, deliveries)
        offered = {delivery.broker_id: delivery for delivery in deliveries}
        self._open()
        self._check_partition_limit()
        return tuple(
            head.delivery.broker_id
            for partition, head in self._heads.items()
            if offered.get(head.delivery.broker_id) == head.delivery
            and self._current(partition, head)
        )

    async def ack(self, scope, topic, group, delivery):
        _delivery(scope, topic, group, delivery)
        self._route_matches(scope, topic, group, delivery.consumer)
        self._open()
        task = asyncio.create_task(self._commit(delivery))
        # The caller can stop observing without cancelling an offset commit in flight.
        task.add_done_callback(_observe_completion)
        return await asyncio.shield(task)

    async def _commit(self, delivery):
        from aiokafka.errors import CommitFailedError, IllegalStateError

        async with self._commit_lock:
            self._open()
            self._check_partition_limit()
            for partition, head in self._heads.items():
                if head.delivery == delivery and self._current(partition, head):
                    break
            else:
                return 0
            self._active_commit = asyncio.current_task()
            try:
                async with asyncio.timeout(self._timeout):
                    await self._client.commit({partition: head.offset + 1})
            except Exception as exc:
                if isinstance(exc, (CommitFailedError, IllegalStateError)) and not self._current(
                    partition, head
                ):
                    return 0
                self._unconfirmed_offset = (partition.partition, head.offset + 1)
                raise KafkaOffsetCommitUnconfirmed(*self._unconfirmed_offset) from None
            finally:
                self._active_commit = None
            if self._current(partition, head):
                self._heads.pop(partition)
                self._client.resume(partition)
            return 1

    async def aclose(self):
        """Stop polling and drain an in-flight commit, even if the waiting caller is cancelled."""
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._stop())
            self._close_task.add_done_callback(_observe_completion)
        await asyncio.shield(self._close_task)

    async def _stop(self):
        if self._pump is not None:
            self._pump.cancel()
            await asyncio.gather(self._pump, return_exceptions=True)
        async with self._commit_lock:
            await self._client.stop()


def _observe_completion(task):
    if not task.cancelled():
        task.exception()
