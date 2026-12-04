"""Bound Kafka destinations for Workflow publication and Outbox replay."""

import asyncio

from .errors import RalfError, ValidationError
from .kafka_workflows import (
    _kafka_metadata,
    _kafka_topic,
    _observe_completion,
    _topic_binding,
    encode_kafka_workflow_message,
)
from .messaging import MessageBusError, MessageEnvelope, _inputs, _integer, _text
from .types import Scope, digest


class KafkaWorkflowPublisher:
    """Publish scoped envelopes and return stable receipts after broker acknowledgement."""

    def __init__(self, producer, scope, topics, cluster_id, timeout):
        self._producer, self._scope, self._topics = producer, scope, topics
        self._cluster_id, self._timeout = cluster_id, timeout
        self._lock = asyncio.Lock()
        self._close_task = None

    @classmethod
    async def connect(
        cls,
        bootstrap_servers: str,
        *,
        scope: Scope,
        topics: dict[str, str],
        request_timeout_ms: int = 8000,
        ssl_context=None,
    ):
        """Bind trusted logical names to precreated topics in one Kafka cluster."""
        _inputs(scope, "kafka")
        _text(bootstrap_servers, "Bootstrap servers")
        _integer(request_timeout_ms, "Kafka request timeout", 1000, 30000)
        if not isinstance(topics, dict):
            raise ValidationError("Kafka publication topics require a dict")
        routes = dict(topics)
        _integer(len(routes), "Kafka publication topic count")
        for name, topic in routes.items():
            _inputs(scope, name)
            _kafka_topic(topic)
        if len(set(routes.values())) != len(routes):
            raise ValidationError("Kafka publication routes require separate physical topics")
        try:
            from aiokafka import AIOKafkaProducer
        except ImportError:
            raise ValidationError(
                "Install relf-agent[kafka] to connect a Kafka publisher"
            ) from None

        connection = {
            "bootstrap_servers": bootstrap_servers,
            "request_timeout_ms": request_timeout_ms,
            "security_protocol": "SSL" if ssl_context is not None else "PLAINTEXT",
            "ssl_context": ssl_context,
        }
        producer = AIOKafkaProducer(**connection, acks="all", enable_idempotence=False)
        timeout = request_timeout_ms / 1000
        try:
            async with asyncio.timeout(timeout):
                cluster_id = await _kafka_metadata(connection, verify_topics=routes.values())
                await producer.start()
        except BaseException as exc:
            await producer.stop()
            if not isinstance(exc, Exception) or isinstance(exc, RalfError):
                raise
            raise MessageBusError("Kafka Workflow publisher could not connect") from None
        return cls(producer, scope, routes, cluster_id, timeout)

    def topic_binding(self, scope: Scope, topic: str) -> str:
        """Describe an exact Kafka destination for a trusted logical topic."""
        _inputs(scope, topic)
        if scope != self._scope or topic not in self._topics:
            raise ValidationError("Kafka Workflow publication route is not configured")
        return _topic_binding(scope, topic, self._cluster_id, self._topics[topic])

    async def publish(self, scope: Scope, message: MessageEnvelope) -> str:
        raw = encode_kafka_workflow_message(scope, message)
        binding = self.topic_binding(scope, message.topic)
        async with self._lock:
            if self._close_task is not None:
                raise MessageBusError("Kafka Workflow publisher is closing or closed")
            try:
                async with asyncio.timeout(self._timeout):
                    receipt = await self._producer.send_and_wait(
                        self._topics[message.topic],
                        raw,
                        key=message.message_id.encode("utf-8"),
                    )
                if (
                    receipt.topic != self._topics[message.topic]
                    or type(receipt.partition) is not int
                    or receipt.partition < 0
                    or type(receipt.offset) is not int
                    or receipt.offset < 0
                ):
                    raise MessageBusError("Kafka returned an invalid publication receipt")
            except Exception:
                raise MessageBusError("Kafka Workflow publication was not confirmed") from None
        return "kafka-publication:" + digest([binding, message.to_dict()])

    async def aclose(self):
        """Drain local producer records and allow callers to retry an interrupted close."""
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._stop())
            self._close_task.add_done_callback(_observe_completion)
        await asyncio.shield(self._close_task)

    async def _stop(self):
        async with self._lock:
            await self._producer.stop()
