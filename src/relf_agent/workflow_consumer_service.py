"""Continuously admit and observe a fixed Workflow message route."""

import asyncio
from copy import deepcopy
from dataclasses import dataclass, replace

from .agent_runtime import seconds
from .errors import RalfError, ValidationError
from .messaging import Delivery, _integer, _text
from .workflow_message_consumer import (
    WorkflowDeliveryResult,
    WorkflowMessageConsumer,
    _DeliveryRevoked,
)


@dataclass(frozen=True)
class WorkflowConsumerStatus:
    state: str
    acknowledged: int = 0
    pending: tuple[WorkflowDeliveryResult, ...] = ()
    error_code: str | None = None
    dead_lettered: int = 0


@dataclass
class _TrackedDelivery:
    delivery: Delivery
    result: WorkflowDeliveryResult | None = None


class WorkflowConsumerService:
    """Serve one bounded broker route while borrowing its execution resources."""

    def __init__(
        self,
        consumer,
        consumer_name,
        *,
        limit=1,
        max_pending=1,
        min_idle_ms=30000,
        poll_interval=1,
        operation_seconds=60,
        dead_letter_topic=None,
        dead_letter_outbox=None,
    ):
        if not isinstance(consumer, WorkflowMessageConsumer):
            raise ValidationError("Consumer service requires a fixed WorkflowMessageConsumer")
        _text(consumer_name, "Consumer")
        _integer(limit, "Delivery limit")
        _integer(max_pending, "Pending delivery limit", 1, 1000000)
        _integer(min_idle_ms, "Minimum claim idle time", 0, 2**31 - 1)
        if not seconds(poll_interval, "Consumer poll interval") or not seconds(
            operation_seconds, "Consumer operation limit"
        ):
            raise ValidationError("Consumer intervals and operation limits must be positive")
        if (dead_letter_topic is None) != (dead_letter_outbox is None):
            raise ValidationError("Configure both a dead-letter topic and Outbox")
        if dead_letter_outbox is not None:
            consumer._dead_letter_publisher(dead_letter_outbox, dead_letter_topic)
        self._dead_letter_topic = dead_letter_topic
        self._dead_letter_outbox = dead_letter_outbox
        self._consumer, self._name = consumer, consumer_name
        self._limit, self._max_pending = min(limit, max_pending), max_pending
        self._min_idle_ms = min_idle_ms
        self._poll_interval, self._operation_seconds = poll_interval, operation_seconds
        self._status = WorkflowConsumerStatus("idle")

    def status(self):
        """Return the latest bounded observations for this host invocation."""
        return deepcopy(self._status)

    def _publish_pending(self, active):
        self._status = replace(
            self._status,
            pending=tuple(entry.result for entry in active.values() if entry.result is not None),
        )

    async def _record(self, active, entry, result, settled):
        if result.acknowledged:
            self._status = replace(self._status, acknowledged=self._status.acknowledged + 1)
        key = entry.delivery.broker_id
        if active.get(key) is not entry:
            return
        if settled:
            active.pop(key)
        else:
            entry.result = result
        self._publish_pending(active)
        if result.snapshot.state not in {"failed", "cancelled"}:
            return
        if self._dead_letter_outbox is None:
            self._status = replace(
                self._status,
                state="needs_attention",
                error_code=(result.snapshot.error or {}).get("code"),
            )
            return
        try:
            async with asyncio.timeout(self._operation_seconds):
                transferred = await self._consumer._dead_letter(
                    entry.delivery,
                    outbox=self._dead_letter_outbox,
                    topic=self._dead_letter_topic,
                    require_settled=False,
                )
        except _DeliveryRevoked:
            if active.get(key) is entry:
                active.pop(key)
            self._publish_pending(active)
            return
        if transferred is not None:
            if active.get(key) is entry:
                active.pop(key)
            if transferred.acknowledged:
                self._status = replace(self._status, dead_lettered=self._status.dead_lettered + 1)
            self._publish_pending(active)

    async def _revalidate_ownership(self, active):
        batch = tuple(active.items())
        if not batch:
            return
        async with asyncio.timeout(self._operation_seconds):
            renewed = await self._consumer._renew(
                self._name, tuple(entry.delivery for _, entry in batch)
            )
        for key, entry in batch:
            if key not in renewed and active.get(key) is entry:
                active.pop(key)
        self._publish_pending(active)

    async def _maintain_ownership(self, active):
        while True:
            await asyncio.sleep(self._min_idle_ms / 3000)
            await self._revalidate_ownership(active)

    async def _poll_once(self, active, stop):
        if self._consumer._assigned_source:
            await self._revalidate_ownership(active)
        for key, entry in tuple(active.items()):
            if stop.is_set():
                return
            if active.get(key) is not entry:
                continue
            async with asyncio.timeout(self._operation_seconds):
                result, settled = await self._consumer._observe_ref(
                    entry.delivery, entry.result.ref
                )
            await self._record(active, entry, result, settled)
            if self._status.state == "needs_attention":
                return

        slots = self._limit - len(active)
        if slots == 0 or stop.is_set():
            return
        async with asyncio.timeout(self._operation_seconds):
            deliveries = await self._consumer._poll_deliveries(
                self._name,
                limit=slots,
                max_pending=self._max_pending,
                min_idle_ms=self._min_idle_ms,
                known=active,
            )
        batch = tuple(_TrackedDelivery(delivery) for delivery in deliveries)
        active.update((entry.delivery.broker_id, entry) for entry in batch)
        for entry in batch:
            if stop.is_set():
                return
            if active.get(entry.delivery.broker_id) is not entry:
                continue
            try:
                async with asyncio.timeout(self._operation_seconds):
                    result, settled = await self._consumer._consume(entry.delivery, wait_timeout=0)
            except _DeliveryRevoked:
                active.pop(entry.delivery.broker_id, None)
                self._publish_pending(active)
                continue
            await self._record(active, entry, result, settled)
            if self._status.state == "needs_attention":
                return

    async def _drive(self, active, stop):
        while not stop.is_set():
            await self._poll_once(active, stop)
            if self._status.state == "needs_attention":
                return
            try:
                async with asyncio.timeout(self._poll_interval):
                    await stop.wait()
            except TimeoutError:
                pass

    async def run(self, *, stop_event=None):
        """Serve until stopped, or until a delivery or route requires attention."""
        if self._status.state == "running":
            raise ValidationError("Workflow consumer service is already running")
        if stop_event is not None and not isinstance(stop_event, asyncio.Event):
            raise ValidationError("Consumer stop_event requires an asyncio.Event")
        stop = asyncio.Event() if stop_event is None else stop_event
        self._status = WorkflowConsumerStatus("running")
        active = {}
        try:
            async with asyncio.TaskGroup() as tasks:
                heartbeat = None
                if (
                    not self._consumer._assigned_source
                    and self._min_idle_ms
                    and self._consumer._supports_renewal()
                ):
                    heartbeat = tasks.create_task(self._maintain_ownership(active))
                try:
                    await self._drive(active, stop)
                finally:
                    if heartbeat is not None:
                        heartbeat.cancel()
        except Exception as exc:
            error = exc
            while isinstance(error, ExceptionGroup):
                error = error.exceptions[0]
            if isinstance(error, TimeoutError):
                code = "consumer_operation_timeout"
            else:
                code = error.code if isinstance(error, RalfError) else type(error).__name__
            self._status = replace(self._status, state="error", error_code=code)
        finally:
            if self._status.state == "running":
                self._status = replace(self._status, state="stopped")
        return self.status()
