"""Attach broker deliveries to Runs and explicitly dispose of settled failures."""

from dataclasses import asdict, dataclass

from .agent import Agent
from .agent_harness import AgentHarness
from .agent_run import RunRef
from .agent_runtime import seconds
from .errors import DefinitionMismatch, IdempotencyConflict, ValidationError
from .handoff import _completed, call_inbox, validate_inbox
from .messaging import (
    Delivery,
    MessageBusError,
    MessageEnvelope,
    _delivery,
    _inputs,
    _integer,
    _text,
)
from .ports import is_async_callable, is_sync_callable
from .run_supervisor import TERMINAL, settled_run
from .types import RunSnapshot, credits, digest

_REDRIVE_PREFIX = "workflow-redrive:"
_REDRIVE_KIND = "workflow-redrive-v1"


@dataclass(frozen=True)
class WorkflowDeliveryResult:
    delivery: Delivery
    ref: RunRef
    snapshot: RunSnapshot
    acknowledged: bool


@dataclass(frozen=True)
class WorkflowDeadLetterResult:
    ref: RunRef
    snapshot: RunSnapshot
    message: MessageEnvelope
    broker_id: str
    acknowledged: bool


@dataclass(frozen=True)
class WorkflowRedriveResult:
    original_ref: RunRef
    message: MessageEnvelope
    broker_id: str


async def _flush_message(publish, bus, scope, message):
    broker_id = await _completed(await publish(bus, scope, message), "Outbox.flush_message")
    _text(broker_id, "Broker identity")
    return broker_id


class _DeliveryRevoked(MessageBusError):
    code = "delivery_revoked"


class WorkflowMessageConsumer:
    """Borrow the transport, Inbox and Agent; the Agent's authority owns all Run state."""

    def __init__(self, bus, inbox, agent, *, topic, group, budget=32, publisher=None):
        if not isinstance(agent, Agent) or not isinstance(agent.harness, AgentHarness):
            raise ValidationError("Workflow message consumer requires a fixed Agent")
        if not is_async_callable(getattr(bus, "ack", None)):
            raise ValidationError("Workflow message consumer requires async broker acknowledgement")
        validate_inbox(inbox)
        _inputs(agent.runtime.scope, topic, group)
        credits(budget)
        if publisher is not None and (
            not is_async_callable(getattr(publisher, "publish", None))
            or not is_sync_callable(getattr(publisher, "topic_binding", None))
        ):
            raise ValidationError(
                "Separate Workflow publisher requires async publish and synchronous topic_binding"
            )
        self._publisher = bus if publisher is None else publisher
        self._explicit_publisher = publisher is not None
        self._bus, self._inbox, self._agent = bus, inbox, agent
        self._runtime, self._scope = agent.runtime, agent.runtime.scope
        self._locator, self._definition = self._runtime.authority_locator, agent.harness.identity
        self._topic, self._group, self._budget = topic, group, budget
        self._assigned_source = is_async_callable(getattr(bus, "receive_assigned", None))
        if self._assigned_source and not self._supports_renewal():
            raise ValidationError("Partition-assigned input requires an async ownership check")

    def _check_binding(self):
        if (
            self._agent.runtime is not self._runtime
            or self._runtime.scope != self._scope
            or self._runtime.authority_locator != self._locator
            or not isinstance(self._agent.harness, AgentHarness)
            or self._agent.harness.identity != self._definition
        ):
            raise DefinitionMismatch("Workflow message route or fixed Agent changed")

    def _intent(self, message):
        identity = digest(
            [
                "workflow-delivery-v1",
                asdict(self._scope),
                self._topic,
                self._group,
                message.message_id,
            ]
        )
        return MessageEnvelope(
            "workflow-delivery:" + identity,
            self._topic,
            {
                "kind": "workflow-delivery-v1",
                "message_digest": digest(message.to_dict()),
                "authority": self._locator,
                "definition": self._definition,
                "budget": self._budget,
            },
        )

    def _reference(self, ref):
        if (
            not isinstance(ref, RunRef)
            or ref.authority_locator != self._locator
            or (ref.workspace, ref.principal) != (self._scope.workspace, self._scope.principal)
        ):
            raise DefinitionMismatch("Workflow message receipt belongs to a different authority")
        return ref

    def _receipt_ref(self, receipt):
        if set(receipt) != {"ref"}:
            raise ValidationError("Workflow message Inbox requires the original RunRef")
        return self._reference(RunRef.from_dict(receipt["ref"]))

    async def _original_ref(self, message):
        intent = self._intent(message)
        if await call_inbox(self._inbox, "result", self._scope, intent.message_id) is None:
            raise ValidationError("Operation requires the original Run receipt")
        receipt = await call_inbox(self._inbox, "accept", self._scope, intent)
        if receipt is None:
            raise ValidationError("Operation requires the original Run receipt")
        self._check_binding()
        return self._receipt_ref(receipt)

    async def _business_id(self, message):
        if not message.message_id.startswith(_REDRIVE_PREFIX):
            return message.message_id
        receipt = await call_inbox(self._inbox, "result", self._scope, message.message_id)
        if receipt is None or receipt.get("kind") != _REDRIVE_KIND:
            raise ValidationError("Redrive message requires a durable admission receipt")
        if receipt.get("target_digest") != digest(self._intent(message).to_dict()):
            raise IdempotencyConflict("Redrive message differs from its admitted route or payload")
        business_id = receipt.get("business_id")
        _text(business_id, "Original business message identity")
        return business_id

    async def _ack(self, delivery):
        self._check_binding()
        ack = await self._bus.ack(self._scope, self._topic, self._group, delivery)
        if type(ack) is not int or ack not in (0, 1):
            raise MessageBusError("Broker did not return a valid acknowledgement")
        return bool(ack)

    def _supports_renewal(self):
        return is_async_callable(getattr(self._bus, "renew", None))

    async def _renew(self, consumer, deliveries):
        self._check_binding()
        renewed = await self._bus.renew(
            self._scope, self._topic, self._group, consumer, deliveries=deliveries
        )
        identities = {delivery.broker_id for delivery in deliveries}
        if (
            not isinstance(renewed, tuple)
            or any(not isinstance(item, str) or item not in identities for item in renewed)
            or len(set(renewed)) != len(renewed)
        ):
            raise MessageBusError("Broker returned invalid workflow renewals")
        return set(renewed)

    async def _require_assignment(self, delivery):
        if self._assigned_source and not await self._renew(delivery.consumer, (delivery,)):
            raise _DeliveryRevoked("Broker revoked the Workflow delivery")
        self._check_binding()

    async def consume(self, delivery, *, wait_timeout=0):
        result, _ = await self._consume(delivery, wait_timeout=wait_timeout)
        return result

    async def _consume(self, delivery, *, wait_timeout):
        seconds(wait_timeout, "Workflow delivery wait timeout")
        self._check_binding()
        _delivery(self._scope, self._topic, self._group, delivery)
        original = delivery.message
        business_id = await self._business_id(original)
        await self._require_assignment(delivery)
        intent = self._intent(original)
        receipt = await call_inbox(self._inbox, "accept", self._scope, intent)
        self._check_binding()
        if receipt is None:
            await self._require_assignment(delivery)
            run = await self._agent.submit(
                {"id": business_id, "value": original.payload},
                command_id=intent.message_id,
                budget=self._budget,
            )
            self._check_binding()
            ref = self._reference(run.ref)
            await call_inbox(self._inbox, "complete", self._scope, intent, {"ref": ref.to_dict()})
        else:
            ref = self._receipt_ref(receipt)
            run = await self._runtime.aattach(ref)
            if (await run.status()).state not in TERMINAL:
                await self._require_assignment(delivery)
                run = await run.resume()
        return await self._observe_run(delivery, run, ref, wait_timeout)

    async def observe(self, delivery, *, wait_timeout=0):
        """Observe an admitted delivery and acknowledge it once its Run settles."""
        seconds(wait_timeout, "Workflow delivery wait timeout")
        self._check_binding()
        _delivery(self._scope, self._topic, self._group, delivery)
        ref = await self._original_ref(delivery.message)
        result, _ = await self._observe_ref(delivery, ref, wait_timeout=wait_timeout)
        return result

    async def _observe_ref(self, delivery, ref, *, wait_timeout=0):
        self._check_binding()
        run = await self._runtime.aattach(ref)
        return await self._observe_run(delivery, run, ref, wait_timeout)

    async def _observe_run(self, delivery, run, ref, wait_timeout):
        snapshot = (await run.wait(wait_timeout=wait_timeout)).snapshot
        if snapshot.state == "succeeded":
            details = await run.diagnostics()
            snapshot = details.snapshot
            if snapshot.state == "succeeded" and not snapshot.pending and settled_run(details):
                ack = await self._ack(delivery)
                return WorkflowDeliveryResult(delivery, ref, snapshot, ack), True
        return WorkflowDeliveryResult(delivery, ref, snapshot, False), False

    async def _failed_snapshot(self, ref, *, require_settled=True):
        run = await self._runtime.aattach(ref)
        details = await run.diagnostics()
        snapshot = details.snapshot
        if (
            snapshot.state not in ("failed", "cancelled")
            or (details.workflow or {}).get("quiescent") is not True
            or not settled_run(details)
        ):
            if require_settled:
                raise ValidationError(
                    "Dead-letter delivery requires a settled failed or cancelled Run"
                )
            return None
        return snapshot

    async def dead_letter(self, delivery, *, outbox, topic):
        """Publish a settled failed delivery for review, then acknowledge its source."""
        return await self._dead_letter(delivery, outbox=outbox, topic=topic)

    def _dead_letter_publisher(self, outbox, topic):
        _inputs(self._scope, topic)
        if topic == self._topic:
            raise ValidationError("Dead-letter topic must differ from the source topic")
        publish = getattr(outbox, "flush_message", None)
        if not is_async_callable(publish) or not is_async_callable(
            getattr(self._publisher, "publish", None)
        ):
            raise ValidationError(
                "Dead-letter delivery requires async Outbox.flush_message and broker publication"
            )
        self._publication_binding(topic)
        return publish

    def _publication_binding(self, topic):
        if not self._explicit_publisher:
            return None
        binding = self._publisher.topic_binding(self._scope, topic)
        _text(binding, "Workflow publication destination")
        return binding

    def _publication_marker(self, message):
        binding = self._publication_binding(message.topic)
        if binding is None:
            return None
        return MessageEnvelope(
            "workflow-publication:" + digest(message.message_id),
            message.topic,
            {"destination": binding, "envelope_digest": digest(message.to_dict())},
        )

    async def _pin_publication(self, message):
        marker = self._publication_marker(message)
        if marker is not None:
            receipt = await call_inbox(self._inbox, "accept", self._scope, marker)
            if receipt is None:
                await call_inbox(self._inbox, "complete", self._scope, marker, marker.payload)
            elif receipt != marker.payload:
                raise IdempotencyConflict("Workflow publication destination changed")
        return marker

    async def _dead_letter(self, delivery, *, outbox, topic, require_settled=True):
        self._check_binding()
        _delivery(self._scope, self._topic, self._group, delivery)
        publish = self._dead_letter_publisher(outbox, topic)
        ref = await self._original_ref(delivery.message)
        snapshot = await self._failed_snapshot(ref, require_settled=require_settled)
        if snapshot is None:
            return None

        message = MessageEnvelope(
            self._dead_letter_id(delivery.message),
            topic,
            {
                "kind": "workflow-dead-letter-v1",
                "original": delivery.message.to_dict(),
                "source_group": self._group,
                "ref": ref.to_dict(),
                "state": snapshot.state,
            },
        )
        await self._require_assignment(delivery)
        marker = await self._pin_publication(message)
        await self._require_assignment(delivery)
        if marker != self._publication_marker(message):
            raise DefinitionMismatch("Workflow publication binding changed during admission")
        broker_id = await _flush_message(publish, self._publisher, self._scope, message)
        ack = await self._ack(delivery)
        return WorkflowDeadLetterResult(ref, snapshot, message, broker_id, ack)

    def _dead_letter_id(self, message):
        return "workflow-dead-letter:" + digest(self._intent(message).message_id)

    def _archived_original(self, dead_letter):
        payload = dead_letter.payload
        original_data = payload.get("original")
        if (
            set(payload) != {"kind", "original", "source_group", "ref", "state"}
            or payload["kind"] != "workflow-dead-letter-v1"
            or payload["source_group"] != self._group
            or payload["state"] not in ("failed", "cancelled")
            or not isinstance(original_data, dict)
            or set(original_data) != {"message_id", "topic", "payload"}
        ):
            raise ValidationError("Dead letter does not belong to this Workflow consumer")
        original = MessageEnvelope(**original_data)
        if original.topic != self._topic or dead_letter.message_id != self._dead_letter_id(
            original
        ):
            raise ValidationError("Dead letter does not belong to this Workflow consumer")
        return original, RunRef.from_dict(payload["ref"]), payload["state"]

    async def redrive(self, dead_letter, *, outbox, target):
        """Publish one admitted retry of an archived failure to a Workflow consumer."""
        self._check_binding()
        if (
            not isinstance(target, WorkflowMessageConsumer)
            or target._scope != self._scope
            or target._publisher is not self._publisher
            or target._explicit_publisher != self._explicit_publisher
            or target._inbox is not self._inbox
        ):
            raise ValidationError(
                "Redrive routes require the same trusted Scope, publisher and Inbox"
            )
        target._check_binding()
        if not isinstance(dead_letter, MessageEnvelope):
            raise ValidationError("Redrive requires a dead-letter envelope")
        lookup, publish = (
            getattr(outbox, "published_message", None),
            getattr(outbox, "flush_message", None),
        )
        if not is_async_callable(lookup) or not is_async_callable(publish):
            raise ValidationError("Redrive requires async Outbox publication and receipt lookup")

        broker_id = await _completed(
            await lookup(self._scope, dead_letter), "Outbox.published_message"
        )
        if broker_id is None:
            raise ValidationError("Redrive requires a durably published dead letter")
        _text(broker_id, "Original dead-letter broker identity")
        marker = self._publication_marker(dead_letter)
        if marker is not None:
            recorded = await call_inbox(self._inbox, "result", self._scope, marker.message_id)
            if recorded != marker.payload:
                raise DefinitionMismatch("Original dead-letter destination changed")
        original, original_ref, terminal = self._archived_original(dead_letter)
        if target._topic == dead_letter.topic or (
            target._topic == self._topic
            and (
                not original.message_id.startswith(_REDRIVE_PREFIX) or target._group != self._group
            )
        ):
            raise ValidationError("Redrive requires a dedicated Workflow topic")
        ref = await self._original_ref(original)
        if ref != original_ref or (await self._failed_snapshot(ref)).state != terminal:
            raise DefinitionMismatch(
                "Dead letter does not match the original Run and terminal state"
            )

        message = MessageEnvelope(
            _REDRIVE_PREFIX + digest(dead_letter.message_id), target._topic, original.payload
        )
        destination = target._publication_binding(target._topic)
        if destination is not None:
            ingress = getattr(target._bus, "topic_binding", None)
            if not is_sync_callable(ingress) or ingress(self._scope, target._topic) != destination:
                raise DefinitionMismatch("Redrive publisher and target read different topics")
        admission = MessageEnvelope(
            message.message_id,
            message.topic,
            {
                "kind": _REDRIVE_KIND,
                "target_digest": digest(target._intent(message).to_dict()),
                "business_id": await self._business_id(original),
                "source_ref": ref.to_dict(),
                "dead_letter_id": dead_letter.message_id,
                **({"destination": destination} if destination is not None else {}),
            },
        )
        self._check_binding()
        target._check_binding()
        recorded = await call_inbox(self._inbox, "accept", self._scope, admission)
        if recorded is None:
            await call_inbox(self._inbox, "complete", self._scope, admission, admission.payload)
        elif recorded != admission.payload:
            raise IdempotencyConflict("Redrive admission receipt differs from the original")
        self._check_binding()
        target._check_binding()
        if destination != target._publication_binding(target._topic):
            raise DefinitionMismatch("Redrive publisher destination changed during admission")
        broker_id = await _flush_message(publish, self._publisher, self._scope, message)
        return WorkflowRedriveResult(ref, message, broker_id)

    async def poll(self, consumer, *, limit=1, max_pending=1, min_idle_ms=30000, wait_timeout=0):
        """Claim existing work first; atomically bound new pending admissions."""
        seconds(wait_timeout, "Workflow delivery wait timeout")
        deliveries = await self._poll_deliveries(
            consumer, limit=limit, max_pending=max_pending, min_idle_ms=min_idle_ms
        )
        return [await self.consume(delivery, wait_timeout=wait_timeout) for delivery in deliveries]

    async def _poll_deliveries(self, consumer, *, limit, max_pending, min_idle_ms, known=None):
        self._check_binding()
        _inputs(self._scope, self._topic, self._group, consumer)
        _integer(limit, "Delivery limit")
        _integer(max_pending, "Pending delivery limit", 1, 1000000)
        _integer(min_idle_ms, "Minimum claim idle time", 0, 2**31 - 1)
        arguments = (self._scope, self._topic, self._group, consumer)
        if self._assigned_source:
            received = await self._bus.receive_assigned(
                *arguments, limit=limit, max_pending=max_pending, exclude=tuple(known or ())
            )
            return self._new_deliveries(received, consumer, limit, known)
        receive_bounded = getattr(self._bus, "receive_bounded", None)
        if not is_async_callable(receive_bounded) or not is_async_callable(
            getattr(self._bus, "claim", None)
        ):
            raise ValidationError("Workflow polling requires a bounded async message bus")
        claim_excluding = getattr(self._bus, "claim_excluding", None)
        if known and is_async_callable(claim_excluding):
            claimed = await claim_excluding(
                *arguments, exclude=tuple(known), limit=limit, min_idle_ms=min_idle_ms
            )
        else:
            claimed = await self._bus.claim(*arguments, limit=limit, min_idle_ms=min_idle_ms)
        deliveries = self._new_deliveries(claimed, consumer, limit, known)
        if not deliveries:
            self._check_binding()
            received = await receive_bounded(*arguments, limit=limit, max_pending=max_pending)
            deliveries = self._new_deliveries(received, consumer, limit, known)
        return deliveries

    def _new_deliveries(self, deliveries, consumer, limit, known):
        if not isinstance(deliveries, list) or len(deliveries) > limit:
            raise MessageBusError("Broker returned invalid workflow deliveries")
        result, seen = [], set()
        for delivery in deliveries:
            _delivery(self._scope, self._topic, self._group, delivery)
            if delivery.consumer != consumer:
                raise MessageBusError("Broker returned a delivery for another consumer")
            if delivery.broker_id in seen:
                raise MessageBusError("Broker returned a duplicate workflow delivery")
            seen.add(delivery.broker_id)
            previous = None if known is None else known.get(delivery.broker_id)
            if previous is None:
                result.append(delivery)
            elif previous.delivery != delivery:
                raise MessageBusError("Broker changed a pending workflow delivery")
        return result
