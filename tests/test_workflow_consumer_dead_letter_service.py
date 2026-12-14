"""Continuous failure disposition uses the original durable Outbox and Run."""

import asyncio

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_record_stream import approved, pending_count
from .test_workflow_consumer_service import (
    fixture,
    observe_status,
    open_host,
    publish,
    route,
    waiting,
)


@pytest.mark.parametrize("fault", ["publish", "ack"])
def test_failed_delivery_transfer_recovers_and_frees_next_slot(tmp_path, fault):
    class InterruptedBus(r.InMemoryMessageBus):
        def __init__(self):
            super().__init__()
            self.interrupted = False

        async def publish(self, scope, message):
            value = await super().publish(scope, message)
            if fault == "publish" and message.topic == "failed" and not self.interrupted:
                self.interrupted = True
                raise r.MessageBusError("Lost failed-delivery publication response")
            return value

        async def ack(self, scope, topic, group, delivery):
            result = await super().ack(scope, topic, group, delivery)
            if (
                fault == "ack"
                and result == 1
                and delivery.message.message_id == "failed-order"
                and not self.interrupted
            ):
                self.interrupted = True
                raise r.MessageBusError("Lost source acknowledgement response")
            return result

    async def exercise():
        scope, bus = r.Scope(), InterruptedBus()
        await bus.ensure_group(scope, "records", "workers")
        await bus.ensure_group(scope, "failed", "reviewers")
        await publish(bus, "failed-order", 7)
        await publish(bus, "good-order", 8)
        graph, nodes, effects = fixture(effect="idempotent_write")
        inbox_path, outbox_path = tmp_path / "inbox.sqlite", tmp_path / "outbox.sqlite"
        run_path = tmp_path / "runs.sqlite"

        def service(inbox, outbox, host, name):
            return r.WorkflowConsumerService(
                route(bus, inbox, host, graph),
                name,
                poll_interval=0.01,
                min_idle_ms=0,
                dead_letter_topic="failed",
                dead_letter_outbox=outbox,
            )

        with r.SQLiteInbox(inbox_path) as inbox, r.SQLiteOutbox(outbox_path) as outbox:
            untouched = r.MessageEnvelope("pending-other-route", "other", {})
            outbox.enqueue(scope, untouched)
            async with open_host(run_path, nodes) as host:
                first = service(inbox, outbox, host, "first")
                async with asyncio.TaskGroup() as tasks:
                    driver = tasks.create_task(first.run())
                    item = (await waiting(first)).pending[0]
                    stopped = await host.aattach(item.ref)
                    await stopped.cancel(command_id="reject")
                status = driver.result()
                assert status.state == "error" and status.error_code == "message_bus_error"
                assert status.pending[0].ref == item.ref and status.dead_lettered == 0
                assert not effects
            if fault == "publish":
                assert len(outbox.pending(scope)) == 2
                assert (
                    await bus.receive_bounded(scope, "records", "workers", "check", max_pending=1)
                    == []
                )
            else:
                assert outbox.pending(scope) == [untouched]

        with r.SQLiteInbox(inbox_path) as inbox, r.SQLiteOutbox(outbox_path) as outbox:
            async with open_host(run_path, nodes) as host:
                replacement = service(inbox, outbox, host, "replacement")
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as tasks:
                    driver = tasks.create_task(replacement.run(stop_event=stop))
                    following = (await waiting(replacement)).pending[0]
                    assert following.delivery.message.message_id == "good-order"
                    run = await host.aattach(following.ref)
                    (approval,) = await pending_count(run, 1, state="waiting_approval")
                    await approved(host, approval)
                    await observe_status(replacement, lambda status: status.acknowledged == 1)
                    stop.set()
                assert driver.result().pending == ()
                assert driver.result().dead_lettered == int(fault == "publish")
                (archived,) = await bus.receive(scope, "failed", "reviewers", "reviewer", limit=4)
                assert archived.message.payload["ref"] == item.ref.to_dict()
                assert archived.message.payload["state"] == "cancelled"
                assert archived.message.payload["original"]["message_id"] == "failed-order"
                assert await outbox.published_message(scope, archived.message) == archived.broker_id
                assert await bus.claim(scope, "records", "workers", "check", min_idle_ms=0) == []
            assert outbox.pending(scope) == [untouched]
        assert [entry[0]["id"] for entry in effects] == ["good-order"]
        await bus.aclose()

    asyncio.run(asyncio.wait_for(exercise(), 35))


def test_cancelled_run_waits_for_unknown_effect_before_automatic_disposition(tmp_path):
    async def exercise():
        scope, bus = r.Scope(), r.InMemoryMessageBus()
        await bus.ensure_group(scope, "records", "workers")
        await bus.ensure_group(scope, "failed", "reviewers")
        await publish(bus, "one", 1)
        await publish(bus, "two", 2)
        graph, nodes, effects = fixture(effect="unqueryable_write", lose_reply=True)
        with (
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
            r.SQLiteOutbox(tmp_path / "outbox.sqlite") as outbox,
        ):
            async with open_host(tmp_path / "runs.sqlite", nodes) as host:
                service = r.WorkflowConsumerService(
                    route(bus, inbox, host, graph),
                    "worker",
                    poll_interval=0.01,
                    min_idle_ms=0,
                    dead_letter_topic="failed",
                    dead_letter_outbox=outbox,
                )
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as tasks:
                    driver = tasks.create_task(service.run(stop_event=stop))
                    item = (await waiting(service)).pending[0]
                    run = await host.aattach(item.ref)
                    (review,) = await pending_count(run, 1, state="waiting_approval")
                    await approved(host, review)
                    (proof,) = await pending_count(run, 1, state="waiting_reconciliation")
                    await run.cancel(command_id="cancel")
                    await observe_status(
                        service,
                        lambda status: (
                            status.pending[0].snapshot.state == "cancelled"
                            if status.pending
                            else False
                        ),
                    )
                    assert service.status().state == "running"
                    assert (await run.diagnostics()).budget["held"] == 1
                    assert outbox.pending(scope) == []
                    assert await bus.receive(scope, "failed", "reviewers", "reviewer") == []
                    assert (
                        await bus.receive_bounded(
                            scope, "records", "workers", "check", max_pending=1
                        )
                        == []
                    )
                    await run.reconcile(
                        proof["action_id"], {"record_id": "one"}, command_id="confirm"
                    )
                    status = await observe_status(service, lambda status: status.dead_lettered == 1)
                    assert status.acknowledged == 0
                    following = (await waiting(service)).pending[0]
                    assert following.delivery.message.message_id == "two"
                    stop.set()
                assert driver.result().state == "stopped"
                (archived,) = await bus.receive(scope, "failed", "reviewers", "reviewer")
                assert archived.message.payload["ref"] == item.ref.to_dict()
                assert len(effects) == 1
        await bus.aclose()

    asyncio.run(asyncio.wait_for(exercise(), 30))


def test_dead_letter_options_are_validated_before_receiving(tmp_path):
    async def exercise():
        graph, nodes, _ = fixture()
        bus = r.InMemoryMessageBus()
        with (
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
            r.SQLiteOutbox(tmp_path / "outbox.sqlite") as outbox,
        ):
            async with open_host(tmp_path / "runs.sqlite", nodes) as host:
                fixed = route(bus, inbox, host, graph)
                with pytest.raises(ValidationError, match="topic and Outbox"):
                    r.WorkflowConsumerService(fixed, "worker", dead_letter_topic="failed")
                with pytest.raises(ValidationError, match="differ"):
                    r.WorkflowConsumerService(
                        fixed, "worker", dead_letter_topic="records", dead_letter_outbox=outbox
                    )
                with pytest.raises(ValidationError, match="Outbox"):
                    r.WorkflowConsumerService(
                        fixed, "worker", dead_letter_topic="failed", dead_letter_outbox=object()
                    )
        await bus.aclose()

    asyncio.run(exercise())
