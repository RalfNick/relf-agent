import asyncio
import os
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError

from . import test_redis_memory_adapter as redis_test_helpers
from .test_record_stream import approved, pending_count

redis_service = redis_test_helpers.redis_service


@pytest.mark.parametrize("decode", [False, True])
def test_redis_bounded_receive_is_atomic_across_consumers(redis_service, decode):
    from redis.asyncio import Redis

    async def run():
        async with Redis.from_url(redis_service, decode_responses=decode) as client:
            bus = r.RedisStreamsBus(client, backend_id="redis", prefix="bounded")
            scope = r.Scope()
            await bus.ensure_group(scope, "records", "group")
            for n in range(8):
                await bus.publish(scope, r.MessageEnvelope(f"record-{n}", "records", {"n": n}))
            batches = await asyncio.gather(
                *(
                    bus.receive_bounded(scope, "records", "group", f"c-{i}", limit=2, max_pending=3)
                    for i in range(6)
                )
            )
            deliveries = [message for batch in batches for message in batch]
            assert len(deliveries) == len({row.broker_id for row in deliveries}) == 3
            assert await bus.receive_bounded(scope, "records", "group", "last", max_pending=3) == []
            assert await bus.ack(scope, "records", "group", deliveries[0]) == 1
            assert (
                len(
                    await bus.receive_bounded(
                        scope, "records", "group", "last", limit=4, max_pending=3
                    )
                )
                == 1
            )

    asyncio.run(run())


def fixture(*, effect="read_only", lose_reply=False):
    effects = []

    class RecordWriter:
        identity = {"kind": "workflow-delivery-fixture", "version": "1"}

        async def execute(self, input, config, context):
            effects.append((input, context.effect_key))
            if lose_reply:
                raise RuntimeError("lost business reply")
            return {"record_id": input["id"]}

    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec("writer", "Record received input", effect, requires_approval=True),
        RecordWriter(),
    )
    graph = r.GraphWorkflowSpec(
        "record-command", [r.GraphNode("writer", executor="writer")], output=r.ValueRef("writer")
    )
    return graph, nodes, effects


def test_local_consumer_reconnects_original_before_ack_and_releases_capacity(tmp_path):
    async def run():
        graph, nodes, effects = fixture(effect="idempotent_write")
        scope, bus = r.Scope(), r.InMemoryMessageBus()
        await bus.ensure_group(scope, "records", "group")
        for message in (
            r.MessageEnvelope("order-a", "records", {"n": 1}),
            r.MessageEnvelope("order-b", "records", {"n": 2}),
            r.MessageEnvelope("order-c", "records", {"n": 3}),
        ):
            await bus.publish(scope, message)

        def open_host(db_name="runs.sqlite"):
            return r.Runtime(
                r.LocalEngine(
                    r.SQLiteStore(tmp_path / db_name),
                    providers={},
                    tools=r.ToolRegistry(),
                    workflow_executors=nodes,
                ),
                owned=True,
            )

        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with open_host() as host:
                worker = r.WorkflowMessageConsumer(
                    bus, inbox, host.create_agent(graph), topic="records", group="group", budget=1
                )
                (started,) = await worker.poll("consumer-a", wait_timeout=3)
                ref = started.ref
                assert started.snapshot.state == "waiting_approval" and not started.acknowledged
                assert await worker.poll("other", wait_timeout=0) == []
                assert not effects
            async with open_host("incorrect.sqlite") as changed:
                wrong = r.WorkflowMessageConsumer(
                    bus,
                    inbox,
                    changed.create_agent(graph),
                    topic="records",
                    group="group",
                    budget=1,
                )
                with pytest.raises(IdempotencyConflict):
                    await wrong.consume(started.delivery)
            async with open_host() as host:
                worker = r.WorkflowMessageConsumer(
                    bus, inbox, host.create_agent(graph), topic="records", group="group", budget=1
                )
                (waiting,) = await worker.poll("replacement", min_idle_ms=0, wait_timeout=3)
                assert waiting.ref == ref and not waiting.acknowledged
                run = await host.aattach(ref)
                (review,) = await pending_count(run, 1, state="waiting_approval")
                await approved(host, review)
                assert (
                    await run.wait(wait_timeout=3, terminal_only=True)
                ).snapshot.state == "succeeded"
                stale = await worker.consume(started.delivery, wait_timeout=3)
                assert stale.snapshot.state == "succeeded" and not stale.acknowledged
                done = await worker.consume(waiting.delivery, wait_timeout=3)
                assert done.snapshot.state == "succeeded" and done.acknowledged
                (following,) = await worker.poll("replacement", wait_timeout=3)
                assert following.delivery.message.message_id == "order-b" and following.ref != ref
                cancelled = await host.aattach(following.ref)
                await cancelled.cancel(command_id="cancel-following")
                assert (
                    await cancelled.wait(wait_timeout=3, terminal_only=True)
                ).snapshot.state == "cancelled"
                blocked = await worker.consume(following.delivery, wait_timeout=3)
                assert blocked.snapshot.state == "cancelled" and not blocked.acknowledged
                assert await worker.poll("replacement") == []
            assert len(effects) == 1 and effects[0][0] == {"id": "order-a", "value": {"n": 1}}
        await bus.aclose()

    asyncio.run(asyncio.wait_for(run(), 25))


async def wait_for_dead_letter_ready(run, state):
    # Rejection or cancellation can commit while the paused driver is exiting.
    # Observe quiescence before the one publication attempt, without retrying it.
    async with asyncio.timeout(3):
        result = await run.wait(wait_timeout=3, terminal_only=True)
        assert result.snapshot.state == state
        while not (await run.diagnostics()).workflow["quiescent"]:  # noqa: ASYNC110
            await asyncio.sleep(0.01)


def test_dead_letter_waits_for_quiescence(monkeypatch):
    from types import SimpleNamespace

    calls = []
    quiescence = iter((False, True))

    class Run:
        async def wait(self, *, wait_timeout, terminal_only):
            assert terminal_only
            calls.append("wait")
            return SimpleNamespace(snapshot=SimpleNamespace(state="failed"))

        async def diagnostics(self):
            quiescent = next(quiescence)
            calls.append(quiescent)
            return SimpleNamespace(workflow={"quiescent": quiescent})

    async def sleep(_delay):
        calls.append("sleep")

    monkeypatch.setattr(asyncio, "sleep", sleep)
    asyncio.run(wait_for_dead_letter_ready(Run(), "failed"))
    assert calls == ["wait", False, "sleep", True]


@pytest.mark.parametrize("failure", ["publish_reply", "outbox_commit"])
def test_dead_letter_recovers_publication_before_ack(tmp_path, failure):
    class InterruptedBus(r.InMemoryMessageBus):
        lost = failure == "publish_reply"
        publications = 0

        async def publish(self, scope, message):
            broker_id = await super().publish(scope, message)
            if message.topic == "failed":
                self.publications += 1
                if self.lost:
                    self.lost = False
                    raise r.MessageBusError("interrupted publication")
            return broker_id

    class InterruptedOutbox(r.SQLiteOutbox):
        lost = failure == "outbox_commit"

        def _complete(self, scope, message, result):
            if self.lost:
                self.lost = False
                raise r.HandoffError("interrupted publication")
            super()._complete(scope, message, result)

    terminal = "cancelled" if failure == "publish_reply" else "failed"

    async def run():
        graph, nodes, effects = fixture()
        bus, scope = InterruptedBus(), r.Scope()
        await bus.ensure_group(scope, "records", "group")
        await bus.ensure_group(scope, "failed", "reviewers")
        original = r.MessageEnvelope("original", "records", {"amount": 10})
        await bus.publish(scope, original)
        await bus.publish(scope, r.MessageEnvelope("following", "records", {"amount": 20}))

        def host():
            return r.Runtime(
                r.LocalEngine(
                    r.SQLiteStore(tmp_path / "runs.sqlite"),
                    providers={},
                    tools=r.ToolRegistry(),
                    workflow_executors=nodes,
                ),
                owned=True,
            )

        def consumer(runtime, inbox):
            return r.WorkflowMessageConsumer(
                bus, inbox, runtime.create_agent(graph), topic="records", group="group", budget=1
            )

        inbox_path, outbox_path = tmp_path / "inbox.sqlite", tmp_path / "outbox.sqlite"
        with r.SQLiteInbox(inbox_path) as inbox, InterruptedOutbox(outbox_path) as outbox:
            unrelated = r.MessageEnvelope("unrelated", "other", {})
            outbox.enqueue(scope, unrelated)
            async with host() as runtime:
                first = consumer(runtime, inbox)
                (delivery,) = await bus.receive_bounded(
                    scope, "records", "group", "first", max_pending=1
                )
                with pytest.raises(ValidationError, match="original Run"):
                    await first.dead_letter(delivery, outbox=outbox, topic="failed")
                assert inbox.pending(scope) == []
                started = await first.consume(delivery, wait_timeout=3)
                assert started.snapshot.state == "waiting_approval"
                with pytest.raises(ValidationError, match="settled failed or cancelled"):
                    await first.dead_letter(delivery, outbox=outbox, topic="failed")
                assert outbox.pending(scope) == [unrelated]
                handle = await runtime.aattach(started.ref)
                if terminal == "cancelled":
                    await handle.cancel(command_id="cancel-original")
                else:
                    (review,) = await pending_count(handle, 1, state="waiting_approval")
                    await handle.approve(
                        review["action_id"],
                        review["digest"],
                        command_id="reject-original",
                        approved=False,
                    )
                await wait_for_dead_letter_ready(handle, terminal)

                with pytest.raises(
                    (r.MessageBusError, r.HandoffError), match="interrupted publication"
                ):
                    await first.dead_letter(delivery, outbox=outbox, topic="failed")
                assert (
                    await bus.receive_bounded(scope, "records", "group", "other", max_pending=1)
                    == []
                )
                pending_unrelated, incomplete = outbox.pending(scope)
                assert pending_unrelated == unrelated
                target = r.WorkflowMessageConsumer(
                    bus, inbox, runtime.create_agent(graph), topic="retry", group="retriers"
                )
                with pytest.raises(ValidationError, match="durably published"):
                    await first.redrive(incomplete, outbox=outbox, target=target)
                assert inbox.pending(scope) == []
        with r.SQLiteInbox(inbox_path) as inbox, r.SQLiteOutbox(outbox_path) as outbox:
            async with host() as runtime:
                replacement = consumer(runtime, inbox)
                (claimed,) = await bus.claim(
                    scope, "records", "group", "replacement", min_idle_ms=0
                )
                with pytest.raises(IdempotencyConflict):
                    await replacement.dead_letter(claimed, outbox=outbox, topic="different")
                stale = await replacement.dead_letter(delivery, outbox=outbox, topic="failed")
                assert not stale.acknowledged
                moved = await replacement.dead_letter(claimed, outbox=outbox, topic="failed")
                assert moved.ref == started.ref and moved.snapshot.state == terminal
                assert moved.acknowledged and moved.broker_id == stale.broker_id
                repeated = await replacement.dead_letter(claimed, outbox=outbox, topic="failed")
                assert not repeated.acknowledged and repeated.message == moved.message
                assert bus.publications == 2
                assert outbox.pending(scope) == [unrelated]
                (review,) = await bus.receive(scope, "failed", "reviewers", "operator", limit=2)
                assert review.broker_id == moved.broker_id
                assert review.message.payload == {
                    "kind": "workflow-dead-letter-v1",
                    "original": original.to_dict(),
                    "source_group": "group",
                    "ref": started.ref.to_dict(),
                    "state": terminal,
                }
                (following,) = await replacement.poll("replacement", wait_timeout=3)
                assert following.delivery.message.message_id == "following"
        assert not effects
        await bus.aclose()

    asyncio.run(asyncio.wait_for(run(), 25))


@pytest.mark.parametrize("fail_again", [False, True])
def test_redrive_after_lost_publish_uses_new_run_and_original_business_id(tmp_path, fail_again):
    class LostReplayReply(r.InMemoryMessageBus):
        lost = False

        async def publish(self, scope, message):
            identity = await super().publish(scope, message)
            if message.topic == "retry" and not self.lost:
                self.lost = True
                raise r.MessageBusError("lost redrive publication")
            return identity

    async def run():
        graph, nodes, effects = fixture(effect="idempotent_write")
        bus, scope = LostReplayReply(), r.Scope()
        await bus.ensure_group(scope, "records", "originals")
        await bus.ensure_group(scope, "retry", "redrives")
        original = r.MessageEnvelope("order-1", "records", {"amount": 10})
        await bus.publish(scope, original)

        def host():
            return r.Runtime(
                r.LocalEngine(
                    r.SQLiteStore(tmp_path / "runs.sqlite"),
                    providers={},
                    tools=r.ToolRegistry(),
                    workflow_executors=nodes,
                ),
                owned=True,
            )

        def consumer(runtime, inbox, topic, group):
            return r.WorkflowMessageConsumer(
                bus, inbox, runtime.create_agent(graph), topic=topic, group=group, budget=1
            )

        inbox_path, outbox_path = tmp_path / "inbox.sqlite", tmp_path / "outbox.sqlite"
        with r.SQLiteInbox(inbox_path) as inbox, r.SQLiteOutbox(outbox_path) as outbox:
            async with host() as runtime:
                source = consumer(runtime, inbox, "records", "originals")
                replay = consumer(runtime, inbox, "retry", "redrives")
                (initial,) = await source.poll("first", wait_timeout=3)
                (review,) = await pending_count(
                    await runtime.aattach(initial.ref), 1, state="waiting_approval"
                )
                action = await runtime.aattach(r.RunRef.from_dict(review["ref"]))
                await action.approve(
                    review["action_id"], review["digest"], command_id="reject", approved=False
                )
                assert (
                    await action.wait(wait_timeout=3, terminal_only=True)
                ).snapshot.state == "failed"
                original_run = await runtime.aattach(initial.ref)
                await wait_for_dead_letter_ready(original_run, "failed")
                archived = await source.dead_letter(initial.delivery, outbox=outbox, topic="failed")
                tampered = archived.message.payload
                tampered["original"]["payload"]["amount"] = 9000
                forged = r.MessageEnvelope(archived.message.message_id, "failed", tampered)
                with pytest.raises(IdempotencyConflict):
                    await source.redrive(forged, outbox=outbox, target=replay)
                assert inbox.pending(scope) == []
                assert await replay.poll("first") == []
                with pytest.raises(r.MessageBusError, match="lost redrive publication"):
                    await source.redrive(archived.message, outbox=outbox, target=replay)
                (queued,) = outbox.pending(scope)
                (first_replay,) = await replay.poll("first", wait_timeout=3)
                forged = replace(
                    first_replay.delivery,
                    message=r.MessageEnvelope(queued.message_id, queued.topic, {"amount": 9000}),
                )
                with pytest.raises(IdempotencyConflict, match="admitted route or payload"):
                    await replay.consume(forged)
                with pytest.raises(ValidationError, match="durable admission"):
                    await replay.consume(
                        replace(
                            forged,
                            message=r.MessageEnvelope(
                                "workflow-redrive:unregistered", queued.topic, original.payload
                            ),
                        )
                    )
                assert inbox.pending(scope) == [] and not effects

        with r.SQLiteInbox(inbox_path) as inbox, r.SQLiteOutbox(outbox_path) as outbox:
            async with host() as runtime:
                source = consumer(runtime, inbox, "records", "originals")
                replay = consumer(runtime, inbox, "retry", "redrives")
                wrong = consumer(runtime, inbox, "other", "redrives")
                with pytest.raises(IdempotencyConflict):
                    await source.redrive(archived.message, outbox=outbox, target=wrong)
                sent = await source.redrive(archived.message, outbox=outbox, target=replay)
                assert sent.original_ref == initial.ref and sent.message == queued
                assert sent == await source.redrive(archived.message, outbox=outbox, target=replay)
                (reattached,) = await replay.poll("replacement", min_idle_ms=0, wait_timeout=3)
                assert reattached.ref == first_replay.ref and reattached.ref != initial.ref
                assert reattached.delivery.broker_id == sent.broker_id
                run = await runtime.aattach(reattached.ref)
                if fail_again:
                    await run.cancel(command_id="cancel-redrive")
                    await wait_for_dead_letter_ready(run, "cancelled")
                    follow_up = await replay.dead_letter(
                        reattached.delivery, outbox=outbox, topic="failed"
                    )
                    restarted = await replay.redrive(
                        follow_up.message, outbox=outbox, target=replay
                    )
                    assert restarted.original_ref == reattached.ref
                    assert restarted.message.message_id != sent.message.message_id
                    (another,) = await replay.poll("replacement", wait_timeout=3)
                    assert another.ref not in (initial.ref, reattached.ref)
                    reattached = another
                    run = await runtime.aattach(another.ref)
                (review,) = await pending_count(run, 1, state="waiting_approval")
                await approved(runtime, review)
                assert (
                    await run.wait(wait_timeout=3, terminal_only=True)
                ).snapshot.state == "succeeded"
                assert (await replay.consume(reattached.delivery)).acknowledged
                assert await replay.poll("replacement", min_idle_ms=0) == []
                assert (await (await runtime.aattach(initial.ref)).status()).state == "failed"
        assert [entry[0] for entry in effects] == [{"id": "order-1", "value": {"amount": 10}}]
        await bus.aclose()

    asyncio.run(asyncio.wait_for(run(), 25))


def test_cancelled_delivery_keeps_capacity_until_original_unknown_write_is_reconciled(tmp_path):
    async def run():
        graph, nodes, effects = fixture(effect="unqueryable_write", lose_reply=True)
        bus, scope = r.InMemoryMessageBus(), r.Scope()
        await bus.ensure_group(scope, "records", "group")
        await bus.publish(scope, r.MessageEnvelope("original", "records", {"amount": 10}))
        await bus.publish(scope, r.MessageEnvelope("following", "records", {"amount": 20}))
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            providers={},
            tools=r.ToolRegistry(),
            workflow_executors=nodes,
        )
        with (
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
            r.SQLiteOutbox(tmp_path / "outbox.sqlite") as outbox,
        ):
            async with r.Runtime(engine, owned=True) as host:
                consumer = r.WorkflowMessageConsumer(
                    bus, inbox, host.create_agent(graph), topic="records", group="group", budget=1
                )
                (original,) = await consumer.poll("worker", wait_timeout=3)
                run = await host.aattach(original.ref)
                (review,) = await pending_count(run, 1, state="waiting_approval")
                await approved(host, review)
                (proof,) = await pending_count(run, 1, state="waiting_reconciliation")
                await run.cancel(command_id="cancel-unknown")
                assert (
                    await run.wait(wait_timeout=3, terminal_only=True)
                ).snapshot.state == "cancelled"
                assert (await run.diagnostics()).budget["held"] == 1
                with pytest.raises(ValidationError, match="settled failed or cancelled"):
                    await consumer.dead_letter(original.delivery, outbox=outbox, topic="failed")
                assert outbox.pending(scope) == []
                assert (
                    await bus.receive_bounded(scope, "records", "group", "other", max_pending=1)
                    == []
                )
                await run.reconcile(
                    proof["action_id"], {"record_id": "original"}, command_id="confirm-write"
                )
                moved = await consumer.dead_letter(original.delivery, outbox=outbox, topic="failed")
                assert moved.acknowledged and moved.ref == original.ref
                (following,) = await consumer.poll("worker", wait_timeout=3)
                assert following.delivery.message.message_id == "following"
        assert len(effects) == 1
        await bus.aclose()

    asyncio.run(asyncio.wait_for(run(), 25))


def test_restart_after_lost_inbox_write_recovers_submission_receipt(tmp_path):
    async def run():
        graph, nodes, effects = fixture()
        scope, bus = r.Scope(), r.InMemoryMessageBus()
        await bus.ensure_group(scope, "records", "group")
        await bus.publish(scope, r.MessageEnvelope("record", "records", {"n": 1}))
        lost = []

        class LostInboxWrite(r.SQLiteInbox):
            def complete(self, scope, message, result):
                lost.append(r.RunRef.from_dict(result["ref"]))
                raise r.HandoffError("simulated before Inbox completion")

        def host():
            return r.Runtime(
                r.LocalEngine(
                    r.SQLiteStore(tmp_path / "runs.sqlite"),
                    providers={},
                    tools=r.ToolRegistry(),
                    workflow_executors=nodes,
                ),
                owned=True,
            )

        inbox_path = tmp_path / "inbox.sqlite"
        try:
            with LostInboxWrite(inbox_path) as broken:
                async with host() as runtime:
                    consumer = r.WorkflowMessageConsumer(
                        bus,
                        broken,
                        runtime.create_agent(graph),
                        topic="records",
                        group="group",
                        budget=1,
                    )
                    with pytest.raises(r.HandoffError, match="before Inbox completion"):
                        await consumer.poll("original", wait_timeout=3)
                    assert len(broken.pending(scope)) == 1 and len(lost) == 1
            with r.SQLiteInbox(inbox_path) as recovered:
                async with host() as runtime:
                    consumer = r.WorkflowMessageConsumer(
                        bus,
                        recovered,
                        runtime.create_agent(graph),
                        topic="records",
                        group="group",
                        budget=1,
                    )
                    (result,) = await consumer.poll("replacement", min_idle_ms=0, wait_timeout=3)
                    assert result.ref == lost[0] and result.snapshot.state == "waiting_approval"
                    assert not result.acknowledged and not effects
                    assert recovered.pending(scope) == []
        finally:
            await bus.aclose()

    asyncio.run(asyncio.wait_for(run(), 15))


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_POSTGRES_DSN") or not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"),
    reason="requires actual PostgreSQL and Temporal",
)
def test_real_redis_consumer_resumes_temporal_write_and_repairs_lost_ack(redis_service):
    from redis.asyncio import Redis
    from temporalio.client import Client

    class InterruptedRedis(r.RedisStreamsBus):
        def __init__(self, client):
            super().__init__(client, backend_id="test", prefix="consume-real")
            self.lose_ack = True
            self.lose_dead_letter = True
            self.lose_redrive = True

        async def publish(self, scope, message):
            result = await super().publish(scope, message)
            if self.lose_dead_letter and message.topic == "failed":
                self.lose_dead_letter = False
                raise r.MessageBusError("simulated lost dead-letter response")
            if self.lose_redrive and message.topic == "retry":
                self.lose_redrive = False
                raise r.MessageBusError("simulated lost redrive response")
            return result

        async def ack(self, scope, topic, group, delivery):
            result = await super().ack(scope, topic, group, delivery)
            if self.lose_ack and result == 1:
                self.lose_ack = False
                raise r.MessageBusError("simulated lost acknowledgement response")
            return result

    async def run():
        scope = r.Scope("consumer-test", uuid.uuid4().hex)
        queue = "consumer-" + scope.principal
        projection = "consumer-" + scope.principal
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]

        @asynccontextmanager
        async def assembly(*, create):
            async with (
                await r.PostgresRecordSink.connect(
                    dsn, backend_id="records", projection=projection
                ) as sink,
                await r.PostgresEffectJournal.connect(dsn, backend_id="journal") as journal,
                await r.PostgresInbox.connect(dsn, backend_id="deliveries") as inbox,
                await r.PostgresOutbox.connect(dsn, backend_id="outgoing") as outbox,
            ):
                await sink.initialize(create=create)
                await journal.initialize()
                await inbox.initialize()
                await outbox.initialize()
                nodes = r.NodeExecutorRegistry()
                nodes.register(
                    r.NodeExecutorSpec(
                        "writer",
                        "Store confirmed records",
                        "queryable_write",
                        requires_approval=True,
                    ),
                    sink,
                )
                worker = r.TemporalRuntime(
                    providers={}, tools=r.ToolRegistry(), workflow_executors=nodes, journal=journal
                )
                yield worker, inbox, sink, outbox

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        graph = r.GraphWorkflowSpec(
            "record", [r.GraphNode("writer", executor="writer")], output=r.ValueRef("writer")
        )
        engine = None
        try:
            async with Redis.from_url(redis_service) as redis:
                bus = InterruptedRedis(redis)
                await bus.ensure_group(scope, "records", "group")
                await bus.ensure_group(scope, "failed", "reviewers")
                await bus.ensure_group(scope, "retry", "retry-workers")
                await bus.publish(scope, r.MessageEnvelope("original", "records", {"amount": 10}))
                await bus.publish(scope, r.MessageEnvelope("following", "records", {"amount": 20}))
                async with assembly(create=True) as (worker, inbox, _, _):
                    engine = r.TemporalEngine(
                        client,
                        task_queue=queue,
                        scope=scope,
                        release=worker.orchestration_release,
                        activity_timeout=15,
                    )
                    async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                        async with r.Runtime.from_temporal(engine) as host:
                            consumer = r.WorkflowMessageConsumer(
                                bus,
                                inbox,
                                host.create_agent(graph),
                                topic="records",
                                group="group",
                                budget=1,
                            )
                            (original,) = await consumer.poll("first", wait_timeout=15)
                            assert (
                                original.snapshot.state == "waiting_approval"
                                and not original.acknowledged
                            )
                            assert await consumer.poll("other") == []
                async with assembly(create=False) as (replacement, inbox, sink, outbox):
                    assert replacement.orchestration_release == engine.release
                    async with r.build_temporal_worker(
                        client, task_queue=queue, runtime=replacement
                    ):
                        async with r.Runtime.from_temporal(engine) as host:
                            consumer = r.WorkflowMessageConsumer(
                                bus,
                                inbox,
                                host.create_agent(graph),
                                topic="records",
                                group="group",
                                budget=1,
                            )
                            (claimed,) = await consumer.poll(
                                "replacement", min_idle_ms=0, wait_timeout=15
                            )
                            assert (
                                claimed.ref == original.ref
                                and claimed.snapshot.state == "waiting_approval"
                            )
                            run = await host.aattach(claimed.ref)
                            (review,) = await pending_count(run, 1, state="waiting_approval")
                            await approved(host, review)
                            assert (
                                await run.wait(wait_timeout=25, terminal_only=True)
                            ).snapshot.state == "succeeded"
                            with pytest.raises(r.MessageBusError, match="lost acknowledgement"):
                                await consumer.consume(claimed.delivery, wait_timeout=5)
                            confirmed = await consumer.consume(claimed.delivery, wait_timeout=5)
                            assert (
                                confirmed.ref == original.ref
                                and confirmed.snapshot.state == "succeeded"
                            )
                            assert not confirmed.acknowledged
                            (following,) = await consumer.poll("replacement", wait_timeout=15)
                            assert (
                                following.delivery.message.message_id == "following"
                                and following.ref != original.ref
                            )
                            with pytest.raises(
                                ValidationError, match="settled failed or cancelled"
                            ):
                                await consumer.dead_letter(
                                    claimed.delivery, outbox=outbox, topic="failed"
                                )
                            cancelled = await host.aattach(following.ref)
                            await cancelled.cancel(command_id="cancel-following")
                            assert (
                                await cancelled.wait(wait_timeout=25, terminal_only=True)
                            ).snapshot.state == "cancelled"
                            async with asyncio.timeout(15):
                                while True:
                                    details = await cancelled.diagnostics()
                                    if details.workflow["quiescent"]:
                                        break
                                    await asyncio.sleep(0.05)
                            with pytest.raises(
                                r.MessageBusError, match="lost dead-letter response"
                            ):
                                await consumer.dead_letter(
                                    following.delivery, outbox=outbox, topic="failed"
                                )
                            (queued,) = await outbox.pending(scope)
                            assert await outbox.result(scope, queued.message_id) is None
                            assert (
                                await bus.receive_bounded(
                                    scope, "records", "group", "other", max_pending=1
                                )
                                == []
                            )
                            rows = await sink.connection.execute(
                                "SELECT record_id,value_json FROM ralf_stream_records WHERE projection=%s",
                                (projection,),
                            )
                            assert await rows.fetchall() == [("original", '{"amount":10}')]
                            for run_id in (original.ref.run_id, review["ref"]["run_id"]):
                                history = await client.get_workflow_handle(run_id).fetch_history()
                                await r.replay_temporal_history(history, namespace=client.namespace)
                async with assembly(create=False) as (third, inbox, sink, outbox):
                    async with r.build_temporal_worker(client, task_queue=queue, runtime=third):
                        async with r.Runtime.from_temporal(engine) as host:
                            consumer = r.WorkflowMessageConsumer(
                                bus,
                                inbox,
                                host.create_agent(graph),
                                topic="records",
                                group="group",
                                budget=1,
                            )
                            (claimed,) = await bus.claim(
                                scope, "records", "group", "third", min_idle_ms=0
                            )
                            moved = await consumer.dead_letter(
                                claimed, outbox=outbox, topic="failed"
                            )
                            assert moved.acknowledged and moved.ref == following.ref
                            assert await outbox.result(scope, queued.message_id) == {
                                "broker_id": moved.broker_id,
                            }
                            (failed,) = await bus.receive(
                                scope, "failed", "reviewers", "review", limit=2
                            )
                            assert failed.message == moved.message == queued
                            await bus.publish(scope, r.MessageEnvelope("last", "records", {}))
                            (last,) = await bus.receive_bounded(
                                scope, "records", "group", "third", max_pending=1
                            )
                            assert last.message.message_id == "last"
                            history = await client.get_workflow_handle(
                                following.ref.run_id
                            ).fetch_history()
                            await r.replay_temporal_history(history, namespace=client.namespace)
                            target = r.WorkflowMessageConsumer(
                                bus,
                                inbox,
                                host.create_agent(graph),
                                topic="retry",
                                group="retry-workers",
                                budget=1,
                            )
                            with pytest.raises(r.MessageBusError, match="lost redrive response"):
                                await consumer.redrive(failed.message, outbox=outbox, target=target)
                            (pending_replay,) = await outbox.pending(scope)
                async with assembly(create=False) as (fourth, inbox, sink, outbox):
                    async with r.build_temporal_worker(client, task_queue=queue, runtime=fourth):
                        async with r.Runtime.from_temporal(engine) as host:
                            source = r.WorkflowMessageConsumer(
                                bus,
                                inbox,
                                host.create_agent(graph),
                                topic="records",
                                group="group",
                                budget=1,
                            )
                            target = r.WorkflowMessageConsumer(
                                bus,
                                inbox,
                                host.create_agent(graph),
                                topic="retry",
                                group="retry-workers",
                                budget=1,
                            )
                            duplicate, sent = await asyncio.gather(
                                *(
                                    source.redrive(failed.message, outbox=outbox, target=target)
                                    for _ in range(2)
                                )
                            )
                            assert duplicate == sent and sent.message == pending_replay
                            assert sent.original_ref == following.ref
                            (new,) = await target.poll("fourth", wait_timeout=15)
                            assert (
                                new.ref != following.ref
                                and new.delivery.broker_id == sent.broker_id
                            )
                            run = await host.aattach(new.ref)
                            (review,) = await pending_count(run, 1, state="waiting_approval")
                            await approved(host, review)
                            assert (
                                await run.wait(wait_timeout=20, terminal_only=True)
                            ).snapshot.state == "succeeded"
                            assert (await target.consume(new.delivery, wait_timeout=5)).acknowledged
                            assert await target.poll("fourth", min_idle_ms=0) == []
                            rows = await sink.connection.execute(
                                "SELECT record_id,value_json FROM ralf_stream_records WHERE projection=%s ORDER BY record_id",
                                (projection,),
                            )
                            assert await rows.fetchall() == [
                                ("following", '{"amount":20}'),
                                ("original", '{"amount":10}'),
                            ]
                            for run_id in (new.ref.run_id, review["ref"]["run_id"]):
                                history = await client.get_workflow_handle(run_id).fetch_history()
                                await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            if engine is not None:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 100))
