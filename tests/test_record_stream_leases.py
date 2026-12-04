import asyncio
import json
import os
import sys
import uuid

import pytest

import relf_agent as r

from .test_record_stream import approved, fixture, pending_count
from .test_record_stream_scheduler import until_state


def test_lease_loss_after_cursor_reservation_blocks_new_run_admission(tmp_path):
    async def run():
        source, sink = [], []
        definition, resources = fixture(source, sink, page_size=1, max_pages=1)

        class Lease:
            blocked = False
            token = None

            async def acquire(self, scope, key, token, *, lease_seconds):
                if self.blocked:
                    return False
                self.token = token
                return True

            async def renew(self, scope, key, token, *, lease_seconds):
                return await self.is_current(scope, key, token)

            async def is_current(self, scope, key, token):
                return token == self.token and not self.blocked

            async def release(self, scope, key, token):
                return await self.is_current(scope, key, token)

        lease = Lease()

        class CutOff(r.SQLiteInbox):
            def complete(self, scope, message, result):
                super().complete(scope, message, result)
                if message.message_id.startswith("record-stream-cursor:"):
                    lease.blocked = True

        with CutOff(tmp_path / "lease-inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "lease-runs.sqlite"), **resources),
                owned=True,
            ) as runtime:
                chain = r.RecordStreamContinuation(
                    runtime.create_agent(definition), inbox, series_id="orders", budget=3
                )
                scheduler = r.RecordStreamScheduler(
                    {"orders": chain},
                    lease_store=lease,
                    lease_seconds=1,
                    operation_seconds=0.25,
                    poll_interval=0.02,
                )
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as group:
                    group.create_task(scheduler.run(stop_event=stop))
                    async with asyncio.timeout(5):
                        while not lease.blocked:  # noqa: ASYNC110
                            await asyncio.sleep(0.01)
                    await until_state(scheduler, "orders", "waiting_lease")
                    assert (await chain.position()).ref is None and not source and not sink
                    (intent,) = inbox.pending(runtime.scope)
                    assert intent.message_id.startswith("record-stream-batch:")
                    stop.set()

    asyncio.run(asyncio.wait_for(run(), 15))


@pytest.mark.skipif(not os.getenv("RALF_TEST_POSTGRES_DSN"), reason="requires actual PostgreSQL")
def test_postgres_record_stream_lease_uses_expiry_and_fences_old_tokens():
    async def run():
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        scope = r.Scope("stream-lease", uuid.uuid4().hex)
        key, first, second = uuid.uuid4().hex * 2, uuid.uuid4().hex, uuid.uuid4().hex
        async with (
            await r.PostgresRecordStreamLeaseStore.connect(dsn) as a,
            await r.PostgresRecordStreamLeaseStore.connect(dsn) as b,
        ):
            await a.initialize()
            await b.initialize(create=False)
            outcomes = await asyncio.gather(
                a.acquire(scope, key, first, lease_seconds=2),
                b.acquire(scope, key, second, lease_seconds=2),
            )
            assert sum(outcomes) == 1
            holder, other = (a, b) if outcomes[0] else (b, a)
            owned, next_token = (first, second) if outcomes[0] else (second, first)
            assert await holder.renew(scope, key, owned, lease_seconds=1)
            assert not await other.release(scope, key, next_token)
            assert await holder.is_current(scope, key, owned)
            async with asyncio.timeout(5):
                while not await other.acquire(scope, key, next_token, lease_seconds=2):  # noqa: ASYNC110
                    await asyncio.sleep(0.05)
            assert not await holder.renew(scope, key, owned, lease_seconds=1)
            assert not await holder.release(scope, key, owned)
            assert await other.is_current(scope, key, next_token)
            assert await other.release(scope, key, next_token)
            assert not await other.is_current(scope, key, next_token)

    asyncio.run(asyncio.wait_for(run(), 15))


@pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)
def test_replacement_catalog_recovers_after_owner_dies_before_batch_receipt(tmp_path):
    from temporalio.client import Client

    async def run():
        reads, writes = [], []
        definition, resources = fixture(reads, writes, page_size=1, max_pages=1)
        scope = r.Scope("stream-lease-process", uuid.uuid4().hex)
        queue = "stream-lease-" + scope.principal
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        worker = r.TemporalRuntime(**resources)
        engine = r.TemporalEngine(
            client, task_queue=queue, scope=scope, release=worker.orchestration_release
        )
        stop = asyncio.Event()
        try:
            async with (
                await r.PostgresInbox.connect(dsn, backend_id="lease-process-inbox") as inbox,
                await r.PostgresRecordStreamLeaseStore.connect(dsn) as leases,
                r.build_temporal_worker(client, task_queue=queue, runtime=worker),
                r.Runtime.from_temporal(engine) as host,
            ):
                await inbox.initialize()
                await leases.initialize()
                owner = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-m",
                    "tests.record_stream_lease_crash_worker",
                    scope.principal,
                    queue,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                try:
                    line = await asyncio.wait_for(owner.stdout.readline(), 20)
                    assert line, (await owner.stderr.read()).decode()
                    intent = json.loads(line)
                    original = r.RunRef.from_dict(intent["ref"])
                    assert await inbox.result(scope, intent["message_id"]) is None
                    chain = r.RecordStreamContinuation(
                        host.create_agent(definition), inbox, series_id="orders", budget=3
                    )
                    catalog = r.InMemoryRecordStreamCatalog({"orders": chain})
                    scheduler = r.RecordStreamScheduler(
                        catalog=catalog,
                        lease_store=leases,
                        lease_seconds=12,
                        poll_interval=0.05,
                        operation_seconds=6,
                    )
                    async with asyncio.TaskGroup() as tasks:
                        task = tasks.create_task(scheduler.run(stop_event=stop))
                        standby = await until_state(scheduler, "orders", "waiting_lease")
                        assert (
                            standby.ref is None
                            and await inbox.result(scope, intent["message_id"]) is None
                        )
                        assert not await leases.acquire(
                            scope, chain._series, uuid.uuid4().hex, lease_seconds=12
                        )
                        owner.kill()
                        assert await asyncio.wait_for(owner.wait(), 5) != 0
                        restored = await until_state(scheduler, "orders", "waiting_approval")
                        assert restored.index == 0 and restored.ref == original
                        recorded = await inbox.result(scope, intent["message_id"])
                        assert r.RunRef.from_dict(recorded["ref"]) == original

                        refs = []
                        for index in range(3):
                            async with asyncio.timeout(20):
                                while True:
                                    status = scheduler.status()["orders"]
                                    if (
                                        status.index == index
                                        and status.run_state == "waiting_approval"
                                    ):
                                        break
                                    assert status.state != "error", status
                                    await asyncio.sleep(0.05)
                            (pending,) = await pending_count(
                                await host.aattach(status.ref), 1, state="waiting_approval"
                            )
                            refs.append(status.ref)
                            await approved(host, pending)
                        assert (await until_state(scheduler, "orders", "completed")).index == 2
                        stop.set()
                    assert task.result()["orders"].state == "completed"
                    assert reads == [None, "1", "2"]
                    assert [item[0]["id"] for item in writes] == ["a", "b", "c"]
                    for index, ref in enumerate(refs):
                        history = await client.get_workflow_handle(ref.run_id).fetch_history()
                        (tmp_path / f"leased-{index}-history.json").write_text(history.to_json())
                        await r.replay_temporal_history(history, namespace=client.namespace)
                finally:
                    stop.set()
                    if owner.returncode is None:
                        owner.kill()
                    await owner.communicate()
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 120))
