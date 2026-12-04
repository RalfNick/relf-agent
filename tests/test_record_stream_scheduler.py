import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, IdempotencyConflict, ValidationError

from .test_record_stream import approved, fixture, pending_count


async def until_state(scheduler, name, desired):
    async with asyncio.timeout(15):
        while True:
            status = scheduler.status().get(name)
            if status is not None and (status.run_state == desired or status.state == desired):
                return status
            await asyncio.sleep(0.05)


async def until_retired(scheduler, name):
    async with asyncio.timeout(10):
        while name in scheduler.status():  # noqa: ASYNC110
            await asyncio.sleep(0.02)


def test_catalog_adds_and_retires_a_series_without_reissuing_its_original_batch(tmp_path):
    async def run():
        reads, calls = [], []
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1)
        with r.SQLiteInbox(tmp_path / "catalog-inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "catalog-runs.sqlite"), **resources),
                owned=True,
            ) as runtime:
                chain = r.RecordStreamContinuation(
                    runtime.create_agent(definition), inbox, series_id="orders", budget=3
                )
                catalog = r.InMemoryRecordStreamCatalog()
                initial = await catalog.snapshot()
                assert initial.revision == 0 and initial.series == {}
                with pytest.raises(ValidationError, match="one name"):
                    catalog.replace({"orders": chain, "alias": chain}, expected_revision=0)
                scheduler = r.RecordStreamScheduler(catalog=catalog, poll_interval=0.02)
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as group:
                    task = group.create_task(scheduler.run(stop_event=stop))
                    added = catalog.replace({"orders": chain}, expected_revision=initial.revision)
                    with pytest.raises(IdempotencyConflict):
                        catalog.replace({}, expected_revision=initial.revision)
                    waiting = await until_state(scheduler, "orders", "waiting_approval")
                    removed = catalog.replace({}, expected_revision=added.revision)
                    await until_retired(scheduler, "orders")
                    position = await chain.position()
                    assert (position.index, position.ref) == (0, waiting.ref)
                    original = await runtime.aattach(waiting.ref)
                    (review,) = await pending_count(original, 1, state="waiting_approval")
                    await approved(runtime, review)
                    assert (
                        await original.wait(wait_timeout=10, terminal_only=True)
                    ).snapshot.state == "succeeded"
                    assert reads == [None] and [row[0]["id"] for row in calls] == ["a"]

                    catalog.replace({"orders": chain}, expected_revision=removed.revision)
                    next_batch = await until_state(scheduler, "orders", "waiting_approval")
                    assert next_batch.index == 1 and next_batch.ref != waiting.ref
                    assert reads == [None, "1"] and [row[0]["id"] for row in calls] == ["a"]
                    stop.set()
                assert task.result()["orders"].state == "stopped"
                assert (await chain.position()).ref == next_batch.ref

    asyncio.run(asyncio.wait_for(run(), 35))


def test_catalog_retirement_drains_an_inflight_lookup_without_admitting_a_batch(tmp_path):
    async def run():
        reads, calls = [], []
        entered, release, removal_seen = asyncio.Event(), asyncio.Event(), asyncio.Event()
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1)

        class DelayedPosition(r.RecordStreamContinuation):
            async def position(self):
                entered.set()
                await release.wait()
                return await super().position()

        class ObservedCatalog(r.InMemoryRecordStreamCatalog):
            async def snapshot(self):
                current = await super().snapshot()
                if current.revision == 1:
                    removal_seen.set()
                return current

        with r.SQLiteInbox(tmp_path / "drain-inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "drain-runs.sqlite"), **resources),
                owned=True,
            ) as runtime:
                chain = DelayedPosition(
                    runtime.create_agent(definition), inbox, series_id="orders", budget=3
                )
                catalog = ObservedCatalog({"orders": chain})
                scheduler = r.RecordStreamScheduler(catalog=catalog, poll_interval=0.02)
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as group:
                    group.create_task(scheduler.run(stop_event=stop))
                    await entered.wait()
                    catalog.replace({}, expected_revision=0)
                    await removal_seen.wait()
                    assert "orders" in scheduler.status()
                    release.set()
                    await until_retired(scheduler, "orders")
                    assert (await chain.position()).ref is None
                    assert reads == calls == []
                    stop.set()

    asyncio.run(asyncio.wait_for(run(), 20))


def test_changed_same_revision_is_rejected_before_a_catalog_adopts_new_entries(tmp_path):
    async def run():
        reads, calls = [], []
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1)
        with r.SQLiteInbox(tmp_path / "ambiguous-inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "ambiguous-runs.sqlite"), **resources),
                owned=True,
            ) as runtime:
                chain = r.RecordStreamContinuation(
                    runtime.create_agent(definition), inbox, series_id="orders", budget=3
                )

                class Catalog:
                    previous = False

                    async def snapshot(self):
                        series = {"orders": chain} if self.previous else {}
                        self.previous = True
                        return r.RecordStreamCatalogSnapshot(5, series)

                scheduler = r.RecordStreamScheduler(catalog=Catalog(), poll_interval=0.01)
                with pytest.raises(DefinitionMismatch, match="revision"):
                    await scheduler.run()
                assert reads == calls == []
                assert (await chain.position()).ref is None

    asyncio.run(asyncio.wait_for(run(), 15))


@pytest.mark.parametrize("shutdown", ["signal", "cancel"])
def test_scheduler_recovers_active_batch_and_stops_without_cancelling(tmp_path, shutdown):
    async def run():
        reads, calls = [], []
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1)

        def host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources), owned=True
            )

        def series(runtime, inbox):
            return r.RecordStreamContinuation(
                runtime.create_agent(definition), inbox, series_id="orders", budget=3
            )

        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with host() as runtime:
                scheduler = r.RecordStreamScheduler(
                    {"orders": series(runtime, inbox)}, poll_interval=0.02
                )
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as group:
                    task = group.create_task(scheduler.run(stop_event=stop))
                    waiting = await until_state(scheduler, "orders", "waiting_approval")
                    original = await runtime.aattach(waiting.ref)
                    (review,) = await pending_count(original, 1, state="waiting_approval")
                    await approved(runtime, review)
                    async with asyncio.timeout(15):
                        while True:
                            waiting = scheduler.status()["orders"]
                            if waiting.index == 1 and waiting.run_state == "waiting_approval":
                                break
                            await asyncio.sleep(0.05)
                    if shutdown == "signal":
                        stop.set()
                    else:
                        task.cancel()
                if shutdown == "cancel":
                    assert task.cancelled()
                assert scheduler.status()["orders"].state == "stopped"
                original = await runtime.aattach(waiting.ref)
                approval = await pending_count(original, 1, state="waiting_approval")
                assert reads == [None, "1"]

            async with host() as runtime:
                resumed = series(runtime, inbox)
                position = await resumed.position()
                assert position.index == 1 and position.ref == waiting.ref and not position.closed

                scheduler = r.RecordStreamScheduler({"orders": resumed}, poll_interval=0.02)
                async with asyncio.TaskGroup() as group:
                    task = group.create_task(scheduler.run())
                    status = await until_state(scheduler, "orders", "waiting_approval")
                    assert status.ref == waiting.ref
                    assert (
                        await pending_count(
                            await runtime.aattach(status.ref), 1, state="waiting_approval"
                        )
                        == approval
                    )
                    await approved(runtime, approval[0])
                    async with asyncio.timeout(15):
                        while True:
                            status = scheduler.status()["orders"]
                            if status.index == 2 and status.run_state == "waiting_approval":
                                break
                            await asyncio.sleep(0.05)
                    (last,) = await pending_count(
                        await runtime.aattach(status.ref), 1, state="waiting_approval"
                    )
                    await approved(runtime, last)
                assert task.result()["orders"].state == "completed"
                assert reads == [None, "1", "2"]
                assert [item[0]["id"] for item in calls] == list("abc")
                assert (await resumed.position()).closed

                async def no_history(ref):
                    raise AssertionError("closed series must use its durable checkpoint")

                runtime.aattach = no_history
                finished = await scheduler.run()
                assert finished["orders"].state == "completed" and finished["orders"].index == 2

    asyncio.run(asyncio.wait_for(run(), 45))


def test_waiting_series_yields_slot_and_scheduler_does_not_reissue_resume(tmp_path):
    async def run():
        reads, calls = [], []
        wait, wait_resources = fixture(reads, calls, page_size=1, max_pages=1)
        fast, fast_resources = fixture([], [], page_size=1, max_pages=1, approval=False)
        with (
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
        ):
            async with (
                r.Runtime(
                    r.LocalEngine(r.SQLiteStore(tmp_path / "waiting.sqlite"), **wait_resources),
                    owned=True,
                ) as a,
                r.Runtime(
                    r.LocalEngine(r.SQLiteStore(tmp_path / "fast.sqlite"), **fast_resources),
                    owned=True,
                ) as b,
            ):
                waits = r.RecordStreamContinuation(
                    a.create_agent(wait), inbox, series_id="waiting", budget=3
                )
                finishes = r.RecordStreamContinuation(
                    b.create_agent(fast), inbox, series_id="finishes", budget=3
                )
                resumed = []
                resume = a.resume

                async def spy(ref):
                    resumed.append(ref)
                    return await resume(ref)

                a.resume = spy
                scheduler = r.RecordStreamScheduler(
                    {"waiting": waits, "finishes": finishes}, max_concurrency=1, poll_interval=0.02
                )
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as group:
                    task = group.create_task(scheduler.run(stop_event=stop))
                    status = await until_state(scheduler, "waiting", "waiting_approval")
                    assert (await until_state(scheduler, "finishes", "completed")).index == 2
                    assert resumed == [] and reads == [None] and not calls
                    pending = a._apending

                    async def blocked_query(ref):
                        await asyncio.Event().wait()

                    a._apending = blocked_query
                    try:
                        observed = await asyncio.wait_for(waits.observe(0, wait_timeout=0.02), 1)
                        assert observed.snapshot.state == "waiting_approval"
                    finally:
                        a._apending = pending
                    run = await a.aattach(status.ref)
                    await run.cancel(command_id="operator-stop")
                    assert (await until_state(scheduler, "waiting", "cancelled")).ref == status.ref
                    stop.set()
                assert task.result()["waiting"].state == "cancelled"
                assert task.result()["finishes"].state == "completed"

    asyncio.run(asyncio.wait_for(run(), 35))


def test_operation_timeout_retains_original_waiting_run(tmp_path):
    async def run():
        reads, calls = [], []
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1)

        class InterruptedObservation(r.RecordStreamContinuation):
            async def observe(self, index, *, wait_timeout=0):
                await asyncio.Event().wait()

        with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources), owned=True
            ) as host:
                agent = host.create_agent(definition)
                chain = InterruptedObservation(agent, inbox, series_id="timeout", budget=3)
                scheduler = r.RecordStreamScheduler(
                    {"orders": chain},
                    poll_interval=0.02,
                    operation_seconds=0.2,
                )
                status = (await scheduler.run())["orders"]
                assert (
                    status.state == "error" and status.error_code == "scheduler_operation_timeout"
                )
                original = await host.aattach(status.ref)
                await pending_count(original, 1, state="waiting_approval")
                resumed = r.RecordStreamContinuation(agent, inbox, series_id="timeout", budget=3)
                position = await resumed.position()
                assert position.index == 0 and position.ref == status.ref
                assert reads == [None] and not calls

    asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.parametrize("dynamic_catalog", [False, True], ids=["fixed", "catalog"])
@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS") or not os.getenv("RALF_TEST_POSTGRES_DSN"),
    reason="requires actual Temporal and PostgreSQL",
)
def test_temporal_scheduler_restarts_at_original_noninitial_batch(tmp_path, dynamic_catalog):
    from temporalio.client import Client

    async def run():
        reads, calls = [], []
        definition, resources = fixture(reads, calls, page_size=1, max_pages=1)
        scope = r.Scope("stream-scheduler", uuid.uuid4().hex)
        queue = "scheduler-" + scope.principal
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        worker = r.TemporalRuntime(**resources)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=scope,
            release=worker.orchestration_release,
            activity_timeout=15,
        )

        def schedule(runtime, inbox):
            chain = r.RecordStreamContinuation(
                runtime.create_agent(definition), inbox, series_id="orders", budget=3
            )
            if dynamic_catalog:
                catalog = r.InMemoryRecordStreamCatalog()
                return r.RecordStreamScheduler(catalog=catalog, poll_interval=0.05), catalog, chain
            return r.RecordStreamScheduler({"orders": chain}, poll_interval=0.05), None, chain

        async def waiting(scheduler, index):
            async with asyncio.timeout(25):
                while True:
                    value = scheduler.status().get("orders")
                    if (
                        value is not None
                        and value.index == index
                        and value.run_state == "waiting_approval"
                    ):
                        return value
                    assert value is None or value.state != "error", value
                    await asyncio.sleep(0.05)

        try:
            async with await r.PostgresInbox.connect(dsn, backend_id="series") as inbox:
                await inbox.initialize()
                async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                    async with r.Runtime.from_temporal(engine) as host:
                        scheduler, catalog, chain = schedule(host, inbox)
                        stop = asyncio.Event()
                        async with asyncio.TaskGroup() as tasks:
                            task = tasks.create_task(scheduler.run(stop_event=stop))
                            if catalog is not None:
                                catalog.replace({"orders": chain}, expected_revision=0)
                            first = await waiting(scheduler, 0)
                            original = await host.aattach(first.ref)
                            (review,) = await pending_count(original, 1, state="waiting_approval")
                            await approved(host, review)
                            second = await waiting(scheduler, 1)
                            second_run = await host.aattach(second.ref)
                            (review2,) = await pending_count(
                                second_run, 1, state="waiting_approval"
                            )
                            if catalog is not None:
                                catalog.replace({}, expected_revision=1)
                                await until_retired(scheduler, "orders")
                                assert (await chain.position()).ref == second.ref
                            stop.set()
                        if catalog is None:
                            assert task.result()["orders"].state == "stopped"
                        else:
                            assert "orders" not in task.result()
                        assert reads == [None, "1"] and [row[0]["id"] for row in calls] == ["a"]

            async with await r.PostgresInbox.connect(dsn, backend_id="series") as inbox:
                replacement = r.TemporalRuntime(**resources)
                assert replacement.orchestration_release == engine.release
                async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
                    async with r.Runtime.from_temporal(engine) as host:
                        resumes = []
                        resume = host.resume

                        async def track(ref):
                            resumes.append(ref)
                            return await resume(ref)

                        host.resume = track
                        scheduler, catalog, chain = schedule(host, inbox)
                        stop = asyncio.Event()
                        async with asyncio.TaskGroup() as tasks:
                            task = tasks.create_task(scheduler.run(stop_event=stop))
                            if catalog is not None:
                                catalog.replace({"orders": chain}, expected_revision=0)
                            restored = await waiting(scheduler, 1)
                            assert restored.ref == second.ref
                            run = await host.aattach(restored.ref)
                            assert await pending_count(run, 1, state="waiting_approval") == [
                                review2
                            ]
                            await asyncio.sleep(0.25)
                            assert resumes == [second.ref] and reads == [None, "1"]
                            await approved(host, review2)
                            last = await waiting(scheduler, 2)
                            (review3,) = await pending_count(
                                await host.aattach(last.ref),
                                1,
                                state="waiting_approval",
                            )
                            await approved(host, review3)
                            if catalog is not None:
                                await until_state(scheduler, "orders", "completed")
                                stop.set()
                        assert task.result()["orders"].state == "completed"
                        assert [row[0]["id"] for row in calls] == list("abc")
                        assert reads == [None, "1", "2"] and resumes == [second.ref]
                    for index, ref in enumerate((first.ref, second.ref, last.ref)):
                        history = await client.get_workflow_handle(ref.run_id).fetch_history()
                        await r.replay_temporal_history(history, namespace=client.namespace)
                        (tmp_path / f"scheduler-{index}-history.json").write_text(history.to_json())
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 120))
