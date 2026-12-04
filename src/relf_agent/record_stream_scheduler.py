"""Host-owned polling for durable record stream continuations."""

import asyncio
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, replace
from threading import Lock
from types import MappingProxyType
from typing import Protocol

from .agent_run import RunRef
from .agent_runtime import seconds
from .errors import DefinitionMismatch, IdempotencyConflict, RalfError, ValidationError
from .messaging import _integer, _text
from .ports import is_async_callable
from .record_stream_continuation import RecordStreamContinuation
from .record_stream_leases import (
    _lease_duration,
    _RecordStreamLease,
    _RecordStreamLeaseLost,
    _stream_admission,
)

_MAX_SERIES = 64
_MAX_REVISION = 2**63 - 1


def _copy_series(series, *, minimum):
    if not isinstance(series, Mapping) or not minimum <= len(series) <= _MAX_SERIES:
        raise ValidationError(
            f"Register {minimum} to {_MAX_SERIES} named record stream continuations"
        )
    entries = dict(series)
    for name, continuation in entries.items():
        _text(name, "Record stream scheduler name")
        if not isinstance(continuation, RecordStreamContinuation):
            raise ValidationError("Scheduler requires record stream continuations")
    return entries


@dataclass(frozen=True)
class RecordStreamCatalogSnapshot:
    revision: int
    series: Mapping[str, RecordStreamContinuation]

    def __post_init__(self):
        _integer(self.revision, "Record stream catalog revision", 0, _MAX_REVISION)
        entries = _copy_series(self.series, minimum=0)
        if len({continuation._series for continuation in entries.values()}) != len(entries):
            raise ValidationError("Catalog requires one name per durable record stream series")
        object.__setattr__(self, "series", MappingProxyType(entries))


class RecordStreamCatalog(Protocol):
    async def snapshot(self) -> RecordStreamCatalogSnapshot: ...


def _check_catalog_refresh(previous, current):
    if not isinstance(current, RecordStreamCatalogSnapshot):
        raise ValidationError("Catalog must return a RecordStreamCatalogSnapshot")
    if previous is not None and (
        current.revision < previous.revision
        or (
            current.revision == previous.revision
            and (
                current.series.keys() != previous.series.keys()
                or any(item is not previous.series[name] for name, item in current.series.items())
            )
        )
    ):
        raise DefinitionMismatch("Record stream catalog revision changed inconsistently")


class InMemoryRecordStreamCatalog:
    """Publish complete, versioned host membership snapshots."""

    def __init__(self, series=None, *, revision=0):
        self._snapshot = RecordStreamCatalogSnapshot(revision, {} if series is None else series)
        self._lock = Lock()

    async def snapshot(self) -> RecordStreamCatalogSnapshot:
        with self._lock:
            return self._snapshot

    def replace(self, series, *, expected_revision) -> RecordStreamCatalogSnapshot:
        _integer(expected_revision, "Expected catalog revision", 0, _MAX_REVISION)
        with self._lock:
            if self._snapshot.revision != expected_revision:
                raise IdempotencyConflict("Record stream catalog revision changed")
            self._snapshot = RecordStreamCatalogSnapshot(expected_revision + 1, series)
            return self._snapshot


@dataclass(frozen=True)
class RecordStreamScheduleStatus:
    state: str
    index: int | None = None
    ref: RunRef | None = None
    run_state: str | None = None
    error_code: str | None = None


@dataclass(frozen=True)
class _CatalogWorker:
    continuation: RecordStreamContinuation
    stop: asyncio.Event
    task: asyncio.Task


class RecordStreamScheduler:
    """Drive configured series while borrowing their original Runtime and Inbox."""

    def __init__(
        self,
        series=None,
        *,
        catalog=None,
        max_concurrency=4,
        poll_interval=1,
        operation_seconds=60,
        lease_store=None,
        lease_seconds=90,
    ):
        if catalog is None:
            self._series = _copy_series(series, minimum=1)
        elif series is not None or not callable(getattr(catalog, "snapshot", None)):
            raise ValidationError("Choose either fixed series or a record stream catalog")
        else:
            self._series = {}
        self._catalog = catalog
        _integer(max_concurrency, "Scheduler operation concurrency", 1, _MAX_SERIES)
        if not seconds(poll_interval, "Scheduler poll interval") or not seconds(
            operation_seconds, "Scheduler operation limit"
        ):
            raise ValidationError("Scheduler intervals and operation limits must be positive")
        if lease_store is not None:
            if not all(
                is_async_callable(getattr(lease_store, name, None))
                for name in ("acquire", "renew", "is_current", "release")
            ):
                raise ValidationError("Record stream lease store requires async lease operations")
            if _lease_duration(lease_seconds) <= operation_seconds + poll_interval:
                raise ValidationError(
                    "Record stream lease must exceed the operation and poll limits"
                )
        self._lease_store, self._lease_seconds = lease_store, lease_seconds
        self._concurrency = max_concurrency
        self._poll_interval, self._operation_seconds = poll_interval, operation_seconds
        self._status = {name: RecordStreamScheduleStatus("idle") for name in self._series}
        self._running = False

    def status(self):
        """Read the host's latest observation for each configured series."""
        return dict(self._status)

    async def _poll(self, stop):
        try:
            async with asyncio.timeout(self._poll_interval):
                await stop.wait()
        except TimeoutError:
            pass

    async def _serve(self, name, continuation, slots, stop, *, retired=None):
        def stopping():
            return stop.is_set() or (retired is not None and retired.is_set())

        wake = stop if retired is None else retired
        try:
            if self._lease_store is None:
                await self._drive(name, continuation, slots, stopping, wake, None)
            else:
                await self._serve_leased(name, continuation, slots, stopping, wake)
        except TimeoutError:
            self._status[name] = replace(
                self._status[name], state="error", error_code="scheduler_operation_timeout"
            )
        except Exception as exc:
            code = exc.code if isinstance(exc, RalfError) else type(exc).__name__
            self._status[name] = replace(self._status[name], state="error", error_code=code)

    async def _serve_leased(self, name, continuation, slots, stopping, wake):
        while not stopping():
            self._status[name] = replace(
                self._status[name], state="waiting_lease", run_state=None, error_code=None
            )
            lease = _RecordStreamLease(
                self._lease_store,
                continuation._scope,
                continuation._series,
                uuid.uuid4().hex,
                self._lease_seconds,
            )
            async with slots:
                if stopping():
                    return
                async with asyncio.timeout(self._operation_seconds):
                    acquired = await lease.call("acquire")
            if acquired:
                admission = _stream_admission.set((continuation, lease))
                try:
                    await self._drive(name, continuation, slots, stopping, wake, lease)
                    return
                except _RecordStreamLeaseLost:
                    pass
                finally:
                    _stream_admission.reset(admission)
                    async with asyncio.timeout(self._operation_seconds):
                        await lease.call("release")
            await self._poll(wake)

    async def _drive(self, name, continuation, slots, stopping, wake, lease):
        async with slots:
            if stopping():
                return
            async with asyncio.timeout(self._operation_seconds):
                if lease is not None:
                    await lease.require("renew")
                if stopping():
                    return
                position = await continuation.position()
        if position.closed:
            self._status[name] = RecordStreamScheduleStatus(
                "completed", position.index, position.ref, "succeeded"
            )
            return
        index, first_observation = position.index, True
        self._status[name] = RecordStreamScheduleStatus("running", index, position.ref)
        while not stopping():
            async with slots:
                if stopping():
                    break
                async with asyncio.timeout(self._operation_seconds):
                    if lease is not None:
                        await lease.require("renew")
                    if stopping():
                        break
                    operation = continuation.advance if first_observation else continuation.observe
                    batch = await operation(index)
            state = batch.snapshot.state
            self._status[name] = RecordStreamScheduleStatus("running", index, batch.ref, state)
            if state in {"failed", "cancelled"}:
                error = (batch.snapshot.error or {}).get("code")
                self._status[name] = replace(self._status[name], state=state, error_code=error)
                return
            if batch.next_index is not None:
                index, first_observation = batch.next_index, True
                await asyncio.sleep(0)
            elif batch.checkpointed:
                if batch.snapshot.result["closed"] is not True:
                    raise ValidationError("Stream batch indexes exceed their supported range")
                self._status[name] = replace(self._status[name], state="completed")
                return
            else:
                first_observation = False
                await self._poll(wake)

    async def _serve_catalog(self, slots, stop):
        previous, failure = None, None
        workers = {}
        async with asyncio.TaskGroup() as tasks:
            try:
                while not stop.is_set():
                    async with asyncio.timeout(self._operation_seconds):
                        current = await self._catalog.snapshot()
                    if stop.is_set():
                        break
                    _check_catalog_refresh(previous, current)
                    self._refresh_catalog(current.series, workers, tasks, slots, stop)
                    previous = current
                    await self._poll(stop)
            except Exception as exc:
                failure = exc
            finally:
                for worker in workers.values():
                    worker.stop.set()
        if failure is not None:
            raise failure

    def _refresh_catalog(self, series, workers, tasks, slots, stop):
        for name, continuation in series.items():
            worker = workers.get(name)
            if worker and not worker.stop.is_set() and worker.continuation is not continuation:
                raise DefinitionMismatch(
                    "Remove a record stream name before replacing its continuation"
                )
        for name, worker in tuple(workers.items()):
            if name not in series:
                worker.stop.set()
            if worker.stop.is_set() and worker.task.done():
                del workers[name]
                self._status.pop(name)
        scheduled = {worker.continuation._series for worker in workers.values()}
        for name, continuation in series.items():
            if len(workers) == _MAX_SERIES:
                break
            if name in workers or continuation._series in scheduled:
                continue
            retired = asyncio.Event()
            self._status[name] = RecordStreamScheduleStatus("idle")
            task = tasks.create_task(self._serve(name, continuation, slots, stop, retired=retired))
            workers[name] = _CatalogWorker(continuation, retired, task)
            scheduled.add(continuation._series)

    async def run(self, *, stop_event=None):
        """Drive fixed series to completion, or serve a catalog until stopped."""
        if self._running:
            raise ValidationError("Record stream scheduler is already running")
        if stop_event is not None and not isinstance(stop_event, asyncio.Event):
            raise ValidationError("Scheduler stop_event requires an asyncio.Event")
        self._running = True
        self._status = {name: RecordStreamScheduleStatus("idle") for name in self._series}
        stop = asyncio.Event() if stop_event is None else stop_event
        slots = asyncio.Semaphore(self._concurrency)
        try:
            if self._catalog is not None:
                await self._serve_catalog(slots, stop)
            else:
                async with asyncio.TaskGroup() as tasks:
                    for name, continuation in self._series.items():
                        tasks.create_task(self._serve(name, continuation, slots, stop))
        finally:
            self._running = False
            for name, status in self._status.items():
                if status.state in {"idle", "running", "waiting_lease"}:
                    self._status[name] = replace(status, state="stopped")
        return self.status()
