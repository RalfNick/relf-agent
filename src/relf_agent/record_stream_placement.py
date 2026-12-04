"""Capacity-aware record stream placement over a shared membership view."""

import asyncio
import uuid
from collections.abc import Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from types import MappingProxyType

from .agent_runtime import seconds
from .errors import CoordinatorBusy, DefinitionMismatch, ValidationError
from .messaging import _integer
from .ports import is_async_callable
from .record_stream_capacity import RecordStreamCapacityStatus, _RecordStreamCapacityController
from .record_stream_leases import _lease_duration
from .record_stream_membership import (
    _MAX_MEMBERS,
    RecordStreamMembershipView,
    _member_prefix,
)
from .record_stream_scheduler import (
    RecordStreamCatalogSnapshot,
    RecordStreamScheduler,
    _check_catalog_refresh,
)
from .types import digest


def _assign(group, partitions, capacities):
    slots = sum(capacities.values())
    count = min(len(partitions), slots)
    if not count:
        return {}
    shares = {name: divmod(count * cap, slots) for name, cap in capacities.items()}
    quotas = {name: share[0] for name, share in shares.items()}
    remainder = count - sum(quotas.values())
    for name in sorted(shares, key=lambda name: (-shares[name][1], name))[:remainder]:
        quotas[name] += 1
    assignments = {}
    for partition in sorted(partitions, key=lambda key: (digest([group, key]), key))[:count]:
        member = max(
            (name for name, quota in quotas.items() if quota),
            key=lambda name: (digest([group, partition, name]), name),
        )
        assignments[partition] = member
        quotas[member] -= 1
    return assignments


@dataclass(frozen=True)
class RecordStreamPlacement:
    catalog_revision: int
    caught_up: bool
    members: Mapping[str, int]
    assignments: Mapping[str, str]
    unassigned: tuple[str, ...]

    def __post_init__(self):
        object.__setattr__(self, "members", MappingProxyType(dict(self.members)))
        object.__setattr__(self, "assignments", MappingProxyType(dict(self.assignments)))


class _PlacementCatalog:
    def __init__(self, catalog, store, scope, group_id, member_id, capacity, duration, timeout):
        self._catalog, self._store, self._scope = catalog, store, scope
        self._group, self._member_id, self._capacity = group_id, member_id, capacity
        self._duration, self._timeout = duration, timeout
        self._token = None
        self.placement = None

    @asynccontextmanager
    async def lifetime(self):
        if self._token is not None:
            raise ValidationError("Balanced record stream scheduler is already running")
        self._token = uuid.uuid4().hex
        self._attempted = False
        self._announced, self._previous, self._watermark = False, None, None
        self._selected = RecordStreamCatalogSnapshot(0, {})
        self.placement = None
        try:
            yield
        finally:
            try:
                if self._attempted:
                    async with asyncio.timeout(self._timeout):
                        released = await self._store.release(
                            self._scope, self._group, self._member_id, self._token
                        )
                        if type(released) is not bool:
                            raise ValidationError(
                                "Record stream membership release must return a boolean"
                            )
            finally:
                self._token = None

    async def snapshot(self):
        current = await self._catalog.snapshot()
        _check_catalog_refresh(self._previous, current)
        if any(series._scope != self._scope for series in current.series.values()):
            raise DefinitionMismatch("Balanced record stream group requires one Scope")
        commitment = digest(
            {name: [series._series, series._commitment] for name, series in current.series.items()}
        )
        capacity = await self._capacity.capacity_for_heartbeat()
        self._attempted = True
        view = await self._store.announce(
            self._scope,
            self._group,
            member_id=self._member_id,
            token=self._token,
            capacity=capacity,
            lease_seconds=self._duration,
            revision=current.revision,
            commitment=commitment,
            join=not self._announced,
        )
        if view is None:
            raise CoordinatorBusy("Record stream placement member is already held or expired")
        if not isinstance(view, RecordStreamMembershipView):
            raise ValidationError("Membership store must return a RecordStreamMembershipView")
        watermark = (view.revision, view.commitment)
        if (
            view.revision < current.revision
            or (view.revision == current.revision and view.commitment != commitment)
            or (
                self._watermark is not None
                and (
                    view.revision < self._watermark[0]
                    or (view.revision == self._watermark[0] and watermark != self._watermark)
                )
            )
        ):
            raise DefinitionMismatch(
                "Record stream membership catalog watermark changed inconsistently"
            )
        self._announced, self._previous, self._watermark = True, current, watermark
        selected = self._select(current, view, capacity)
        previous = self._selected
        if selected.keys() != previous.series.keys() or any(
            series is not previous.series[name] for name, series in selected.items()
        ):
            self._selected = RecordStreamCatalogSnapshot(previous.revision + 1, selected)
        return self._selected

    def _select(self, current, view, capacity):
        if view.revision > current.revision:
            self.placement = RecordStreamPlacement(view.revision, False, view.members, {}, ())
            return {}
        if view.members.get(self._member_id) != capacity:
            raise CoordinatorBusy("Record stream placement membership is no longer active")
        keys = {series._series: name for name, series in current.series.items()}
        assignments = {
            keys[key]: member for key, member in _assign(self._group, keys, view.members).items()
        }
        self.placement = RecordStreamPlacement(
            view.revision,
            True,
            view.members,
            assignments,
            tuple(sorted(current.series.keys() - assignments.keys())),
        )
        return {
            name: current.series[name]
            for name, member in assignments.items()
            if member == self._member_id
        }


class BalancedRecordStreamScheduler(RecordStreamScheduler):
    """Allocate a shared catalog among live members, with per-series leases."""

    def __init__(
        self,
        catalog,
        *,
        membership_store,
        lease_store,
        scope,
        group_id,
        member_id,
        max_partitions=4,
        membership_seconds=90,
        max_concurrency=4,
        poll_interval=1,
        operation_seconds=60,
        lease_seconds=90,
        load_probe=None,
        load_policy=None,
    ):
        if not is_async_callable(getattr(catalog, "snapshot", None)):
            raise ValidationError("Balanced record stream scheduler requires an async catalog")
        if (
            not all(
                is_async_callable(getattr(membership_store, method, None))
                for method in ("announce", "release")
            )
            or lease_store is None
        ):
            raise ValidationError(
                "Balanced record stream scheduler requires membership and lease stores"
            )
        _member_prefix(scope, group_id, member_id, "0" * 32)
        _integer(max_partitions, "Record stream partition capacity", 1, _MAX_MEMBERS)
        duration = _lease_duration(membership_seconds)
        probe_timeout = min(1.0, seconds(operation_seconds, "Scheduler operation limit") / 4)
        self._capacity = _RecordStreamCapacityController(
            max_partitions, load_probe, load_policy, probe_timeout
        )
        self._placement_catalog = _PlacementCatalog(
            catalog,
            membership_store,
            scope,
            group_id,
            member_id,
            self._capacity,
            duration,
            operation_seconds,
        )
        super().__init__(
            catalog=self._placement_catalog,
            max_concurrency=max_concurrency,
            poll_interval=poll_interval,
            operation_seconds=operation_seconds,
            lease_store=lease_store,
            lease_seconds=lease_seconds,
        )
        if duration <= operation_seconds + poll_interval:
            raise ValidationError(
                "Record stream membership must exceed the operation and poll limits"
            )

    def placement(self) -> RecordStreamPlacement | None:
        return self._placement_catalog.placement

    def set_partition_limit(self, limit: int):
        """Set the host's current manual limit; zero drains all partitions."""
        self._capacity.set_limit(limit)

    def capacity_status(self) -> RecordStreamCapacityStatus:
        """Read the local capacity target and most recent load sample."""
        return self._capacity.status

    async def run(self, *, stop_event=None):
        async with self._placement_catalog.lifetime():
            return await super().run(stop_event=stop_event)
