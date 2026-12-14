"""Host admission limits and optional sampled-load hysteresis."""

import asyncio
from dataclasses import dataclass, replace
from time import monotonic

from .agent_runtime import seconds
from .errors import ValidationError
from .messaging import _integer
from .ports import is_async_callable


def _pressure(value):
    return type(value) in (int, float) and 0 <= value <= 1


@dataclass(frozen=True)
class RecordStreamLoadPolicy:
    """Adjust by one partition after sustained pressure or recovery."""

    high: float = 0.85
    low: float = 0.60
    consecutive_samples: int = 3
    cooldown_seconds: float = 10
    min_partitions: int = 1

    def __post_init__(self):
        if not _pressure(self.low) or not _pressure(self.high) or self.low >= self.high:
            raise ValidationError("Record stream load thresholds require 0 <= low < high <= 1")
        _integer(self.consecutive_samples, "Record stream load samples", 1, 64)
        seconds(self.cooldown_seconds, "Record stream capacity cooldown")
        _integer(self.min_partitions, "Adaptive minimum partition capacity", 1, 64)


@dataclass(frozen=True)
class RecordStreamCapacityStatus:
    max_partitions: int
    partition_limit: int
    adaptive_limit: int
    pressure: float | None = None
    probe_available: bool | None = None

    @property
    def effective_capacity(self) -> int:
        return min(self.partition_limit, self.adaptive_limit)


class _RecordStreamCapacityController:
    def __init__(self, maximum, probe, policy, probe_timeout):
        if probe is None and policy is not None:
            raise ValidationError("Record stream load policy requires a load probe")
        if probe is not None and not is_async_callable(probe):
            raise ValidationError("Record stream load probe must be async")
        policy = RecordStreamLoadPolicy() if policy is None else policy
        if not isinstance(policy, RecordStreamLoadPolicy) or policy.min_partitions > maximum:
            raise ValidationError("Record stream load policy must fit the partition capacity")
        self._probe, self._policy, self._probe_timeout = probe, policy, probe_timeout
        self._direction, self._samples, self._last_adjustment = 0, 0, None
        self.status = RecordStreamCapacityStatus(maximum, maximum, maximum)

    def set_limit(self, limit):
        _integer(limit, "Record stream partition limit", 0, self.status.max_partitions)
        self.status = replace(self.status, partition_limit=limit)

    def _direction_for(self, pressure):
        if (
            pressure >= self._policy.high
            and self.status.adaptive_limit > self._policy.min_partitions
        ):
            return -1
        if pressure <= self._policy.low and self.status.adaptive_limit < self.status.max_partitions:
            return 1
        return 0

    def _observe(self, pressure):
        if not _pressure(pressure):
            self._direction, self._samples = 0, 0
            self.status = replace(self.status, pressure=None, probe_available=False)
            return
        self.status = replace(self.status, pressure=float(pressure), probe_available=True)
        now = monotonic()
        direction = self._direction_for(pressure)
        if not direction or (
            self._last_adjustment is not None
            and now - self._last_adjustment < self._policy.cooldown_seconds
        ):
            self._direction, self._samples = 0, 0
            return
        self._samples = self._samples + 1 if direction == self._direction else 1
        self._direction = direction
        if self._samples >= self._policy.consecutive_samples:
            self.status = replace(
                self.status, adaptive_limit=self.status.adaptive_limit + direction
            )
            self._direction, self._samples, self._last_adjustment = 0, 0, now

    async def capacity_for_heartbeat(self):
        if self._probe is not None:
            try:
                async with asyncio.timeout(self._probe_timeout):
                    pressure = await self._probe()
            except Exception:
                pressure = None
            self._observe(pressure)
        return self.status.effective_capacity
