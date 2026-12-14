"""Optional OpenTelemetry measurements of live execution and observation."""

import asyncio
import time
from collections import Counter
from contextlib import contextmanager

from .errors import ValidationError
from .run_timing import RUN_STATES, TERMINAL_STATES


class OpenTelemetryMetrics:
    """Borrow a host OpenTelemetry Meter for fixed, low-cardinality metrics."""

    def __init__(self, meter):
        try:
            from opentelemetry.metrics import Meter
        except ImportError as exc:
            raise ValidationError("Metrics require the optional telemetry dependency") from exc
        if not isinstance(meter, Meter):
            raise ValidationError("Metrics require an OpenTelemetry Meter")
        self._invocations = (
            meter.create_counter("relf.invocation.count", unit="{invocation}").add,
            meter.create_histogram("relf.invocation.duration", unit="s").record,
        )
        self._waits = (
            meter.create_counter("relf.run.wait.count", unit="{wait}").add,
            meter.create_histogram("relf.run.wait.duration", unit="s").record,
        )
        self._tokens = meter.create_counter("relf.model.tokens", unit="{token}").add
        self._cohort_count = meter.create_gauge("relf.run.cohort.count", unit="{run}").set
        self._cohort_timed = meter.create_gauge("relf.run.cohort.timed_count", unit="{run}").set
        self._cohort_max_elapsed = meter.create_gauge(
            "relf.run.cohort.completed_duration.max", unit="s"
        ).set
        self._capacity_held = meter.create_gauge("relf.run.root_capacity.held", unit="{run}").set
        self._capacity_limit = meter.create_gauge("relf.run.root_capacity.limit", unit="{run}").set

    @staticmethod
    def _record(measure, value, attributes):
        try:
            measure(value, attributes=attributes)
        except (Exception, asyncio.CancelledError):
            # A host instrument must not change a business outcome or hide
            # the cancellation raised by the underlying operation.
            pass

    @contextmanager
    def _measure(self, instruments, attributes):
        started = time.monotonic()
        attributes["relf.outcome"] = "returned"
        try:
            yield attributes
        except asyncio.CancelledError:
            attributes["relf.outcome"] = "cancelled"
            raise
        except BaseException:
            attributes["relf.outcome"] = "error"
            raise
        finally:
            count, duration = instruments
            elapsed = time.monotonic() - started
            self._record(count, 1, attributes)
            self._record(duration, elapsed, attributes)

    def _invocation(self, backend, operation):
        return self._measure(
            self._invocations,
            {"relf.execution.backend": backend, "relf.operation": operation},
        )

    async def _wait(self, backend, operation):
        attributes = {"relf.execution.backend": backend, "relf.run.state": "unknown"}
        with self._measure(self._waits, attributes):
            result = await operation
            attributes["relf.outcome"] = result.wait_reason
            if result.snapshot.state in RUN_STATES:
                attributes["relf.run.state"] = result.snapshot.state
            return result

    def _record_tokens(self, backend, usage):
        if not isinstance(usage, dict):
            return
        for direction in ("input", "output"):
            value = usage.get(f"{direction}_tokens")
            if type(value) is int and 0 <= value <= 2**63 - 1:
                self._record(
                    self._tokens,
                    value,
                    {"relf.execution.backend": backend, "relf.token.type": direction},
                )

    def _report_capacity(self, backend, capacity):
        attributes = {"relf.execution.backend": backend}
        self._record(self._capacity_held, capacity.held_root_runs, attributes)
        self._record(self._capacity_limit, capacity.configured_limit, attributes)

    def _report_cohort(self, backend, observations):
        states = Counter(item.state for item in observations)
        timed, maximum = Counter(), {}
        for item in observations:
            elapsed = item.elapsed_seconds
            if elapsed is not None:
                timed[item.state] += 1
                maximum[item.state] = max(maximum.get(item.state, 0), elapsed)
        for state in sorted(RUN_STATES):
            attributes = {"relf.execution.backend": backend, "relf.run.state": state}
            self._record(self._cohort_count, states[state], attributes)
            if state in TERMINAL_STATES:
                self._record(self._cohort_timed, timed[state], attributes)
                self._record(self._cohort_max_elapsed, maximum.get(state, 0), attributes)


def metrics_option(value):
    if value is not None and not isinstance(value, OpenTelemetryMetrics):
        raise ValidationError("metrics requires an OpenTelemetryMetrics adapter")
    return value
