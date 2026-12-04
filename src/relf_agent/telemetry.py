"""Opt-in OpenTelemetry spans around physical managed invocations."""

import asyncio
from contextlib import contextmanager, nullcontext

from .agent_run import RunRef
from .errors import ValidationError
from .ports import is_sync_callable
from .types import digest

_OPERATIONS = {
    "model": "relf.model.invoke",
    "tool": "relf.tool.execute",
    "reconcile": "relf.tool.reconcile",
    "submit": "relf.run.submit",
    "drive": "relf.run.drive",
}


def _key(backend, kind, value):
    return digest(["relf-invocation-v1", backend, kind, value])


class OpenTelemetryTracing:
    """Borrow an OpenTelemetry tracer. The host owns its processor and exporter."""

    def __init__(self, tracer, *, propagate_runs=False):
        try:
            from opentelemetry import context, trace
            from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
        except ImportError as exc:
            raise ValidationError("Tracing requires the optional telemetry dependency") from exc
        if not is_sync_callable(getattr(tracer, "start_span", None)):
            raise ValidationError("OpenTelemetry tracing requires a synchronous Tracer")
        self._tracer, self._context, self._trace = tracer, context, trace
        if type(propagate_runs) is not bool:
            raise ValidationError("propagate_runs must be a boolean")
        self._propagate_runs = propagate_runs
        self._propagator = TraceContextTextMapPropagator()

    @property
    def propagate_runs(self):
        return self._propagate_runs

    def temporal_client_interceptor(self):
        """Supply to the Temporal Client used to submit RELF Runs."""
        if not self.propagate_runs:
            raise ValidationError("Temporal trace headers require propagate_runs=True")
        from .temporal_telemetry import SubmissionTracing

        return SubmissionTracing(self)

    def _traceparent(self):
        try:
            carrier = {}
            self._propagator.inject(carrier)
            return carrier.get("traceparent")
        except (Exception, asyncio.CancelledError):
            return None

    def _extract_parent(self, traceparent):
        if not isinstance(traceparent, str) or len(traceparent) != 55:
            return None
        try:
            parent = self._propagator.extract(
                {"traceparent": traceparent}, context=self._context.Context()
            )
            if self._trace.get_current_span(parent).get_span_context().is_valid:
                return parent
        except (Exception, asyncio.CancelledError):
            pass
        return None

    @contextmanager
    def _attach_parent(self, traceparent):
        token = None
        try:
            parent = self._extract_parent(traceparent)
            if parent is not None:
                current = self._trace.get_current_span(parent)
                token = self._context.attach(self._trace.set_span_in_context(current))
        except (Exception, asyncio.CancelledError):
            pass
        try:
            yield
        finally:
            self._detach(token)

    def _detach(self, token):
        if token is not None:
            try:
                self._context.detach(token)
            except (Exception, asyncio.CancelledError):
                pass

    @staticmethod
    def run_key(ref, *, backend):
        """Get the pseudonymous relf.run.key used to correlate invocation spans."""
        if not isinstance(ref, RunRef) or backend not in ("local", "temporal"):
            raise ValidationError("Tracing correlation requires a scoped RunRef and known backend")
        return _key(backend, "run", ref.run_id)

    def _finish(self, span, outcome):
        # A processor may raise on end. It must never replace the business
        # result, raise a false Tool error or suppress a real cancellation.
        try:
            span.set_attribute("relf.invocation.outcome", outcome)
            if outcome == "error":
                span.set_status(self._trace.Status(self._trace.StatusCode.ERROR))
        except (Exception, asyncio.CancelledError):
            pass
        try:
            span.end()
        except (Exception, asyncio.CancelledError):
            pass

    @contextmanager
    def _attempt(self, backend, operation, *, run_id, action_id=None, attempt_id=None, parent=None):
        span = token = None
        try:
            attributes = {"relf.execution.backend": backend, "relf.invocation.operation": operation}
            for kind, value in (("run", run_id), ("action", action_id), ("attempt", attempt_id)):
                if isinstance(value, str) and 0 < len(value) <= 2048:
                    attributes[f"relf.{kind}.key"] = _key(backend, kind, value)
            parent_option = {"context": parent} if parent is not None else {}
            span = self._tracer.start_span(
                _OPERATIONS[operation], attributes=attributes, **parent_option
            )
            if span.get_span_context().is_valid:
                token = self._context.attach(self._trace.set_span_in_context(span))
        except (Exception, asyncio.CancelledError):
            # Annotation is best effort. Scope, inputs, outputs and error
            # text are never passed to OpenTelemetry by this adapter.
            pass
        outcome = "returned"
        try:
            yield
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        except BaseException:
            outcome = "error"
            raise
        finally:
            self._detach(token)
            if span is not None:
                self._finish(span, outcome)


def tracing_option(value):
    if value is not None and not isinstance(value, OpenTelemetryTracing):
        raise ValidationError("telemetry requires an OpenTelemetryTracing adapter")
    return value


@contextmanager
def invocation_span(
    tracing, backend, operation, run_id=None, action_id=None, attempt_id=None, *, metrics=None
):
    span = (
        nullcontext()
        if tracing is None
        else tracing._attempt(
            backend, operation, run_id=run_id, action_id=action_id, attempt_id=attempt_id
        )
    )
    measurement = nullcontext() if metrics is None else metrics._invocation(backend, operation)
    with span, measurement:
        yield


def temporal_model_span(tracing, request, *, metrics=None):
    run_id, attempt = request.get("run_id"), request.get("attempt_id")
    if tracing is not None and (not run_id or not attempt):
        # Legacy model Activity payloads omit identity. The Activity host
        # supplies it without introducing any new Workflow History fields.
        try:
            from temporalio import activity

            if activity.in_activity():
                info = activity.info()
                run_id = run_id or info.workflow_id
                attempt = attempt or f"{info.workflow_run_id}:{info.activity_id}:{info.attempt}"
        except (Exception, asyncio.CancelledError):
            pass
    return invocation_span(
        tracing, "temporal", "model", run_id, request.get("action_id"), attempt, metrics=metrics
    )
