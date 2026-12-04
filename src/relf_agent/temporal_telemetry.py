"""Transport minimal tracing metadata without executing telemetry in Workflow code."""

import re
from dataclasses import replace

from temporalio import client, worker
from temporalio.api.common.v1 import Payload

from .temporal_absolute_deadlines import PARENT_WORKFLOW as DEADLINE_PARENT_WORKFLOW
from .temporal_absolute_deadlines import WORKFLOW as DEADLINE_WORKFLOW
from .temporal_parent_state import PARENT_WORKFLOW_NAME
from .temporal_state import WORKFLOW_NAME

_HEADER = "relf.traceparent"
_TRACE_PARENT = re.compile(rb"00-(?!0{32}-)[0-9a-f]{32}-(?!0{16}-)[0-9a-f]{16}-[0-9a-f]{2}")


def _trace_header(headers):
    header = headers.get(_HEADER)
    if (
        header is not None
        and len(header.data) == 55
        and header.metadata == {"encoding": b"binary/plain"}
        and _TRACE_PARENT.fullmatch(header.data)
    ):
        return header
    return None


class SubmissionTracing(client.Interceptor):
    def __init__(self, tracing):
        self.tracing = tracing

    def intercept_client(self, next):
        return _SubmissionOutbound(next, self.tracing)


class _SubmissionOutbound(client.OutboundInterceptor):
    def __init__(self, next, tracing):
        super().__init__(next)
        self.tracing = tracing

    async def start_workflow(self, input):
        if input.workflow not in (
            WORKFLOW_NAME,
            PARENT_WORKFLOW_NAME,
            DEADLINE_WORKFLOW,
            DEADLINE_PARENT_WORKFLOW,
        ):
            return await self.next.start_workflow(input)
        tracing = self.tracing
        with tracing._attempt("temporal", "submit", run_id=input.id):
            traceparent = tracing._traceparent()
            if traceparent is not None:
                header = Payload(
                    metadata={"encoding": b"binary/plain"}, data=traceparent.encode("ascii")
                )
                input = replace(input, headers={**input.headers, _HEADER: header})
            return await self.next.start_workflow(input)


class WorkerTracing(worker.Interceptor):
    def __init__(self, tracing):
        self.tracing = tracing

    def workflow_interceptor_class(self, input):
        return _WorkflowInbound

    def intercept_activity(self, next):
        return _ActivityInbound(next, self.tracing)


class _WorkflowInbound(worker.WorkflowInboundInterceptor):
    def init(self, outbound):
        self.trace_header = None
        self.next.init(_WorkflowOutbound(outbound, self))

    async def execute_workflow(self, input):
        self.trace_header = _trace_header(input.headers)
        return await self.next.execute_workflow(input)


class _WorkflowOutbound(worker.WorkflowOutboundInterceptor):
    def __init__(self, next, inbound):
        super().__init__(next)
        self.inbound = inbound

    def _with_header(self, input):
        header = self.inbound.trace_header
        if header is None:
            return input
        return replace(input, headers={**input.headers, _HEADER: header})

    def start_activity(self, input):
        return self.next.start_activity(self._with_header(input))

    async def start_child_workflow(self, input):
        return await self.next.start_child_workflow(self._with_header(input))


class _ActivityInbound(worker.ActivityInboundInterceptor):
    def __init__(self, next, tracing):
        super().__init__(next)
        self.tracing = tracing

    async def execute_activity(self, input):
        header = _trace_header(input.headers)
        if header is None:
            return await self.next.execute_activity(input)
        with self.tracing._attach_parent(header.data.decode("ascii")):
            return await self.next.execute_activity(input)
