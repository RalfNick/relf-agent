"""Carry the original child's deadline Workflow type through the SDK dispatch port."""

from contextvars import ContextVar
from dataclasses import replace

from temporalio import worker, workflow
from temporalio.exceptions import ApplicationError

from .temporal_absolute_deadlines import (
    CODING_START,
    PARENT_PROOF,
    PARENT_WORKFLOW,
    parent_proof,
    workflow_name,
)
from .temporal_parent_state import PARENT_WORKFLOW_NAME
from .temporal_state import WORKFLOW_NAME

ROUTING_ACTIVE = ContextVar("relf_deadline_child_routing", default=False)


class DeadlineChildRouting(worker.Interceptor):
    def workflow_interceptor_class(self, input):
        return _DeadlineInbound


class _DeadlineInbound(worker.WorkflowInboundInterceptor):
    def init(self, outbound):
        self.next.init(_DeadlineOutbound(outbound))

    async def execute_workflow(self, input):
        workflow_type = workflow.info().workflow_type
        timed_coding = (
            workflow_type == PARENT_WORKFLOW_NAME
            and input.args
            and type(input.args[0]) is dict
            and CODING_START in input.args[0]
        )
        if workflow_type != PARENT_WORKFLOW and not timed_coding:
            return await self.next.execute_workflow(input)
        token = ROUTING_ACTIVE.set(True)
        try:
            return await self.next.execute_workflow(input)
        finally:
            ROUTING_ACTIVE.reset(token)


class _DeadlineOutbound(worker.WorkflowOutboundInterceptor):
    async def start_child_workflow(self, input):
        info = workflow.info()
        if not ROUTING_ACTIVE.get():
            return await self.next.start_child_workflow(input)
        request = input.args[0]["request"]
        if (
            input.workflow not in {WORKFLOW_NAME, PARENT_WORKFLOW_NAME}
            or request.get(PARENT_PROOF) != parent_proof(info.workflow_id, info.run_id)
            or "deadline_at" not in request
        ):
            raise ApplicationError(
                "Deadline parent lost its original child routing proof",
                type="definition_mismatch",
                non_retryable=True,
            )
        if info.workflow_type == PARENT_WORKFLOW_NAME:
            start = {**input.args[0], CODING_START: request}
            del start["request"]
            return await self.next.start_child_workflow(replace(input, args=[start]))
        return await self.next.start_child_workflow(
            replace(input, workflow=workflow_name(request["definition"]["kind"], inherited=True))
        )
