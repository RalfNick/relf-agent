"""Deadline entries over the original Run and parent Workflow authorities."""

import asyncio

from temporalio import workflow
from temporalio.exceptions import ApplicationError

from .temporal_parent_workflow import TemporalParentWorkflow
from .temporal_workflow import TemporalRunWorkflow

with workflow.unsafe.imports_passed_through():
    from .errors import DefinitionMismatch, RalfError
    from .temporal_absolute_deadlines import (
        CHILD_WORKFLOW,
        CODING_START,
        PARENT_PROOF,
        PARENT_WORKFLOW,
        PUBLIC_MARKER,
        WORKFLOW,
        coding_supported,
        coding_workflow_name,
        parent_proof,
        validate,
        workflow_name,
    )
    from .temporal_deadline_routing import ROUTING_ACTIVE
    from .temporal_deployment_admission import root_run_id
    from .temporal_parent_state import PARENT_WORKFLOW_NAME, SELECTION_ACTIVITY, TemporalParentState
    from .temporal_state import TERMINAL, WORKFLOW_NAME, TemporalRunState
    from .types import digest


def _validate_start(accepted, info, workflow_type):
    scope, command = accepted["scope"], accepted["command_id"]
    request = accepted["request"]
    session_turn = "session_turn" in request
    validate(
        request,
        accepted["manifest"],
        session_turn=session_turn,
        composite_session=workflow_type in {PARENT_WORKFLOW, PARENT_WORKFLOW_NAME},
    )
    parent = info.parent
    inherited = PARENT_PROOF in request
    public = PUBLIC_MARKER in request
    identity = (
        root_run_id(
            accepted["manifest"]["deployment_admission_protocol"]["policy"]["deployment_id"],
            scope,
            command,
        )
        if public and not inherited
        else "ralf-temporal-" + digest([scope, command])
    )
    expected_type = (
        coding_workflow_name(request["definition"]["kind"])
        if coding_supported(accepted["manifest"])
        else workflow_name(request["definition"]["kind"], inherited=inherited)
    )
    if (
        expected_type != workflow_type
        or (parent is not None) != (session_turn or inherited)
        or info.workflow_id != identity
        or inherited
        and (
            parent.namespace != info.namespace
            or request[PARENT_PROOF] != parent_proof(parent.workflow_id, parent.run_id)
        )
    ):
        raise DefinitionMismatch("Absolute deadline requires the original scoped Run")


class _DeadlineState:
    def __init__(self, *args, clock):
        super().__init__(*args)
        self.cutoff = self.request["deadline_at"]
        self.clock = clock

    def expire_if_due(self):
        if self.state in TERMINAL or self.state == "cancelling" or self.clock() < self.cutoff:
            return False
        self._cancel_for_deadline()
        self.error = {"code": "deadline_exceeded"}
        self._emit("deadline_exceeded", {"deadline_at": self.cutoff})
        return True

    def _cancel_for_deadline(self):
        self._apply("cancel", {"scope": self.scope}, None)

    def command(self, command_id, payload):
        self.authorize(payload.get("scope"))
        self.expire_if_due()
        return super().command(command_id, payload)

    def admit_tool_dispatch(self, payload):
        self.expire_if_due()
        return super().admit_tool_dispatch(payload)


class DeadlineRunState(_DeadlineState, TemporalRunState):
    def next_operation(self):
        self.expire_if_due()
        return super().next_operation()


class CodingDeadlineRunState(DeadlineRunState):
    def __init__(self, *args, clock):
        super().__init__(*args, clock=clock)
        relative = self.manifest.get("execution_policy", {}).get("run_timeout_seconds")
        if relative is not None:
            self.cutoff = min(self.cutoff, clock() + relative)

    def _cancel_for_deadline(self):
        from .temporal_coding_state import request_stop

        request_stop(self, {"code": "deadline_exceeded"})
        super()._cancel_for_deadline()

    def _apply(self, kind, payload, command_id):
        if kind == "approve" and self.state == "cancelling":
            return {"rejected": True, "reason": "target_closed"}
        return super()._apply(kind, payload, command_id)

    def admit_coding_phase(self, payload):
        self.expire_if_due()
        return super().admit_coding_phase(payload)


class DeadlineParentState(_DeadlineState, TemporalParentState):
    def __init__(self, *args, clock):
        super().__init__(*args, clock=clock)
        relative = self.policy.run_timeout_seconds
        if relative is not None:
            self.cutoff = min(self.cutoff, clock() + relative)

    def _project_call_request(self, call, cap, *, verifier=False):
        request = super()._project_call_request(call, cap, verifier=verifier)
        request.update(
            deadline_at=self.cutoff, **{PARENT_PROOF: parent_proof(self.run_id, self.epoch)}
        )
        if PUBLIC_MARKER in self.request:
            request[PUBLIC_MARKER] = self.request[PUBLIC_MARKER]
        return request

    def next_calls(self):
        self.expire_if_due()
        return super().next_calls()

    def next_session_operation(self):
        self.expire_if_due()
        return super().next_session_operation()

    def accept_session_root(self, action_id, response):
        self.expire_if_due()
        return super().accept_session_root(action_id, response)

    def accept_session(self, action_id, response):
        self.expire_if_due()
        return super().accept_session(action_id, response)

    def accept_parent_completion(self, action_id, response):
        self.expire_if_due()
        return super().accept_parent_completion(action_id, response)


class CodingDeadlineParentState(DeadlineParentState):
    def expire_if_due(self):
        # Establish the original Registry/namespace proof before closing a root
        # that expired while it was queued. Admission itself grants no child work.
        if self.composition_admission is None:
            return False
        return super().expire_if_due()

    def _cancel_for_deadline(self):
        from .temporal_coding_composition_state import request_parent_stop

        request_parent_stop(self, terminal_state="cancelled", reason={"code": "deadline_exceeded"})

    def next_parent_completion_operation(self):
        self.expire_if_due()
        if self.composition_stop_intent is not None:
            return None
        return super().next_parent_completion_operation()


class _DeadlineWorkflow:
    def _initialize_deadline(self, accepted, info, state_type, workflow_type, *extra):
        try:
            _validate_start(accepted, info, workflow_type)
            self.state = state_type(
                info.workflow_id,
                accepted["scope"],
                accepted["command_id"],
                accepted["request"],
                accepted["manifest"],
                info.run_id,
                *extra,
                clock=workflow.time,
            )
        except RalfError as exc:
            raise ApplicationError(
                "Absolute deadline admission refused", type=exc.code, non_retryable=True
            ) from None
        self._initialize_timing()
        self.wake_revision = 0
        self._check_session_parent(info)
        coding = coding_supported(self.state.manifest)
        session_deployment = (
            self.state.manifest.get("deployment_admission_protocol", {}).get("version") == 4
        )
        if coding and not session_deployment:
            self._check_composition_parent(info)
        self._initialize_deployment(accepted, info)
        if coding and session_deployment:
            self._check_composition_parent(info)

    async def _absolute_timer(self):
        while self.state.state not in TERMINAL and self.state.state != "cancelling":
            if self.state.expire_if_due():
                self.wake_revision += 1
                return
            await workflow.sleep(min(86400, self.state.cutoff - workflow.time()))

    async def _run_with_deadline(self, run, accepted):
        self.state.expire_if_due()
        timer = asyncio.create_task(self._absolute_timer())
        try:
            await run(accepted)
        finally:
            timer.cancel()
            await asyncio.gather(timer, return_exceptions=True)


def _coding_start(accepted):
    # An older Worker expects a top-level request and cannot execute this envelope.
    request = accepted[CODING_START]
    fields = {"scope", "command_id", "manifest", "activity_timeout", CODING_START}
    if type(request) is dict and PUBLIC_MARKER in request:
        fields.add("deployment_admission")
    if type(request) is not dict or not fields <= set(accepted) <= fields | {"depth"}:
        raise ApplicationError(
            "Invalid Coding deadline start", type="validation_error", non_retryable=True
        )
    return {
        **{key: value for key, value in accepted.items() if key != CODING_START},
        "request": request,
    }


def _check_ordinary_start(accepted):
    request = accepted.get("request")
    if type(request) is dict and PUBLIC_MARKER in request:
        raise ApplicationError(
            "Original Coding deadline start envelope is required",
            type="definition_mismatch",
            non_retryable=True,
        )


@workflow.defn(name=WORKFLOW_NAME)
class TemporalCodingDeadlineWorkflow(_DeadlineWorkflow, TemporalRunWorkflow):
    @workflow.init
    def __init__(self, accepted: dict):
        if CODING_START not in accepted:
            _check_ordinary_start(accepted)
            super().__init__(accepted)
            return
        self._initialize_deadline(
            _coding_start(accepted), workflow.info(), CodingDeadlineRunState, WORKFLOW_NAME
        )

    @workflow.run
    async def run(self, accepted: dict) -> None:
        if CODING_START not in accepted:
            await super().run(accepted)
            return
        await self._run_with_deadline(super().run, _coding_start(accepted))

    async def _execute_activity(self, name, request, **options):
        try:
            return await super()._execute_activity(name, request, **options)
        finally:
            if isinstance(self.state, CodingDeadlineRunState):
                self.state.expire_if_due()

    async def _deadline(self, seconds):
        # The timed Coding state already selected the earlier host and caller cutoff.
        if not isinstance(self.state, CodingDeadlineRunState):
            await super()._deadline(seconds)


@workflow.defn(name=PARENT_WORKFLOW_NAME)
class TemporalCodingDeadlineParentWorkflow(_DeadlineWorkflow, TemporalParentWorkflow):
    @workflow.init
    def __init__(self, accepted: dict):
        if CODING_START not in accepted:
            _check_ordinary_start(accepted)
            super().__init__(accepted)
            return
        self._initialize_deadline(
            _coding_start(accepted),
            workflow.info(),
            CodingDeadlineParentState,
            PARENT_WORKFLOW_NAME,
            accepted.get("depth", 0),
        )

    @workflow.run
    async def run(self, accepted: dict) -> None:
        if CODING_START not in accepted:
            await super().run(accepted)
            return
        if not ROUTING_ACTIVE.get():
            raise ApplicationError(
                "Coding deadline parent requires its registered routing",
                type="definition_mismatch",
                non_retryable=True,
            )
        await self._run_with_deadline(super().run, _coding_start(accepted))

    async def _absolute_timer(self):
        await workflow.wait_condition(
            lambda: (
                self.state.composition_admission is not None
                or self.state.state in TERMINAL
                or self.state.state == "cancelling"
            )
        )
        await super()._absolute_timer()

    async def _activity(self, name, request, activity_timeout):
        if not isinstance(self.state, CodingDeadlineParentState):
            return await super()._activity(name, request, activity_timeout)
        self.state.expire_if_due()
        if name == SELECTION_ACTIVITY and self.state.composition_stop_intent is not None:
            return {"ok": False, "code": "deadline_exceeded"}
        try:
            return await super()._activity(name, request, activity_timeout)
        finally:
            self.state.expire_if_due()

    async def _deadline(self, seconds):
        if not isinstance(self.state, CodingDeadlineParentState):
            await super()._deadline(seconds)


@workflow.defn(name=WORKFLOW)
class TemporalAbsoluteDeadlineWorkflow(_DeadlineWorkflow, TemporalRunWorkflow):
    @workflow.init
    def __init__(self, accepted: dict):
        self._initialize_native_deadline(accepted, WORKFLOW)

    def _initialize_native_deadline(self, accepted, workflow_type):
        info = workflow.info()
        self._initialize_deadline(accepted, info, DeadlineRunState, workflow_type)
        self._check_node_parent(info)

    @workflow.run
    async def run(self, accepted: dict) -> None:
        await self._run_with_deadline(super().run, accepted)

    async def _execute_activity(self, name, request, **options):
        try:
            return await super()._execute_activity(name, request, **options)
        finally:
            self.state.expire_if_due()


@workflow.defn(name=CHILD_WORKFLOW)
class TemporalAbsoluteDeadlineChildWorkflow(TemporalAbsoluteDeadlineWorkflow):
    @workflow.init
    def __init__(self, accepted: dict):
        self._initialize_native_deadline(accepted, CHILD_WORKFLOW)

    @workflow.run
    async def run(self, accepted: dict) -> None:
        await super().run(accepted)


@workflow.defn(name=PARENT_WORKFLOW)
class TemporalAbsoluteDeadlineParentWorkflow(_DeadlineWorkflow, TemporalParentWorkflow):
    @workflow.init
    def __init__(self, accepted: dict):
        self._initialize_deadline(
            accepted,
            workflow.info(),
            DeadlineParentState,
            PARENT_WORKFLOW,
            accepted.get("depth", 0),
        )

    @workflow.run
    async def run(self, accepted: dict) -> None:
        if not ROUTING_ACTIVE.get():
            raise ApplicationError(
                "Deadline parent requires its registered child routing",
                type="definition_mismatch",
                non_retryable=True,
            )
        await self._run_with_deadline(super().run, accepted)

    async def _activity(self, name, value, activity_timeout):
        self.state.expire_if_due()
        if name == SELECTION_ACTIVITY and self.state.state in TERMINAL:
            return {"ok": False, "code": "deadline_exceeded"}
        try:
            return await super()._activity(name, value, activity_timeout)
        finally:
            self.state.expire_if_due()
