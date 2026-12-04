"""Registered control observations/selection; no local scheduler or SQL authority."""

from dataclasses import asdict

from .dag_planning import DAGProposal, PlanningConclusion
from .errors import RalfError, ValidationError
from .orchestration_types import TeamRequest, TeamSelection
from .planning import CompleteVerifier, PlanningRequest, PlanProposal, Verification
from .temporal_parent_state import child_run_id
from .temporal_state import detached, validate_request
from .types import RunSnapshot, Scope, digest


class _RecordedCaller:
    def __init__(self, request, snapshot):
        self.request, self.snapshot = detached(request), detached(snapshot)

    async def call(self, call_id, member, input):
        if (
            call_id != "planner"
            or member != "@planner"
            or input != self.request
            or self.snapshot is None
        ):
            raise ValidationError("Planner may consume only its recorded managed child")
        value = detached(self.snapshot)
        value["pending"], value["actions"] = tuple(value["pending"]), tuple(value["actions"])
        return RunSnapshot(**value)


async def select(runtime, value):
    runtime.validate_release(value["runtime_manifest"])
    definition, kind = value["definition"], value["kind"]
    if kind == "team":
        request = TeamRequest(
            value["input"],
            definition.get("member_order", definition["members"])
            if "turns" in value
            else definition["members"],
            value["results"],
            definition["strategy_config"],
            completed_calls=value.get("completed_calls"),
            state=value.get("team_state"),
            turns=value.get("turns"),
            max_steps=definition.get("max_steps"),
        )
        result = runtime.teams[definition["strategy"]].select(request)
        if not isinstance(result, TeamSelection):
            from .temporal_activities import _close_lazy

            _close_lazy(result)
            raise ValidationError("Team strategy must return TeamSelection")
    else:
        request = PlanningRequest(**value["planning_request"])
        if kind == "plan":
            result = await runtime.planners[definition["planner"]].plan(
                request, _RecordedCaller(request.to_dict(), value.get("planner_snapshot"))
            )
            if not isinstance(result, (PlanProposal, DAGProposal, PlanningConclusion)):
                from .temporal_activities import _close_lazy

                _close_lazy(result)
                raise ValidationError("Planner must return a completed typed proposal")
        elif kind == "verify":
            verifier = runtime.verifiers[definition["verifier"]]
            result = (
                Verification("succeeded", value["dag_result"])
                if type(verifier) is CompleteVerifier and "dag_result" in value
                else verifier.verify(request)
            )
            if not isinstance(result, Verification):
                from .temporal_activities import _close_lazy

                _close_lazy(result)
                raise ValidationError("Verifier must return Verification")
        else:
            raise ValidationError("Unknown parent selection operation")
    runtime.validate_release(value["runtime_manifest"])
    return detached(result.to_dict())


async def control(runtime, client, value, info=None):
    if type(value) is dict and value.get("mode") == "scoped_manual":
        from .temporal_scoped_manual_recovery import verify

        return await verify(runtime, client, value, info)

    from .temporal_deployment_coding_state import selected as coding_selected
    from .temporal_deployment_control_transport import REQUEST_FIELDS, execute
    from .temporal_deployment_protocol import selected as deployment_selected

    if type(value) is dict and set(value) == REQUEST_FIELDS:
        return await execute(runtime, client, value, info)

    if deployment_selected(value["runtime_manifest"]):
        if coding_selected(value["runtime_manifest"]):
            from .temporal_deployment_coding_bridge import control as coding_control

            return await coding_control(runtime, client, value, info)
        from .temporal_deployment_execution import control as deployment_control

        return await deployment_control(runtime, client, value, info)
    if value["runtime_manifest"].get("binding_protocol") in (13, 15, 17, 19, 21, 23):
        from .temporal_coding_composition_control import control as composition_control

        return await composition_control(runtime, client, value, info)
    from .temporal import TemporalEngine

    runtime.validate_release(value["runtime_manifest"])
    mode, call = value["mode"], value["child"]
    scope = Scope(**value["scope"])
    if call["run_id"] != child_run_id(value["scope"], call["command_id"]):
        raise ValidationError("Child control identity mismatch")
    validate_request(call["request"], value["runtime_manifest"])
    engine = TemporalEngine(
        client, task_queue=value["task_queue"], release=value["runtime_manifest"], scope=scope
    )
    if mode == "register":
        await engine._guard("submit", call["command_id"], call["run_id"], call["request"])
        result = {"run_id": call["run_id"], "registered": True}
    elif mode == "observe":
        result = {
            **(
                await engine._view(call["run_id"], "diagnostics")
                if value["runtime_manifest"].get("model_history_protocol") == 2
                or value["runtime_manifest"].get("user_input_protocol") == 1
                else asdict(await engine.diagnostics(call["run_id"]))
            ),
            "scope": value["scope"],
        }
    elif mode == "recover" and value["runtime_manifest"]["kernel"] == "temporal-3":
        await engine.drive(call["run_id"], wait_seconds=0)
        result = {"run_id": call["run_id"], "recovery_requested": True}
    elif mode == "cancel":
        command = "ralf-parent-stop:" + digest([value["parent_id"], call["run_id"]])
        result = asdict(await engine.cancel(call["run_id"], command_id=command))
    else:
        raise ValidationError("Unknown child control operation")
    runtime.validate_release(value["runtime_manifest"])
    return detached(result)


def _record_control_failure(value, exc):
    """Observe static failure locations without changing a control result."""
    try:
        import logging

        from temporalio.exceptions import ApplicationError
        from temporalio.service import RPCStatusCode

        known_codes = {
            "ralf_error",
            "validation_error",
            "idempotency_conflict",
            "budget_exceeded",
            "capacity_exceeded",
            "completion_rejected",
            "agent_limit_exceeded",
            "authorization_denied",
            "definition_mismatch",
            "coordinator_busy",
            "not_found",
            "provider_error",
            "memory_backend_error",
            "runtime_closed",
            "execution_host_failed",
            "close_incomplete",
            "session_busy",
            "session_binding_mismatch",
        }
        mode = value.get("mode") if type(value) is dict else None
        if type(mode) is not str or mode not in {"register", "observe", "cancel", "recover"}:
            mode = "unknown"
        frames, trace = [], exc.__traceback__
        while trace is not None and len(frames) < 16:
            code = trace.tb_frame.f_code
            frames.append(
                {
                    "file": code.co_filename.replace("\\", "/").rsplit("/", 1)[-1][:128],
                    "function": code.co_name[:128],
                    "line": trace.tb_lineno,
                }
            )
            trace = trace.tb_next
        status = getattr(exc, "status", None)
        causes, seen, current = [], {id(exc)}, exc
        while len(causes) < 4:
            nested = getattr(current, "cause", None)
            if not isinstance(nested, BaseException):
                nested = current.__cause__
            if not isinstance(nested, BaseException) or id(nested) in seen:
                break
            seen.add(id(nested))
            code = (
                nested.code
                if isinstance(nested, RalfError)
                else nested.type
                if isinstance(nested, ApplicationError)
                else None
            )
            causes.append(
                {
                    "exception_module": type(nested).__module__[:128],
                    "exception_type": type(nested).__name__[:128],
                    "code": code if type(code) is str and code in known_codes else "unknown",
                }
            )
            current = nested
        detail = {
            "mode": mode,
            "exception_module": type(exc).__module__[:128],
            "exception_type": type(exc).__name__[:128],
            "rpc_status": status.name if isinstance(status, RPCStatusCode) else None,
            "frames": frames,
            "causes": causes,
        }
        logging.getLogger(__name__).warning(
            "Child control body failed: " + repr(detail),
            extra={"child_control_failure": detail},
        )
    except BaseException:
        # A broken logger or diagnostic accessor cannot change the original reply.
        pass


def registered_parent_activities(runtime, client):
    from temporalio import activity

    from .temporal_parent_state import CONTROL_ACTIVITY, SELECTION_ACTIVITY
    from .temporal_state import CONTEXT_ACTIVITY

    @activity.defn(name=CONTROL_ACTIVITY)
    async def child_control(value: dict) -> dict:
        try:
            return {"ok": True, "result": await control(runtime, client, value, activity.info())}
        except Exception as exc:
            response = {
                "ok": False,
                "code": exc.code if isinstance(exc, RalfError) else "child_control_failed",
            }
            if not isinstance(exc, RalfError):
                _record_control_failure(value, exc)
            return response

    from .temporal_coding_composition_control import ACTIVITY as COMPOSITION_ADMISSION_ACTIVITY

    @activity.defn(name=COMPOSITION_ADMISSION_ACTIVITY)
    async def composition_admission(value: dict) -> dict:
        from .temporal_coding_composition_control import root_admission

        try:
            return {
                "ok": True,
                "result": await root_admission(runtime, client, value, activity.info()),
            }
        except Exception as exc:
            return {
                "ok": False,
                "code": exc.code if isinstance(exc, RalfError) else "composition_admission_failed",
            }

    @activity.defn(name=SELECTION_ACTIVITY)
    async def selection(value: dict) -> dict:
        try:
            return {"ok": True, "result": await select(runtime, value)}
        except Exception as exc:
            return {
                "ok": False,
                "code": exc.code if isinstance(exc, RalfError) else "selection_failed",
            }

    @activity.defn(name=CONTEXT_ACTIVITY)
    async def context(value: dict) -> dict:
        from .temporal_session_activities import validate_tree_activity

        if "context_read_protocol" in value["runtime_manifest"]:
            from .temporal_context_read_activities import callbacks

            guard, ended = callbacks(client, value, activity.info())
            return await runtime.prepare_context(value, dispatch_guard=guard, on_end=ended)
        await validate_tree_activity(client, value, workflow_id=activity.info().workflow_id)
        result = await runtime.prepare_context(value)
        await validate_tree_activity(client, value, workflow_id=activity.info().workflow_id)
        return result

    from .temporal_parent_completion_state import ACTIVITY as PARENT_COMPLETION_ACTIVITY

    @activity.defn(name=PARENT_COMPLETION_ACTIVITY)
    async def parent_completion(value: dict) -> dict:
        return await runtime.verify_parent_completion(value)

    return [
        child_control,
        selection,
        context,
        *([parent_completion] if runtime.parent_completion_policies else []),
        *(
            [composition_admission]
            if runtime.orchestration_release.get("binding_protocol") in (13, 15, 17, 19, 21, 23)
            else []
        ),
    ]
