"""One History-admitted MCP transport round with the original effect journal."""

import uuid

from .errors import DefinitionMismatch, ValidationError
from .mcp_form_checkpoint import MCPFormCheckpoint, form_policy_from_identity
from .temporal_mcp_forms import ADMIT, ENDED_INVOCATION, PROTOCOL, ROUND, activity_id
from .tool_sources import execute_mcp_form, mcp_form_config
from .types import digest


async def execute(runtime, client, request, info, tree_guard):
    from .temporal_activities import _code, _completed_none, _journal_begin

    round_data = request[ROUND]
    continuing = round_data.get("number") != 0
    started, admission_requested = continuing, False
    admitted_invocation = None
    try:
        await tree_guard(request)
        if (
            client is None
            or request["runtime_manifest"].get(PROTOCOL) != 1
            or info.workflow_id != request["run_id"]
            or info.activity_id != activity_id(request)
        ):
            raise DefinitionMismatch("MCP round Activity differs from its original Workflow")
        envelope, tool = runtime._envelope(request)
        policy = form_policy_from_identity(mcp_form_config(tool.spec.config))
        number = round_data["number"]
        if type(number) is not int or not 0 <= number <= policy.max_rounds:
            raise ValidationError("Invalid MCP continuation round number")
        checkpoint, answers = None, None
        if continuing:
            if set(round_data) != {"number", "checkpoint", "answers"}:
                raise ValidationError("Invalid MCP continuation evidence")
            checkpoint = MCPFormCheckpoint.from_dict(round_data["checkpoint"], forms=policy)
            if checkpoint.to_dict()["round"] != number:
                raise DefinitionMismatch("MCP continuation differs from its original round")
            answers = round_data["answers"]
        elif set(round_data) != {"number"}:
            raise ValidationError("Initial MCP round does not accept continuation data")
        request_digest = digest(request)
        invocation = uuid.uuid4().hex
        admission_requested = True
        grant = await client.get_workflow_handle(
            request["run_id"], run_id=info.workflow_run_id
        ).execute_update(
            ADMIT,
            {
                "scope": request["scope"],
                "action_id": request["action_id"],
                "request_digest": request_digest,
                "invocation": invocation,
            },
            id="mcp-form:" + invocation,
        )
        if grant != {"allowed": True}:
            return {"ok": False, "code": "mcp_form_not_admitted", "dispatched": True}
        admitted_invocation = invocation
        if continuing:
            observation = await runtime.journal.mcp_form_observation(envelope)
        else:
            begun = _journal_begin(await runtime.journal.begin(envelope))
            if begun.get("blocked"):
                return {
                    "ok": False,
                    "code": "prior_effect_unknown",
                    "dispatched": False,
                    "blocked": True,
                    "prior": begun["prior"],
                }
            observation = begun.get("observation")
            if observation is None and not begun["execute"]:
                return {"ok": False, "code": "effect_outcome_unknown", "dispatched": True}
        if observation is not None:
            return {"ok": True, "result": observation.result, "source": observation.source}
        runtime.validate_release(request["runtime_manifest"])
        started = True
        result = await execute_mcp_form(runtime.executor, envelope, checkpoint, answers)
        if type(result) is MCPFormCheckpoint:
            return {
                "ok": True,
                "mcp_checkpoint": result.to_dict(),
                "request_digest": request_digest,
            }
        _completed_none(await runtime.journal.received(envelope, result), "EffectJournal.received")
        return {"ok": True, "result": result.result, "source": result.source}
    except Exception as exc:
        return {
            "ok": False,
            "code": _code(exc, "tool_error"),
            "dispatched": started or admission_requested,
            **({ENDED_INVOCATION: admitted_invocation} if admitted_invocation is not None else {}),
        }
