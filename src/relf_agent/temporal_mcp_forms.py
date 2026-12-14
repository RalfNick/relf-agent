"""Pure History ownership of explicitly selected HTTP MCP form rounds."""

from .errors import DefinitionMismatch, ValidationError
from .mcp_form_checkpoint import (
    MCPFormCheckpoint,
    form_input_record,
    form_policy_from_identity,
    validate_form_answers,
)
from .tool_sources import mcp_form_config
from .types import digest

PROTOCOL = "mcp_form_protocol"
ROUND = "mcp_form_round"
PENDING = "mcp_form_pending_id"
ADMIT = "admit_mcp_form_round"
ENDED_INVOCATION = "mcp_form_ended_invocation"

CLOSED = {"succeeded", "failed", "cancelled", "cancelling"}


def validate(manifest):
    tools = manifest.get("tools", {})
    configs = [mcp_form_config(tool.get("config")) for tool in tools.values()]
    policies = [config for config in configs if config is not None]
    if not policies and PROTOCOL not in manifest:
        return
    if (
        not policies
        or type(manifest.get(PROTOCOL)) is not int
        or manifest[PROTOCOL] != 1
        or (manifest.get("effect_journal") or {}).get("kind") != "postgres-effect-journal"
        or manifest.get("tool_executor") != {"kind": "python-tool-executor", "version": "1"}
        or "tool_execution_protocol" in manifest
        or "deployment_admission_protocol" in manifest
        or "stream_updates" in manifest
    ):
        raise ValidationError(
            "Temporal MCP forms require a PostgreSQL journal and the default ToolExecutor"
        )
    for config in policies:
        form_policy_from_identity(config)


def policy(state, action):
    return mcp_form_config(state.manifest["tools"][action["tool"]]["config"])


def activity_id(request):
    return request["attempt_id"] + ":mcp-form:" + str(request[ROUND]["number"])


def prepare(state, action, request):
    if state.manifest.get(PROTOCOL) != 1 or policy(state, action) is None:
        return request
    continuation = {"number": 0}
    pending_id = action.get(PENDING)
    if pending_id is not None:
        record = state.input_requests[pending_id]
        if record["state"] != "answered":
            raise DefinitionMismatch("MCP continuation lacks its original accepted reply")
        saved = state.mcp_form_checkpoints[pending_id]
        continuation = {"number": saved["round"], "checkpoint": saved, "answers": record["value"]}
    request = {**request, ROUND: continuation}
    state.mcp_form_intents[action["id"]] = {"digest": digest(request), "invocation": None}
    return request


def resume(state, action):
    if PENDING not in action:
        return None
    if state.manifest.get(PROTOCOL) != 1 or action["status"] != "ready":
        raise DefinitionMismatch("MCP continuation lost its original ready Action")
    action["status"] = action["attempts"][0]["status"] = "executing"
    state.active_action, state.state = action["id"], "running"
    request = prepare(state, action, state.envelope(action))
    state._emit(
        "mcp_form_continuation_intent",
        {
            "action_id": action["id"],
            "attempt_id": action["attempts"][0]["id"],
            "round": request[ROUND]["number"],
        },
    )
    return action, request


def admit(state, payload):
    state.authorize(payload.get("scope"))
    action_id = payload["action_id"]
    intent = getattr(state, "mcp_form_intents", {}).get(action_id)
    if (
        set(payload) != {"scope", "action_id", "request_digest", "invocation"}
        or type(payload["invocation"]) is not str
        or len(payload["invocation"]) != 32
        or intent is None
        or intent["digest"] != payload["request_digest"]
        or state.active_action != action_id
        or state.state in CLOSED
        or intent["invocation"] is not None
    ):
        return {"allowed": False}
    intent["invocation"] = payload["invocation"]
    state._emit("mcp_form_round_admitted", {"action_id": action_id})
    return {"allowed": True}


def accept_round_failure(state, action, request, code, *, response=None):
    action_id = action["id"]
    intent = state.mcp_form_intents.get(action_id)
    if (
        state.active_action != action_id
        or action["status"] != "executing"
        or intent is None
        or intent["digest"] != digest(request)
    ):
        return False
    invocation = intent["invocation"]
    if request[ROUND]["number"] == 0 and invocation is None:
        # Starting the journal or wire call requires a grant from this History.
        # Settlement clears the active intent before any delayed Update can claim it.
        state.accept_failure(
            action_id,
            {"ok": False, "code": "mcp_form_not_started", "dispatched": False},
            undispatched_usage={"dispatch": "mcp_form_not_started", "code": code},
        )
        return True
    if (
        response is not None
        and invocation is not None
        and response.get(ENDED_INVOCATION) == invocation
    ):
        state.operation_unknown(action_id, code, execution_stopped=True)
        return True
    return False


def _record(state, action, checkpoint, ordinal):
    from .temporal_user_input import proposal_digest

    return form_input_record(
        run_id=state.run_id,
        release_digest=state.release_digest,
        scope=state.scope,
        source={
            "action_id": action["id"],
            "node": action["node"],
            "proposal_digest": proposal_digest(action),
        },
        checkpoint=checkpoint,
        ordinal=ordinal,
    )


def _checkpoint(state, action, pending_id):
    return MCPFormCheckpoint.from_dict(
        state.mcp_form_checkpoints[pending_id],
        forms=form_policy_from_identity(policy(state, action)),
    )


def adopt(state, action_id, response):
    if "mcp_checkpoint" not in response:
        return False
    action = next(action for action in state.actions if action["id"] == action_id)
    try:
        intent = state.mcp_form_intents[action_id]
        if (
            response["ok"] is not True
            or state.active_action != action_id
            or action["status"] != "executing"
            or not intent["invocation"]
            or intent["digest"] != response.get("request_digest")
            or state.state in CLOSED
        ):
            raise DefinitionMismatch("MCP form response differs from its original dispatch")
        saved = response["mcp_checkpoint"]
        checkpoint = MCPFormCheckpoint.from_dict(
            saved, forms=form_policy_from_identity(policy(state, action))
        )
        previous = state.mcp_form_checkpoints.get(action.get(PENDING))
        if saved["round"] != (previous["round"] + 1 if previous else 1):
            raise DefinitionMismatch("MCP form response is out of sequence")
        record = _record(state, action, checkpoint, len(state.input_requests) + 1)
    except (KeyError, TypeError, DefinitionMismatch, ValidationError):
        state.operation_unknown(action_id, "mcp_form_unverified")
        # A completed Activity returned the response. The business effect is
        # still uncertain, while the awaited handler has ended.
        action.pop("execution_unconfirmed", None)
        return True
    pending_id = record["request"]["pending_id"]
    state.input_requests[pending_id] = record
    state.mcp_form_checkpoints[pending_id] = saved
    action[PENDING] = pending_id
    action["status"] = action["attempts"][0]["status"] = "waiting_input"
    state.active_action, state.state = None, "waiting_input"
    state._emit(
        "input_requested",
        {"pending_id": pending_id, "target_digest": record["request"]["target_digest"]},
    )
    return True


def check_record(state, action, record):
    request = record["request"]
    if not action or request["source"]["node"] != action["node"] or policy(state, action) is None:
        raise DefinitionMismatch("MCP input lost its original ToolAction")
    pending_id = request["pending_id"]
    if hasattr(state, "mcp_form_checkpoints"):
        checkpoint = _checkpoint(state, action, pending_id)
        if _record(state, action, checkpoint, request["ordinal"])["request"] != request:
            raise DefinitionMismatch("MCP input differs from the original checkpoint")
        if record["state"] == "answered":
            validate_form_answers(checkpoint, record["value"])
    if record["state"] == "pending" and (
        action.get(PENDING) != pending_id or action["status"] != "waiting_input"
    ):
        raise DefinitionMismatch("MCP input differs from its original pending Action")


def reply(state, action, answered):
    if (
        action.get(PENDING) != answered["request"]["pending_id"]
        or action["status"] != "waiting_input"
    ):
        raise DefinitionMismatch("MCP reply targets a different pending ToolAction")
    validate_form_answers(_checkpoint(state, action, action[PENDING]), answered["value"])
    action["status"] = "ready"


def retire(state):
    for action in state.actions:
        if PENDING not in action or action["status"] not in {"waiting_input", "ready"}:
            continue
        manifest = state.manifest["tools"][action["tool"]]
        if manifest["effect"] == "read_only":
            state._settle(action, {"dispatch": "form_cancelled"})
            action["status"] = "cancelled"
        else:
            if getattr(state, "mcp_form_round_evidence", False):
                state.operation_unknown(action["id"], "mcp_form_cancelled", execution_stopped=True)
            else:
                state.operation_unknown(action["id"], "mcp_form_cancelled")
                action.pop("execution_unconfirmed", None)
