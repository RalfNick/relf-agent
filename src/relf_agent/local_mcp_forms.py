"""Adopt HTTP MCP form evidence in the original Local Run transaction."""

from .errors import DefinitionMismatch, ValidationError
from .mcp_form_checkpoint import (
    MCPFormCheckpoint,
    form_input_record,
    form_policy_from_identity,
    validate_form_answers,
)
from .tool_sources import ToolSourceError, mcp_form_config

SOURCE = "mcp-form"
CHECKPOINTS = "mcp_form_checkpoints"
PENDING = "mcp_form_pending_id"


def policy_for(engine, run, action):
    manifest = engine._step_manifest(run, action["node"])["tools"][action["tool"]]
    config = mcp_form_config(manifest["config"])
    if config is None:
        raise DefinitionMismatch("MCP checkpoint lost its original form policy")
    return form_policy_from_identity(config)


def _request(engine, run, action, checkpoint, ordinal):
    from .local_user_input import _authority, _tool_source

    owner = _authority(engine, run)
    return form_input_record(
        run_id=owner["id"],
        release_digest=owner["release_digest"],
        scope=owner["scope"],
        source=_tool_source(engine, run, action),
        checkpoint=checkpoint,
        ordinal=ordinal,
    )


def _checkpoint(engine, run, action, pending_id):
    return MCPFormCheckpoint.from_dict(
        run[CHECKPOINTS][pending_id], forms=policy_for(engine, run, action)
    )


def validate_records(engine, run, journal):
    # The opaque token lives outside the public Action and PendingInput.
    records = [value for value in journal.values() if value["request"]["source"]["kind"] == SOURCE]
    checkpoints = run.get(CHECKPOINTS, {})
    if type(checkpoints) is not dict or set(checkpoints) != {
        record["request"]["pending_id"] for record in records
    }:
        raise DefinitionMismatch("MCP form journal lost its original checkpoint evidence")
    last = {}
    try:
        for record in sorted(records, key=lambda value: value["request"]["ordinal"]):
            request = record["request"]
            action_id = request["source"]["action_id"]
            action = next(action for action in run["actions"] if action["id"] == action_id)
            pending_id = request["pending_id"]
            checkpoint = _checkpoint(engine, run, action, pending_id)
            previous = last.get(action_id)
            number = checkpoint.to_dict()["round"]
            if number != (previous[0] + 1 if previous else 1) or (
                previous and previous[1]["state"] != "answered"
            ):
                raise DefinitionMismatch("MCP form rounds are out of order")
            if request != _request(engine, run, action, checkpoint, request["ordinal"])["request"]:
                raise DefinitionMismatch("MCP form evidence differs from the original request")
            if record["state"] == "answered":
                validate_form_answers(checkpoint, record["value"])
            last[action_id] = (number, record)
        for action in run["actions"]:
            if action["id"] not in last:
                if PENDING in action:
                    raise DefinitionMismatch("MCP Action lost its pending input")
                continue
            _, record = last[action["id"]]
            if (
                action.get(PENDING) != record["request"]["pending_id"]
                or len(action["attempts"]) != 1
                or (record["state"] == "pending") != (action["status"] == "waiting_input")
            ):
                raise DefinitionMismatch("MCP Action differs from its original form wait")
    except (KeyError, TypeError, StopIteration, ToolSourceError, ValidationError) as exc:
        raise DefinitionMismatch("MCP form journal has invalid original evidence") from exc


def adopt(engine, run_id, context, checkpoint):
    with engine.store.transaction():
        run = engine._authorized(run_id)
        if run["state"] in {"cancelling", "cancelled", "failed", "succeeded"}:
            raise ValidationError("Closed Run cannot park a new MCP form")
        engine._check_release(run)
        action = next(item for item in run["actions"] if item["id"] == context.action_id)
        attempt = action["attempts"][-1]
        if action["status"] != "executing" or attempt["id"] != context.attempt_id:
            raise DefinitionMismatch("MCP form differs from its original executing attempt")
        journal = run.setdefault("input_requests", {})
        record = _request(engine, run, action, checkpoint, len(journal) + 1)
        pending_id = record["request"]["pending_id"]
        journal[pending_id] = record
        run.setdefault(CHECKPOINTS, {})[pending_id] = checkpoint.to_dict()
        action[PENDING], action["status"], attempt["status"] = (
            pending_id,
            "waiting_input",
            "waiting_input",
        )
        run["state"] = "waiting_input"
        engine._commit(run, "input_requested", {"pending_id": pending_id})


def continuation(engine, run, action):
    pending_id = action.get(PENDING)
    if pending_id is None:
        return None
    record = run["input_requests"][pending_id]
    if action["status"] != "ready" or record["state"] != "answered":
        raise DefinitionMismatch("MCP continuation lacks its original accepted reply")
    return _checkpoint(engine, run, action, pending_id), record["value"]


def apply_reply(engine, run, record, action):
    if (
        action["status"] != "waiting_input"
        or action.get(PENDING) != record["request"]["pending_id"]
    ):
        raise DefinitionMismatch("MCP form reply targets a different pending Action")
    checkpoint = _checkpoint(engine, run, action, action[PENDING])
    validate_form_answers(checkpoint, record["value"])
    action["status"] = "ready"


def retire_parked(engine, run):
    for action in run.get("actions", ()):
        if PENDING not in action or action["status"] not in {"waiting_input", "ready"}:
            continue
        manifest = engine._step_manifest(run, action["node"])["tools"][action["tool"]]
        attempt = action["attempts"][-1]
        if manifest["effect"] == "read_only":
            action["status"] = attempt["status"] = "cancelled"
            engine.store.settle(attempt["id"], manifest["cost"], {"dispatch": "form_cancelled"})
        else:
            action["status"], attempt["status"] = "outcome_unknown", "unknown"
            engine.store.mark_unknown(attempt["id"])
