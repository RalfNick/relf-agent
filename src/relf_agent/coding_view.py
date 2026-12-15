"""Display-only projections of the original Coding Action and its event cursor."""

import re

from .binding_manifests import step_manifest
from .event_records import EventEnvelope
from .local_coding_approval import EVENTS as FILE_APPROVAL_EVENTS
from .local_coding_approval import projection as file_approval_projection
from .types import RunEvent

_ACTION_ID = re.compile(r"[a-f0-9]{32}")
_SHA256 = re.compile(r"[a-f0-9]{64}")
_FILE_NAME = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*")
_DIAGNOSTIC_ERRORS = frozenset(
    {"runner_unavailable", "runner_outcome_unknown", "close_incomplete", "execution_host_failed"}
)
_RECEIPTS = frozenset(
    {
        "prepared",
        "thread",
        "turn",
        "observation",
        "stop",
        "result_candidate",
        "error",
        "create_not_dispatched",
    }
)


def _artifact_preview(candidate):
    artifacts = candidate.get("artifacts")
    if type(artifacts) is not list or len(artifacts) > 64:
        return None
    files, omitted = [], 0
    for artifact in artifacts:
        if type(artifact) is not dict:
            omitted += 1
            continue
        path, size, checksum = (artifact.get(key) for key in ("path", "size", "sha256"))
        if (
            type(path) is not str
            or len(path) > 256
            or any(_FILE_NAME.fullmatch(part) is None for part in path.split("/"))
            or type(size) is not int
            or not 0 <= size <= 4 * 1024 * 1024
            or type(checksum) is not str
            or _SHA256.fullmatch(checksum) is None
        ):
            omitted += 1
            continue
        files.append({"path": path, "size": size, "sha256": checksum})
    return {"kind": "artifact_manifest", "files": files, "omitted": omitted}


def _action_view(action, state):
    if state.get("result_candidate") is not None:
        progress = "result_recorded"
    elif "stop" in state:
        progress = "stop_recorded"
    elif "turn" in state:
        progress = "turn_started"
    elif "thread" in state:
        progress = "thread_started"
    elif "prepared" in state:
        progress = "environment_prepared"
    elif "delegated_execution" in action:
        progress = "dispatch_recorded"
    else:
        progress = "proposed"

    stop = state.get("stop", {})
    fenced = (
        state.get("fenced") is True
        and state.get("pending_stop") is False
        and all(stop.get(key) is True for key in ("stopped", "retired", "fenced"))
        and all(stop.get(key) is False for key in ("running", "container_present"))
    )
    if fenced:
        stop_state = "fenced"
    elif "prepare" in state.get("grants", {}):
        stop_state = "unconfirmed"
    else:
        stop_state = "not_started"

    code = state.get("error", {}).get("code")
    candidate = state.get("result_candidate")
    return {
        "action_id": action["id"],
        "approval": (
            "waiting"
            if action["status"] == "waiting_approval"
            else "approved"
            if action.get("approved") is True
            else "not_granted"
        ),
        "progress": progress,
        "error_code": code if type(code) is str and code in _DIAGNOSTIC_ERRORS else None,
        "effect": {
            "pending": "pending",
            "confirmed": "confirmed",
            "unknown": "unknown",
        }.get(state.get("effect_case")),
        "stop": {
            "state": stop_state,
            "transport_closed": True if fenced and stop.get("transport_closed") is True else None,
            "cancel_requested": "cancel" in state,
        },
        "changes": _artifact_preview(candidate)
        if (
            fenced
            and type(candidate) is dict
            and action["status"] == "completed"
            and action.get("result") == candidate
        )
        else None,
    }


def coding_status(snapshot, manifest):
    """Only the bounded Local Codex projection is available from these records."""
    actions = []
    if manifest.get("delegated_execution_protocol") == 1:
        for action in snapshot.actions:
            if action["kind"] != "tool" or not _ACTION_ID.fullmatch(action["id"]):
                continue
            tool = step_manifest(manifest, action["node"])["tools"].get(action["tool"], {})
            runner = tool.get("config", {}).get("delegated_runner", {}).get("runner", {})
            if runner.get("kind") == "codex-coding-runner":
                item = _action_view(action, action.get("delegated_execution", {}))
                if runner.get("native_file_approval") == 1:
                    item["file_approval"] = file_approval_projection(action, snapshot.state)
                actions.append(item)
    return {"run_id": snapshot.run_id, "state": snapshot.state, "actions": actions}


def coding_progress(envelope):
    """Reuse the original cursor and copy only fixed evidence labels."""
    event = envelope.event
    if event.kind not in FILE_APPROVAL_EVENTS and event.kind not in {
        "delegated_receipt_adopted",
        "delegated_effect_confirmed",
        "delegated_execution_error",
    }:
        return None
    action_id = event.data.get("action_id")
    if type(action_id) is not str or _ACTION_ID.fullmatch(action_id) is None:
        return None
    data = {"action_id": action_id}
    if event.kind == "delegated_receipt_adopted":
        kind = event.data.get("kind")
        if type(kind) is not str or kind not in _RECEIPTS:
            return None
        data["kind"] = kind
    return EventEnvelope(envelope.cursor.scope, RunEvent(event.run_id, event.seq, event.kind, data))
