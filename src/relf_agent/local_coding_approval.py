"""The original SQLite Run owns the single-use Codex file decision."""

import copy
import time

from .errors import AuthorizationDenied
from .types import digest

CONTROL = "coding_file_approval"
EVENTS = frozenset(
    {
        "coding_file_approval_requested",
        "coding_file_approval_decided",
        "coding_file_approval_dispatching",
        "coding_file_approval_submitted",
    }
)


def grant_start(state, action, runner, method, params, binding):
    """Persist the actual opt-in policy while reusing the original startup gate."""
    from .codex_file_approval import native_policy
    from .coding_execution_rules import grant

    if params.get("approvalPolicy") != native_policy():
        raise AuthorizationDenied("Coding file approval requires its fixed native policy")
    view = state
    prior = state["grants"].get(method)
    if prior is not None:
        if prior["params"] != params:
            raise AuthorizationDenied("Native startup policy differs from the original grant")
        view = {
            **state,
            "grants": {
                **state["grants"],
                method: {**prior, "params": {**prior["params"], "approvalPolicy": "never"}},
            },
        }
    result = grant(view, action, runner, method, {**params, "approvalPolicy": "never"}, binding)
    result["params"] = copy.deepcopy(params)
    if result["execute"]:
        state["grants"][method]["params"] = copy.deepcopy(params)
    return result


def _active(engine, run, action, state):
    return (
        engine._coding_cleanup_token is None
        and run["id"] in engine._active
        and run["state"] == "running"
        and action["status"] == "executing"
        and state["pending_stop"] is True
        and state["fenced"] is False
        and "cancel" not in state
        and state["request"]["dispatch"]["execution_epoch"] == engine.owner
    )


def _emit(engine, run, action, label):
    engine._commit(run, "coding_file_approval_" + label, {"action_id": action["id"]})


def _target(request_digest, owner, state, evidence_digest, expires_at):
    return digest(
        {
            "action": request_digest,
            "connection": owner["file_approval_epoch"],
            "environment": state["prepared"]["generation"],
            "evidence": evidence_digest,
            "expires_at": expires_at,
        }
    )


def request(authority, owner, thread, turn, preview, evidence_digest):
    engine = authority._engine
    with engine.store.transaction():
        run, action, state, handler = authority._current()
        intent = authority.check(owner["envelope"], handler.identity)
        expires_at = owner["file_approval_deadline"]
        if (
            not _active(engine, run, action, state)
            or handler.identity.get("native_file_approval") != 1
            or "file_approval" in state
            or state["turn"] != {"thread_id": thread, "turn_id": turn}
            or expires_at <= time.time()
        ):
            raise AuthorizationDenied("Native file approval requires the current original Turn")
        target = _target(intent["request_digest"], owner, state, evidence_digest, expires_at)
        state["file_approval"] = {
            "digest": target,
            "files": copy.deepcopy(preview),
            "expires_at": expires_at,
            "decision": None,
            "send": "not_started",
        }
        _emit(engine, run, action, "requested")
    return target


def _unexpired(record):
    return record["expires_at"] > time.time()


def decide(engine, run, action, target, approved):
    state = action.get("delegated_execution", {})
    record = state.get("file_approval")
    if record is None or record["digest"] != target:
        return None
    if (
        record["decision"] is not None
        or not _active(engine, run, action, state)
        or not _unexpired(record)
    ):
        return {"rejected": True, "reason": "target_closed"}
    from .codex_file_approval_runner import CodexFileApprovalRunner
    from .local_delegated_coding import LocalCodingAuthority

    authority = LocalCodingAuthority(engine, run["id"], action["id"])
    _, _, _, handler = authority._current()
    runner = handler.runner
    if type(runner) is not CodexFileApprovalRunner or not runner._file_request_live(target):
        return {"rejected": True, "reason": "target_closed"}
    record["decision"] = approved
    _emit(engine, run, action, "decided")
    return {"state_revision": run["revision"]}


def read_decision(authority, target):
    # Waiting is observational. Admission is checked again just before writing.
    run = authority._engine._authorized(authority._run_id)
    action = next(a for a in run["actions"] if a["id"] == authority._action_id)
    state = action["delegated_execution"]
    record = state["file_approval"]
    if (
        not _active(authority._engine, run, action, state)
        or record["digest"] != target
        or not _unexpired(record)
    ):
        raise AuthorizationDenied("Original file approval expired or closed")
    return record["decision"]


def consume(owner, target, transport, event):
    from .codex_file_approval import FileApprovalTransport, verify_workspace
    from .codex_file_approval_runner import CodexFileApprovalRunner
    from .local_delegated_coding import LocalCodingAuthority

    authority = owner["authority"]
    if type(authority) is not LocalCodingAuthority or type(transport) is not FileApprovalTransport:
        raise AuthorizationDenied("Native file reply requires the original Local authority")
    engine = authority._engine
    with engine.store.transaction():
        run, action, state, handler = authority._current()
        intent = authority.check(owner["envelope"], handler.identity)
        runner = handler.runner
        record = state["file_approval"]
        if (
            record["digest"] != target
            or type(runner) is not CodexFileApprovalRunner
            or runner._active is not owner
            or owner["transport"] is not transport
            or owner["file_approval_event"] is not event
            or not runner._file_request_live(target)
            or not _active(engine, run, action, state)
            or not _unexpired(record)
            or type(record["decision"]) is not bool
            or record["send"] != "not_started"
        ):
            raise AuthorizationDenied("Native file reply lacks an original one-use decision")
        turn = state["turn"]
        preview, evidence = transport.file_request(event, turn["thread_id"], turn["turn_id"])
        if preview != record["files"] or target != _target(
            intent["request_digest"], owner, state, evidence, record["expires_at"]
        ):
            raise AuthorizationDenied("Native file proposal differs from its original approval")
        verify_workspace(owner["environment"].identity["root"]["path"], preview)
        record["send"] = "dispatching"
        _emit(engine, run, action, "dispatching")
        return record["decision"]


def note_submitted(authority, target):
    engine = authority._engine
    with engine.store.transaction():
        run, action, state, _ = authority._current()
        record = state["file_approval"]
        if record["digest"] != target or record["send"] != "dispatching":
            raise AuthorizationDenied("Native file approval submission differs from its grant")
        record["send"] = "submitted"
        _emit(engine, run, action, "submitted")


def projection(action, run_state):
    state = action.get("delegated_execution", {})
    record = state.get("file_approval")
    if record is None:
        return None
    decision = record["decision"]
    closed = (
        run_state != "running"
        or action["status"] != "executing"
        or state["fenced"]
        or "cancel" in state
        or not _unexpired(record)
    )
    progress = record["send"]
    if progress == "not_started":
        progress = "closed" if closed else "pending" if decision is None else "decided"
    elif progress == "dispatching" and closed:
        progress = "delivery_unknown"
    return {
        "digest": record["digest"],
        "files": record["files"],
        "expires_at": record["expires_at"],
        "state": progress,
        "decision": None if decision is None else "approved" if decision else "rejected",
    }
