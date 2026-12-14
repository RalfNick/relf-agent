"""Claude evidence in the original Local delegated Action transaction."""

import copy

from .claude_readonly_worker import validate_result
from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .sandbox import native_identity

KIND = "claude-readonly-runner"
START = "claude/start"


def grant(state, runner, method, params, binding, envelope):
    request = runner._request(envelope)
    if (
        method != START
        or params != runner._locator(envelope, request)
        or binding
        != {
            "request": state["request"],
            "runner": runner.identity,
            "dispatch": state["request"]["dispatch"],
        }
        or "cancel" in state
    ):
        raise AuthorizationDenied("Claude requires its original fixed Sandbox request")
    value = {
        "method": method,
        "params": copy.deepcopy(params),
        "binding": copy.deepcopy(binding),
        "request": copy.deepcopy(state["request"]),
        "execute": False,
    }
    prior = state["grants"].get(method)
    if prior is not None:
        if prior != value:
            raise DefinitionMismatch("Claude original submission cannot be replaced")
        return value
    state["grants"][method] = copy.deepcopy(value)
    state.update(phase="claude_submitted", pending_stop=True, fenced=False)
    return {**value, "execute": True}


def adopt(state, kind, evidence):
    if kind == "error":
        state["error"] = copy.deepcopy(evidence)
    elif kind == "stop":
        start = state["grants"].get(START)
        if (
            start is None
            or set(evidence) != {"invocation_id", "native_id", "stopped", "retired", "fenced"}
            or evidence.get("invocation_id") != start["params"]["invocation_id"]
            or not all(evidence.get(field) is True for field in ("stopped", "retired", "fenced"))
        ):
            raise ValidationError("Claude stop requires original verified Sandbox retirement")
        native_identity(evidence["native_id"])
        if state.get("stop", evidence) != evidence:
            raise DefinitionMismatch("Claude stop locator differs from original native evidence")
        state.update(stop=copy.deepcopy(evidence), pending_stop=False, fenced=True)
    elif kind == "result_candidate":
        if (
            state["pending_stop"]
            or not state["fenced"]
            or "stop" not in state
            or "cancel" in state
            or set(evidence) != {"result"}
        ):
            raise ValidationError("Claude result requires original completed retirement")
        value = validate_result(evidence["result"])
        if state.get("result_candidate", value) != value:
            raise DefinitionMismatch("Claude candidate differs from original evidence")
        state["result_candidate"] = value
    else:
        raise ValidationError("Unsupported Claude native evidence")
    state["phase"] = kind
