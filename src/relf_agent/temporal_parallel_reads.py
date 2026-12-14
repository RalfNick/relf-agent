"""Bounded read operations and ordered Tool result adoption in native Run History."""

from .approval_feedback import tool_pending
from .errors import DefinitionMismatch
from .temporal_node_capacity import (
    PARALLEL_PROTOCOL,
    fail_unadmitted,
    parallel_selected,
    retry_operation,
)
from .temporal_tool_execution_state import prepare

_CLOSED = {"succeeded", "failed", "cancelled", "cancelling"}


def supports_journal(journal):
    if journal is None:
        return True
    from .temporal_journal import PostgresEffectJournal

    return type(journal) is PostgresEffectJournal


def validate_registration(manifest):
    if "parallel_read_tools" not in manifest:
        if PARALLEL_PROTOCOL in manifest:
            raise DefinitionMismatch("Temporal parallel read capacity requires its original tools")
        return
    names = manifest["parallel_read_tools"]
    tools = manifest["tools"]
    policy = manifest.get("execution_policy")
    width = policy.get("max_parallel_read_tools") if type(policy) is dict else None
    owner = manifest.get("tool_execution_protocol", {}).get("owner", {})
    capacity = owner.get("max_calls")
    journal = manifest.get("effect_journal")
    if (
        type(width) is not int
        or not 2 <= width <= 32
        or (
            not parallel_selected(manifest)
            if PARALLEL_PROTOCOL in manifest
            else owner.get("kind") != "tool-execution-owner"
        )
        or type(capacity) is not int
        or capacity < width
        or journal is not None
        and (
            type(journal) is not dict
            or journal.get("kind") != "postgres-effect-journal"
            or journal.get("version") != "1"
        )
        or manifest.get("policy", {}).get("kind") != "allow-all"
        or type(names) is not list
        or not names
        or any(
            type(name) is not str
            or name not in tools
            or tools[name]["effect"] != "read_only"
            or tools[name]["requires_approval"]
            or not isinstance(tools[name].get("config"), dict)
            or tools[name]["config"].get("relf_parallel_safe") is not True
            for name in names
        )
        or names != sorted(set(names))
    ):
        raise DefinitionMismatch("Invalid Temporal parallel read registration")


def enabled(state):
    if "parallel_read_tools" not in state.manifest:
        return False
    kind = state.request["definition"]["kind"]
    return kind == "agent" or (kind == "sequence" and state.parallel_read_sequence)


def pending_tools(state):
    return (
        action
        for action in state.actions
        if action["node"] == state.node and action["kind"] == "tool" and tool_pending(action)
    )


def retry_read(state):
    if parallel_selected(state.manifest):
        first = next(pending_tools(state), None)
        if first is not None and first["tool"] in state.manifest["parallel_read_tools"]:
            # This transport was fenced before dispatch. It may reuse its
            # reservation while a sibling's original end proof is still due.
            return retry_operation(state, first)
    return None


def expand(state, first, request):
    if (
        not enabled(state)
        or first["kind"] != "tool"
        or first.get("node_capacity", {}).get("ordinal", 0)
        or first["tool"] not in state.manifest["parallel_read_tools"]
    ):
        return ()
    width = state.manifest["execution_policy"]["max_parallel_read_tools"]
    wave = [(first, request)]
    for action in pending_tools(state):
        if action["id"] == first["id"]:
            continue
        if (
            action["status"] != "ready"
            or action["attempts"]
            or action["tool"] not in state.manifest["parallel_read_tools"]
        ):
            break
        cost = state.step_manifest["tools"][action["tool"]]["cost"]
        if cost > state.budget["remaining"]:
            break
        state._reserve(action, cost)
        wave.append((action, prepare(state, action, state.envelope(action))))
        if len(wave) == width:
            break
    if len(wave) == 1:
        return ()
    state.active_action = first["id"]
    state.active_read_tools = tuple(action["id"] for action, _ in wave)
    return wave


def _accept(state, action, response):
    if response is None:
        if not fail_unadmitted(state, action, "activity_outcome_unknown"):
            state.operation_unknown(action["id"], "activity_outcome_unknown")
    else:
        state.accept_tool(action["id"], response)


def accept(state, wave, results):
    state.active_read_tools = ()
    capacity_wait = False
    for (action, _), response in zip(wave, results, strict=True):
        if response is not None and ("node_capacity" in response or "node_not_started" in response):
            _accept(state, action, response)
            capacity_wait |= action.get("node_capacity", {}).get("phase") == "waiting"
        elif capacity_wait or (
            response is not None and response["ok"] and state.state == "waiting_reconciliation"
        ):
            action.update(status="receipt_received", parallel_read_response=response)
            state._emit("tool_receipt_recorded", {"action_id": action["id"]})
        else:
            _accept(state, action, response)


def adopt(state):
    if not enabled(state):
        return
    for action in pending_tools(state):
        if "parallel_read_response" in action:
            _accept(state, action, action.pop("parallel_read_response"))
            if action.get("node_capacity", {}).get("phase") == "waiting":
                break
        elif state.state not in _CLOSED:
            break
