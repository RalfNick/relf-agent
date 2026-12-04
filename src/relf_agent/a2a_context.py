"""A2A conversations on the original scoped Session and Turn authority."""

from .a2a import _RPCError
from .errors import AuthorizationDenied, DefinitionMismatch, NotFound, ValidationError
from .messaging import _integer, _text
from .session_types import SessionRef, TurnAdmission
from .task_sessions import session_id
from .types import CommandReceipt, digest

MANAGED_CONTEXT_EXTENSION = "urn:relf:a2a:managed-context:v1"


def managed_context_capability():
    return {
        "uri": MANAGED_CONTEXT_EXTENSION,
        "description": "Continue a scoped Context with a new Task and an exact Message receipt",
        "required": False,
    }


def managed_context_advertised(card):
    entries = card["capabilities"].get("extensions", ())
    return (
        type(entries) is list
        and sum(
            type(item) is dict and item.get("uri") == MANAGED_CONTEXT_EXTENSION for item in entries
        )
        == 1
    )


def history_request(method, params):
    if method in {"message/send", "message/stream"}:
        config = params.get("configuration", {})
        count = config.get("historyLength", 0)
        params = {
            **params,
            "configuration": {k: v for k, v in config.items() if k != "historyLength"},
        }
    elif method == "tasks/get":
        count = params.get("historyLength", 0)
        params = {k: v for k, v in params.items() if k != "historyLength"}
    else:
        count = 0
    _integer(count, "Task history length", 0, 2**31 - 1)
    return params, count


def _scoped(ref, controls):
    if (ref.key.workspace, ref.key.principal) != (
        controls.scope.workspace,
        controls.scope.principal,
    ):
        raise AuthorizationDenied("Task Session belongs to another trusted Scope")
    return ref


def _applied(receipt, kind, command):
    if (
        not isinstance(receipt, CommandReceipt)
        or receipt.kind != kind
        or receipt.command_id != command
        or receipt.record_state != "durably_recorded"
        or receipt.apply_state != "applied"
        or not isinstance(receipt.outcome, dict)
    ):
        raise DefinitionMismatch("Task Context requires its original applied Session receipt")
    return receipt


async def observe_turn(controls, run_id):
    value = await controls.task_session("turn", run_id)
    if value is None:
        return None
    if (
        type(value) is not dict
        or set(value) != {"session_ref", "turn_seq", "message"}
        or type(value["turn_seq"]) is not int
        or value["turn_seq"] < 1
        or type(value["message"]) is not dict
        or value["message"].get("role") != "user"
    ):
        raise DefinitionMismatch("Task has invalid original Session evidence")
    ref = _scoped(SessionRef.from_dict(value["session_ref"]), controls)
    original = value["message"]
    _text(original.get("messageId"), "Original Message ID")
    if (value["turn_seq"] == 1) != ("contextId" not in original):
        raise DefinitionMismatch("Original Task context differs from Session Turn")
    return ref, value["turn_seq"], original


async def context_ref(controls, context_id):
    _text(context_id, "Task context identity")
    observed = await observe_turn(controls, context_id)
    if observed is None or observed[1] != 1:
        raise NotFound("No original task Context")
    ref, _, first = observed
    if ref.key.session_id != session_id(controls.scope, first["messageId"]):
        raise DefinitionMismatch("Context Session differs from the original message")
    return ref


async def admit(app, controls, message, task_input, ref):
    command = message["messageId"]
    if ref is None:
        name = session_id(controls.scope, command)
        opening = "a2a-open:" + name
        receipt = _applied(
            await controls.task_session("open", app._spec, name, command_id=opening),
            "session_open",
            opening,
        )
        ref = _scoped(SessionRef.from_dict(receipt.outcome["session_ref"]), controls)
        if ref.key.session_id != name:
            raise DefinitionMismatch("Original Context open returned another Session")
    receipt = _applied(
        await controls.task_session(
            "submit", ref, task_input, command_id=command, budget=app._budget
        ),
        "session_submit",
        command,
    )
    return {"run_id": _turn_run(ref, receipt, command, task_input)}


def _turn_run(ref, receipt, command, task_input):
    turn = TurnAdmission.from_dict(receipt.outcome["turn"])
    if (
        turn.session != ref
        or turn.command_id != command
        or turn.input_digest != digest(task_input)
        or receipt.run_id not in (None, turn.run.run_id)
    ):
        raise DefinitionMismatch("Original Context submit returned another Turn")
    return turn.run.run_id


async def recover(app, controls, wire, task_input):
    command = wire["messageId"]
    if "contextId" in wire:
        ref = await context_ref(controls, wire["contextId"])
    else:
        name = session_id(controls.scope, command)
        opening = "a2a-open:" + name
        original = await controls.task_session("open_receipt", app._spec, name, command_id=opening)
        if original is None:
            return None
        if isinstance(original, CommandReceipt) and original.apply_state == "rejected":
            return None
        receipt = _applied(original, "session_open", opening)
        ref = _scoped(SessionRef.from_dict(receipt.outcome["session_ref"]), controls)
        if ref.key.session_id != name:
            raise DefinitionMismatch("Original Context open returned another Session")
    original = await controls.task_session(
        "submit_receipt", ref, task_input, command_id=command, budget=app._budget
    )
    if (
        original is None
        or isinstance(original, CommandReceipt)
        and original.apply_state == "rejected"
    ):
        return None
    return _turn_run(ref, _applied(original, "session_submit", command), command, task_input)


async def decorate(controls, task, history_length=0):
    original = await observe_turn(controls, task["id"])
    if original is None:
        return task
    _, _, wire = original
    context_id = wire.get("contextId", task["id"])
    _text(context_id, "Original task Context")
    task["contextId"] = context_id
    if not history_length:
        return task
    keys = {"kind": "message", "contextId": context_id, "taskId": task["id"]}
    history = [{**keys, "messageId": wire["messageId"], "role": "user", "parts": wire["parts"]}]
    if task.get("artifacts"):
        history.append(
            {
                **keys,
                "messageId": task["id"] + ":result",
                "role": "agent",
                "parts": task["artifacts"][0]["parts"],
            }
        )
    task["history"] = history[-history_length:]
    return task


def replay_rejection(value):
    if value.get("rejection") == "busy":
        raise _RPCError(-32004, "Context already has an unfinished Task")
    if value.get("rejection") == "binding":
        raise _RPCError(-32004, "Context requires its original Session binding")
    if "rejection" in value:
        raise ValidationError("Unknown original Context rejection")
