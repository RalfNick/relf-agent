"""Bind an A2A 1.0 reply once, then send it to its original Run authority."""

from dataclasses import asdict

from .a2a import _RPCError
from .errors import IdempotencyConflict, ValidationError
from .handoff import call_inbox
from .messaging import MessageEnvelope, _text
from .types import CommandReceipt, digest
from .user_input import input_reply_payload

_TOPIC = "a2a:native-input"


def own_question(task_id, pending):
    questions = [item for item in pending if item.get("kind") == "input"]
    if len(questions) == 1 and questions[0]["owner"]["run_id"] == task_id:
        return questions[0]
    return None


def _original(envelope, task_id, request_digest):
    binding = envelope.payload
    if (
        envelope.topic != _TOPIC
        or set(binding) != {"task_id", "request_digest", "pending_id", "target_digest"}
        or binding["task_id"] != task_id
        or binding["request_digest"] != request_digest
    ):
        raise IdempotencyConflict("A2A input message identity conflict")
    return envelope


async def _bind(inbox, controls, scope, task_id, message_id, request_digest, value):
    existing = await call_inbox(inbox, "envelope", scope, message_id)
    if existing is not None:
        return _original(existing, task_id, request_digest)

    question = own_question(task_id, await controls.pending_inputs(task_id))
    if question is None:
        # An in-flight copy may already have answered the question we were looking for.
        existing = await call_inbox(inbox, "envelope", scope, message_id)
        if existing is None:
            raise _RPCError(-32004, "Task does not have one addressable pending question")
        return _original(existing, task_id, request_digest)

    target = input_reply_payload(task_id, question["pending_id"], question["target_digest"], value)
    proposed = MessageEnvelope(
        message_id,
        _TOPIC,
        {
            "task_id": task_id,
            "request_digest": request_digest,
            "pending_id": target["pending_id"],
            "target_digest": target["digest"],
        },
    )
    try:
        await call_inbox(inbox, "accept", scope, proposed)
    except IdempotencyConflict:
        existing = await call_inbox(inbox, "envelope", scope, message_id)
        if existing is None:
            raise
        return _original(existing, task_id, request_digest)
    return proposed


async def reply(app, controls, scope, params, message, *, contextual):
    task_id, message_id = message["taskId"], message["messageId"]
    _text(task_id, "Original input Task identity")
    await controls.status(task_id)
    context_id = task_id
    if contextual:
        from .a2a_context import observe_turn

        original = await observe_turn(controls, task_id)
        if original is not None:
            context_id = original[2].get("contextId", task_id)
    if message.get("contextId", context_id) != context_id:
        raise ValidationError("User input context differs from its original Task")
    parts = message["parts"]
    if len(parts) != 1 or parts[0]["kind"] not in {"text", "data"}:
        raise ValidationError("Native Task replies require one text or data part")
    value = parts[0][parts[0]["kind"]]
    request_digest = digest(
        {
            "message": {**message, "contextId": context_id},
            "metadata": params.get("metadata", {}),
        }
    )
    inbox = app._inbox
    envelope = await _bind(inbox, controls, scope, task_id, message_id, request_digest, value)
    bound = envelope.payload
    previous = await call_inbox(inbox, "result", scope, message_id)
    if previous is None:
        receipt = await controls.send_input(
            task_id, bound["pending_id"], bound["target_digest"], value, command_id=message_id
        )
        receipt = asdict(receipt)
        if receipt["apply_state"] != "pending":
            await call_inbox(inbox, "complete", scope, envelope, {"receipt": receipt})
    else:
        try:
            receipt = CommandReceipt(**previous["receipt"])
        except (KeyError, TypeError) as exc:
            raise ValidationError("Invalid stored A2A input receipt") from exc
        controls._receipt(receipt, message_id, "send_input", task_id, allow_rejected=True)
        receipt = asdict(receipt)
    if receipt["apply_state"] == "rejected" or receipt["outcome"].get("rejected"):
        if receipt["outcome"].get("reason") == "invalid_input":
            raise _RPCError(-32602, "Reply does not match the original input schema")
        raise _RPCError(-32004, "Original question no longer accepts this reply")
    await app._wake_applied_control(scope, controls, task_id, receipt)
    task = await app._task_snapshot(controls, await controls.status(task_id))
    task["metadata"]["ralf"]["inputReceipt"] = receipt
    return task
