"""Native A2A binding for the original scoped Inbox submission receipt."""

from .errors import (
    IdempotencyConflict,
    NotFound,
    SessionBindingMismatch,
    SessionBusy,
    ValidationError,
)
from .handoff import call_inbox
from .messaging import MessageEnvelope, _text
from .ports import is_async_callable, is_sync_callable
from .submission_evidence import submission_binding, submission_digest
from .types import digest

METHOD = "relf/GetTaskByMessage"
URI = "urn:relf:a2a:message-receipts:v2"


def capability():
    return {
        "uri": URI,
        "description": "Read the original submission Task by Message identity",
        "required": False,
        "params": {"method": METHOD},
    }


def enabled_extensions(header):
    return [item.strip() for item in header.split(",") if item.strip()]


def advertised(card):
    entries = card["capabilities"].get("extensions")
    if type(entries) is not list:
        return False
    matches = [item for item in entries if type(item) is dict and item.get("uri") == URI]
    return len(matches) == 1 and matches[0].get("params") == {"method": METHOD}


def parameters(params):
    if type(params) is not dict or set(params) != {"messageId"}:
        raise ValidationError("A2A receipt lookup requires one original message ID")
    _text(params["messageId"], "Original Message identity")
    return params


def _image_evidence(original, wire_digest):
    payload = original.payload
    if (
        original.topic != "a2a:vision"
        or payload.get("request_digest") != wire_digest
        or set(payload) not in ({"request_digest"}, {"request_digest", "admission"})
    ):
        raise IdempotencyConflict("Message ID was already used for another submission")
    submission_digest(payload["request_digest"])
    return submission_binding(payload["admission"]) if "admission" in payload else None


async def accept_image(app, controls, scope, message_id, params, vision):
    inbox = app._inbox
    predicate = is_async_callable if is_async_callable(inbox.accept) else is_sync_callable
    readable = predicate(getattr(inbox, "envelope", None))
    wire_digest = digest(params)
    envelope = await call_inbox(inbox, "envelope", scope, message_id) if readable else None
    current = None
    had_original = envelope is not None
    if had_original:
        saved = _image_evidence(envelope, wire_digest)
    else:
        payload = {"request_digest": wire_digest}
        if app._native_receipts_enabled:
            current = await controls.task_submission_binding(app._spec, vision, budget=app._budget)
        if current is not None:
            payload["admission"] = current
        saved = current
        envelope = MessageEnvelope(message_id, "a2a:vision", payload)
    try:
        previous = await call_inbox(inbox, "accept", scope, envelope)
    except IdempotencyConflict:
        if had_original or not readable:
            raise
        envelope = await call_inbox(inbox, "envelope", scope, message_id)
        if envelope is None:
            raise
        saved = _image_evidence(envelope, wire_digest)
        previous = await call_inbox(inbox, "accept", scope, envelope)
    if previous is None and saved is not None and saved != current:
        receipt = await controls.task_submission_receipt_by_binding(message_id, saved)
        if receipt is not None:
            previous = {"run_id": receipt.run_id}
            await call_inbox(inbox, "complete", scope, envelope, previous)
        else:
            if current is None:
                current = await controls.task_submission_binding(
                    app._spec, vision, budget=app._budget
                )
            if saved != current:
                raise IdempotencyConflict("Original image submission authority or request changed")
    return envelope, previous


async def lookup(app, controls, scope, params):
    message_id = parameters(params)["messageId"]
    original = await call_inbox(app._inbox, "envelope", scope, message_id)
    if original is None or original.topic not in {"a2a:submissions", "a2a:vision"}:
        raise NotFound("No durable submission receipt")
    receipt = await call_inbox(app._inbox, "result", scope, message_id)
    if receipt is not None:
        if set(receipt) != {"run_id"}:
            raise NotFound("No durable submission receipt")
        _text(receipt["run_id"], "Original Task identity")
        return receipt["run_id"]
    return await _recover(app, controls, original)


async def _recover(app, controls, original):
    from .task_message_history import original_message

    if original.topic == "a2a:vision":
        try:
            binding = _image_evidence(original, original.payload.get("request_digest"))
            receipt = (
                None
                if binding is None
                else await controls.task_submission_receipt_by_binding(original.message_id, binding)
            )
        except (IdempotencyConflict, ValidationError):
            receipt = None
        if receipt is None:
            raise NotFound("No durable submission receipt")
        return receipt.run_id
    if original.topic != "a2a:submissions":
        raise NotFound("No durable submission receipt")
    submitted = original.payload
    submitted.pop("_relfPush", None)
    task_input = {"a2a": submitted}
    wire = original_message(task_input)
    if wire is None or wire["messageId"] != original.message_id:
        raise NotFound("No durable submission receipt")
    if "contextId" not in wire:
        try:
            receipt = await controls.task_submission_receipt(
                app._spec, task_input, command_id=original.message_id, budget=app._budget
            )
        except IdempotencyConflict:
            receipt = None
        if receipt is not None:
            return receipt.run_id
    if app._task_contexts_enabled:
        from .a2a_context import recover

        try:
            run_id = await recover(app, controls, wire, task_input)
        except (IdempotencyConflict, SessionBindingMismatch, SessionBusy):
            run_id = None
        if run_id is not None:
            return run_id
    raise NotFound("No durable submission receipt")
