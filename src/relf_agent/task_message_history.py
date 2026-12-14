"""Bounded presentation of original A2A messages and accepted root replies."""

from .errors import DefinitionMismatch
from .messaging import _integer, _text
from .types import canonical

_MAX_MESSAGES = 66
_MAX_BYTES = 262144
NO_RESULT = object()


def original_message(input):
    if type(input) is not dict or set(input) != {"a2a"} or type(input["a2a"]) is not dict:
        return None
    message = input["a2a"].get("message")
    if (
        type(message) is not dict
        or message.get("kind") != "message"
        or message.get("role") != "user"
        or type(message.get("parts")) is not list
        or not message["parts"]
        or "taskId" in message
    ):
        return None
    _text(message.get("messageId"), "Original Message ID")
    return message


def _query(limit, max_bytes):
    _integer(limit, "Task history length", 1, 2**31 - 1)
    _integer(max_bytes, "Task history byte limit", 0, _MAX_BYTES)


def _newest(wire, records, result):
    if result is not NO_RESULT:
        yield None, "agent", [{"kind": "data", "data": {"result": result}}]
    for record in reversed(records):
        question = record["request"]
        if record["state"] == "answered":
            value = record["value"]
            if type(value) is str:
                part = {"kind": "text", "text": value}
            else:
                part = {"kind": "data", "data": value if type(value) is dict else {"value": value}}
            yield record["command_id"], "user", [part]
        yield question["pending_id"], "agent", [{"kind": "text", "text": question["prompt"]}]
    yield wire["messageId"], "user", wire["parts"]


def project(run_id, wire, records, *, limit, max_bytes, result=NO_RESULT):
    _query(limit, max_bytes)
    context_id = wire.get("contextId", run_id)
    _text(context_id, "Original task Context")
    common = {"kind": "message", "taskId": run_id, "contextId": context_id}
    newest, size = [], 2
    for message_id, role, parts in _newest(wire, records, result):
        item = {
            **common,
            "messageId": run_id + ":result" if message_id is None else message_id,
            "role": role,
            "parts": parts,
        }
        size += len(canonical(item).encode("utf-8")) + bool(newest)
        if size > max_bytes:
            break
        newest.append(item)
        if len(newest) == min(limit, _MAX_MESSAGES):
            break
    return newest[::-1]


def accept_projection(messages, task_id, context_id, *, limit, max_bytes):
    _query(limit, max_bytes)
    if (
        type(messages) is not list
        or len(messages) > min(limit, _MAX_MESSAGES)
        or len(canonical(messages).encode("utf-8")) > max_bytes
    ):
        raise DefinitionMismatch("Original Task history exceeded its projection bounds")
    for message in messages:
        if (
            type(message) is not dict
            or set(message) != {"kind", "taskId", "contextId", "messageId", "role", "parts"}
            or message["kind"] != "message"
            or message["taskId"] != task_id
            or message["contextId"] != context_id
            or message["role"] not in ("user", "agent")
            or type(message["parts"]) is not list
            or not message["parts"]
        ):
            raise DefinitionMismatch("Original Task history differs from its requested identity")
    return messages
