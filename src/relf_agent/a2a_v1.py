"""A2A 1.0 wire types over the original Task and command authority."""

import re

from .a2a import _RPCError
from .a2a_push import PUSH_METHODS
from .a2a_receipts import METHOD as RECEIPT_METHOD
from .a2a_receipts import capability as receipt_capability
from .a2a_receipts import parameters as receipt_parameters
from .errors import ValidationError

METHODS = {
    "SendMessage": "message/send",
    "SendStreamingMessage": "message/stream",
    "GetTask": "tasks/get",
    "ListTasks": "tasks/list",
    "CancelTask": "tasks/cancel",
    "SubscribeToTask": "tasks/resubscribe",
    RECEIPT_METHOD: RECEIPT_METHOD,
}
STREAM_METHODS = frozenset({"SendStreamingMessage", "SubscribeToTask"})


def select_version(value):
    version = value.strip()
    if re.fullmatch(r"1\.0(?:\.[0-9]+)?", version):
        return True
    if not version or re.fullmatch(r"0\.3(?:\.[0-9]+)?", version):
        return False
    raise _RPCError(-32009, "A2A protocol version is unsupported")


def agent_card(
    legacy,
    *,
    native_receipts=False,
    managed_context=False,
    jsonrpc_v1=True,
    rest_url=None,
    push_notifications=False,
):
    fields = ("name", "description", "version", "defaultInputModes", "defaultOutputModes", "skills")
    extensions = [receipt_capability()] if native_receipts else []
    if native_receipts and managed_context:
        from .a2a_context import managed_context_capability

        extensions.append(managed_context_capability())
    interfaces = [
        {"url": legacy["url"], "protocolBinding": "JSONRPC", "protocolVersion": version}
        for version in (("1.0", "0.3") if jsonrpc_v1 else ("0.3",))
    ]
    if rest_url is not None:
        interfaces.append(
            {"url": rest_url, "protocolBinding": "HTTP+JSON", "protocolVersion": "1.0"}
        )
    return {
        **{field: legacy[field] for field in fields},
        "supportedInterfaces": interfaces,
        "capabilities": {
            "streaming": legacy["capabilities"]["streaming"],
            "pushNotifications": push_notifications,
            "extendedAgentCard": False,
            **({"extensions": extensions} if extensions else {}),
        },
        "securitySchemes": {"hostBearer": {"httpAuthSecurityScheme": {"scheme": "bearer"}}},
        "securityRequirements": [{"schemes": {"hostBearer": {}}}],
    }


def _part(part):
    if not isinstance(part, dict) or set(part) - {
        "text",
        "data",
        "raw",
        "mediaType",
        "filename",
        "metadata",
    }:
        raise _RPCError(-32005, "Unsupported A2A message part")
    kinds = part.keys() & {"text", "data", "raw"}
    if len(kinds) != 1:
        raise ValidationError("A2A parts require exactly one content field")
    (kind,) = kinds
    media_type = part.get("mediaType")
    if kind == "raw":
        if "metadata" in part or not isinstance(media_type, str):
            raise _RPCError(-32005, "Inline images require a supported media type")
        if "filename" in part and type(part["filename"]) is not str:
            raise ValidationError("A2A filename must be text")
        return {"kind": "file", "file": {"bytes": part["raw"], "mimeType": media_type}}
    expected_type = {"text": "text/plain", "data": "application/json"}[kind]
    if ("mediaType" in part and media_type != expected_type) or "filename" in part:
        raise _RPCError(-32005, "Unsupported A2A message part media type")
    return {"kind": kind, **{key: part[key] for key in (kind, "metadata") if key in part}}


def _send_request(params, *, push_enabled):
    if set(params) - {"message", "configuration", "metadata"}:
        raise ValidationError("Invalid A2A SendMessage parameters")
    message = params.get("message")
    if not isinstance(message, dict) or set(message) - {
        "messageId",
        "contextId",
        "taskId",
        "role",
        "parts",
        "metadata",
        "extensions",
        "referenceTaskIds",
    }:
        raise ValidationError("Invalid A2A Message")
    if message.get("role") != "ROLE_USER" or not isinstance(message.get("parts"), list):
        raise ValidationError("A2A send requires a user Message with Parts")
    for field in ("extensions", "referenceTaskIds"):
        if field in message and not isinstance(message[field], list):
            raise ValidationError("A2A Message extension and reference fields require lists")
        if message.get(field):
            raise _RPCError(-32004, "A2A Message extensions and references are unsupported")
    normalized = {
        **{
            key: message[key]
            for key in ("messageId", "contextId", "taskId", "metadata")
            if key in message
        },
        "kind": "message",
        "role": "user",
        "parts": [_part(part) for part in message["parts"]],
    }
    config = params.get("configuration", {})
    if not isinstance(config, dict) or set(config) - {
        "acceptedOutputModes",
        "returnImmediately",
        "historyLength",
        "taskPushNotificationConfig",
    }:
        raise ValidationError("Invalid A2A SendMessage configuration")
    if "taskPushNotificationConfig" in config and not push_enabled:
        raise _RPCError(-32003, "Push notifications are unsupported")
    immediate = config.get("returnImmediately", False)
    if type(immediate) is not bool:
        raise ValidationError("returnImmediately must be a boolean")
    # The 1.0 flag controls delivery, while the normalized request owns admission.
    request = {
        **params,
        "message": normalized,
        "configuration": {
            "blocking": False,
            **(
                {"pushNotificationConfig": config["taskPushNotificationConfig"]}
                if "taskPushNotificationConfig" in config
                else {}
            ),
            **{
                key: config[key]
                for key in ("acceptedOutputModes", "historyLength")
                if key in config
            },
        },
    }
    return request, not immediate


def request(method, params, *, push_enabled=False):
    if method in PUSH_METHODS and not push_enabled:
        raise _RPCError(-32003, "Push notifications are unsupported")
    if method == "GetExtendedAgentCard":
        raise _RPCError(-32004, "A2A operation is unsupported")
    if method not in METHODS and method not in PUSH_METHODS:
        raise _RPCError(-32601, "Method not found")
    if not isinstance(params, dict) or params.get("tenant", "") != "":
        raise ValidationError("A2A parameters require an object without a tenant override")
    params = {key: value for key, value in params.items() if key != "tenant"}
    if method in PUSH_METHODS:
        return method, params, False
    canonical_method = METHODS[method]
    if method == RECEIPT_METHOD:
        return canonical_method, receipt_parameters(params), False
    if method == "ListTasks":
        return canonical_method, params, False
    if method in {"SendMessage", "SendStreamingMessage"}:
        normalized, blocking = _send_request(params, push_enabled=push_enabled)
        return canonical_method, normalized, method == "SendMessage" and blocking
    allowed = {
        "GetTask": {"id", "historyLength"},
        "CancelTask": {"id", "metadata"},
        "SubscribeToTask": {"id"},
    }[method]
    if set(params) - allowed:
        raise ValidationError("Invalid A2A Task parameters")
    return canonical_method, params, False


def _status(status):
    state = status["state"]
    # The authority keeps unresolved effects available for reconciliation.
    if state == "unknown":
        state = "input-required"
    return {**status, "state": "TASK_STATE_" + state.replace("-", "_").upper()}


def _task_status(item, include_question):
    status = item["status"]
    if include_question and status["state"] == "input-required":
        from .a2a_native_input import own_question

        task_id = item.get("taskId", item.get("id"))
        pending = item.get("metadata", {}).get("ralf", {}).get("pending", ())
        question = own_question(task_id, pending)
        if question is not None:
            status = {
                **status,
                "message": {
                    "messageId": question["pending_id"],
                    "contextId": item["contextId"],
                    "taskId": task_id,
                    "role": "ROLE_AGENT",
                    "parts": [{"text": question["prompt"]}],
                },
            }
    return _status(status)


def _wire_parts(parts):
    return [{key: value for key, value in part.items() if key != "kind"} for part in parts]


def _artifact(artifact):
    return {**artifact, "parts": _wire_parts(artifact["parts"])}


def task(value, *, include_question=False):
    result = {key: item for key, item in value.items() if key != "kind"}
    result["status"] = _task_status(result, include_question)
    if "artifacts" in result:
        result["artifacts"] = [_artifact(artifact) for artifact in result["artifacts"]]
    if "history" in result:
        result["history"] = [
            {
                **{
                    key: value
                    for key, value in message.items()
                    if key not in {"kind", "role", "parts"}
                },
                "role": "ROLE_" + message["role"].upper(),
                "parts": _wire_parts(message["parts"]),
            }
            for message in result["history"]
        ]
    return result


def stream_result(value, *, include_question=False):
    kind = value["kind"]
    if kind == "task":
        return {"task": task(value, include_question=include_question)}
    item = {key: item for key, item in value.items() if key not in {"kind", "final"}}
    if kind == "status-update":
        item["status"] = _task_status(item, include_question)
        return {"statusUpdate": item}
    item["artifact"] = _artifact(item["artifact"])
    return {"artifactUpdate": item}
