"""A2A 1.0 client wire projection for the shared bounded JSON-RPC transport."""

import re

from .a2a import _TASK_STATES, A2AError, _part
from .a2a_push import PUSH_METHODS, _config_id
from .a2a_receipts import METHOD as RECEIPT_METHOD
from .a2a_receipts import parameters as receipt_parameters
from .a2a_task_stream import TERMINAL
from .a2a_v1 import METHODS
from .errors import ValidationError
from .messaging import _text

_NAMES = {legacy: native for native, legacy in METHODS.items()}
_STATES = {"TASK_STATE_" + state.replace("-", "_").upper(): state for state in _TASK_STATES}
_STATES["TASK_STATE_UNSPECIFIED"] = "unknown"
_VERSION = re.compile(r"1\.0(?:\.[0-9]+)?")


def agent_card(value, url, *, binding="JSONRPC"):
    try:
        if type(value) is not dict or type(value.get("supportedInterfaces")) is not list:
            raise ValueError
        selected = any(
            type(item) is dict
            and item.get("url") == url
            and item.get("protocolBinding") == binding
            and type(item.get("protocolVersion")) is str
            and _VERSION.fullmatch(item["protocolVersion"]) is not None
            and not item.get("tenant")
            for item in value["supportedInterfaces"]
        )
        if (
            not selected
            or type(value.get("capabilities")) is not dict
            or type(value.get("skills")) is not list
        ):
            raise ValueError
        for key in ("name", "description", "version"):
            _text(value.get(key), "Agent Card " + key)
        for key in ("streaming", "pushNotifications", "extendedAgentCard"):
            if key in value["capabilities"] and type(value["capabilities"][key]) is not bool:
                raise ValueError
    except Exception as exc:
        label = "JSON-RPC" if binding == "JSONRPC" else "HTTP+JSON"
        raise A2AError(
            f"Agent Card does not advertise the configured A2A 1.0 {label} endpoint"
        ) from exc
    return value


def wire_request(method, params):
    if method in PUSH_METHODS:
        if type(params) is not dict:
            raise ValidationError("Push parameters require an object")
        _text(params.get("taskId"), "A2A Task identity")
        if method == "CreateTaskPushNotificationConfig":
            _text(params.get("url"), "A2A notification URL")
            if "id" in params:
                _config_id(params["id"])
        elif method == "ListTaskPushNotificationConfigs":
            from .messaging import _integer

            _integer(params.get("pageSize", 50), "Push list page size", 1, 100)
            if type(params.get("pageToken", "")) is not str:
                raise ValidationError("Invalid A2A push page token")
        else:
            _config_id(params.get("id"))
        return method, params, True
    if method not in _NAMES:
        return method, params, False
    if method == RECEIPT_METHOD:
        return method, receipt_parameters(params), True
    if type(params) is not dict:
        raise ValidationError("A2A RPC parameters require an object")
    if (
        method == "tasks/get"
        and type(params.get("metadata")) is dict
        and "ralfMessageId" in params["metadata"]
    ):
        # The RELF receipt extension uses the configured peer's 0.3 route.
        return method, params, False
    if method in {"message/send", "message/stream"}:
        message = params.get("message")
        config = params.get("configuration", {})
        if (
            type(message) is not dict
            or message.get("kind") != "message"
            or message.get("role") != "user"
            or type(message.get("parts")) is not list
            or not message["parts"]
            or type(config) is not dict
            or type(config.get("blocking", False)) is not bool
        ):
            raise ValidationError("Invalid native A2A submission parameters")
        parts = []
        for part in message["parts"]:
            if type(part) is dict and part.get("kind") == "file":
                file = part.get("file")
                if (
                    set(part) != {"kind", "file"}
                    or type(file) is not dict
                    or set(file) != {"bytes", "mimeType"}
                    or any(type(value) is not str for value in file.values())
                ):
                    raise ValidationError("Native A2A images require inline bytes and media type")
                parts.append({"raw": file["bytes"], "mediaType": file["mimeType"]})
            else:
                _part(part)
                parts.append({key: value for key, value in part.items() if key != "kind"})
        params = {
            **params,
            "message": {
                **{
                    key: value
                    for key, value in message.items()
                    if key not in {"kind", "role", "parts"}
                },
                "role": "ROLE_USER",
                "parts": parts,
            },
            "configuration": {
                **{key: value for key, value in config.items() if key != "blocking"},
                "returnImmediately": not config.get("blocking", False),
            },
        }
    return _NAMES[method], params, True


def _parts(value):
    if type(value) is not list or not value:
        raise A2AError("A2A returned invalid Message or Artifact parts")
    parts = []
    for part in value:
        if (
            type(part) is not dict
            or set(part) - {"text", "data", "metadata", "mediaType"}
            or len(part.keys() & {"text", "data"}) != 1
            or "text" in part
            and type(part["text"]) is not str
            or "metadata" in part
            and type(part["metadata"]) is not dict
            or "mediaType" in part
            and type(part["mediaType"]) is not str
        ):
            raise A2AError("A2A returned an unsupported Message or Artifact part")
        parts.append({"kind": "text" if "text" in part else "data", **part})
    return parts


def _address(value, field, expected):
    actual = value.get(field)
    if actual is not None:
        _text(actual, "A2A " + field)
        if expected is not None and actual != expected:
            kind = "Task" if field in {"id", "taskId"} else "Context"
            raise A2AError(f"A2A returned a different {kind} identity")
    return actual


def message(value, *, task_id=None, context_id=None):
    if type(value) is not dict or value.get("role") not in ("ROLE_AGENT", "ROLE_USER"):
        raise A2AError("A2A returned an invalid Message")
    _text(value.get("messageId"), "A2A Message ID")
    _address(value, "taskId", task_id)
    _address(value, "contextId", context_id)
    return {
        **value,
        "kind": "message",
        "role": value["role"].removeprefix("ROLE_").lower(),
        "parts": _parts(value.get("parts")),
    }


def _status(value, task_id, context_id):
    if (
        type(value) is not dict
        or type(value.get("state")) is not str
        or value["state"] not in _STATES
    ):
        raise A2AError("A2A returned an invalid Task status")
    status = {**value, "state": _STATES[value["state"]]}
    if "message" in status:
        status["message"] = message(status["message"], task_id=task_id, context_id=context_id)
    return status


def _artifact(value):
    if type(value) is not dict:
        raise A2AError("A2A returned an invalid Task artifact")
    _text(value.get("artifactId"), "A2A Artifact ID")
    return {**value, "parts": _parts(value.get("parts"))}


def _task(value, *, task_id=None, context_id=None, history_length=None):
    if type(value) is not dict:
        raise A2AError("A2A returned an invalid Task")
    identity = _address(value, "id", task_id)
    _text(identity, "A2A Task ID")
    context = _address(value, "contextId", context_id)
    if context_id is not None and context is None:
        raise A2AError("A2A omitted the requested Context identity")
    result = {**value, "kind": "task", "status": _status(value.get("status"), identity, context)}
    if "artifacts" in value:
        if type(value["artifacts"]) is not list:
            raise A2AError("A2A returned invalid artifacts")
        result["artifacts"] = [_artifact(item) for item in value["artifacts"]]
    if "history" in value:
        if (
            type(value["history"]) is not list
            or history_length is not None
            and len(value["history"]) > history_length
        ):
            raise A2AError("A2A returned invalid or excessive Task history")
        result["history"] = [
            message(item, task_id=identity, context_id=context) for item in value["history"]
        ]
    return result


def _targets(method, params):
    if method in {"message/send", "message/stream"}:
        target = params["message"]
        return {
            "task_id": target.get("taskId"),
            "context_id": target.get("contextId"),
            "history_length": params.get("configuration", {}).get("historyLength"),
        }
    return {
        "task_id": params.get("id"),
        "context_id": params.get("contextId"),
        "history_length": params.get("historyLength"),
    }


def _initial(body, targets):
    if type(body) is dict and set(body) == {"task"}:
        return _task(body["task"], **targets)
    if type(body) is dict and set(body) == {"message"} and targets["task_id"] is None:
        result = message(body["message"], context_id=targets["context_id"])
        _text(result.get("contextId"), "Direct response Context ID")
        if result["role"] == "agent":
            return result
    raise A2AError("A2A returned an invalid SendMessage result")


def response(method, body, params):
    if method in PUSH_METHODS:
        return _push_response(method, body, params)
    targets = _targets(method, params)
    try:
        if method == RECEIPT_METHOD:
            if (
                type(body) is not dict
                or set(body) != {"messageId", "task"}
                or body["messageId"] != params["messageId"]
            ):
                raise A2AError("A2A returned a different submission receipt identity")
            return _task(body["task"])
        if method == "message/send":
            return _initial(body, targets)
        if method == "tasks/list":
            if type(body) is not dict or type(body.get("tasks", [])) is not list:
                raise A2AError("A2A returned an invalid Task page")
            cursor = body.get("nextPageToken", "")
            if type(cursor) is not str or len(body.get("tasks", [])) > params.get("pageSize", 50):
                raise A2AError("A2A returned an invalid Task page")
            tasks = [_task(item, **targets) for item in body.get("tasks", [])]
            if len({item["id"] for item in tasks}) != len(tasks):
                raise A2AError("A2A Task page repeated a Task identity")
            return {**body, "tasks": tasks, "nextPageToken": cursor}
        return _task(body, **targets)
    except A2AError:
        raise
    except Exception as exc:
        raise A2AError("A2A returned an invalid 1.0 response") from exc


def stream_event(body, method, params, *, first):
    try:
        if first:
            return _initial(body, _targets(method, params))
        if set(body) not in ({"statusUpdate"}, {"artifactUpdate"}):
            raise A2AError("A2A returned an invalid streaming event")
        name, item = next(iter(body.items()))
        if type(item) is not dict:
            raise A2AError("A2A returned an invalid streaming event")
        task_id = _address(item, "taskId", None)
        context_id = _address(item, "contextId", None)
        _text(task_id, "Streaming Task identity")
        _text(context_id, "Streaming Context identity")
        if name == "statusUpdate":
            status = _status(item.get("status"), task_id, context_id)
            return {
                **item,
                "kind": "status-update",
                "status": status,
                "final": status["state"] in TERMINAL,
            }
        return {**item, "kind": "artifact-update", "artifact": _artifact(item.get("artifact"))}
    except A2AError:
        raise
    except Exception as exc:
        raise A2AError("A2A returned an invalid 1.0 streaming response") from exc


def _push_response(method, value, params):
    def configuration(item, expected_id=None, expected_url=None):
        if (
            type(item) is not dict
            or item.get("taskId") != params["taskId"]
            or expected_id is not None
            and item.get("id") != expected_id
            or expected_url is not None
            and item.get("url") != expected_url
        ):
            raise A2AError("A2A returned a different push configuration")
        try:
            _config_id(item.get("id"))
            _text(item.get("url"), "A2A notification URL")
        except ValidationError as exc:
            raise A2AError("A2A returned an invalid push configuration") from exc
        return item

    if method == "DeleteTaskPushNotificationConfig":
        if value not in (None, {}):
            raise A2AError("A2A returned an invalid push deletion receipt")
        return {}
    if method == "ListTaskPushNotificationConfigs":
        if (
            type(value) is not dict
            or type(value.get("configs", [])) is not list
            or type(value.get("nextPageToken", "")) is not str
            or len(value.get("configs", [])) > params.get("pageSize", 50)
        ):
            raise A2AError("A2A returned an invalid push configuration page")
        return {
            "configs": [configuration(item) for item in value.get("configs", [])],
            "nextPageToken": value.get("nextPageToken", ""),
        }
    return configuration(value, params.get("id"), params.get("url"))
