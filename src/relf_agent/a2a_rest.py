"""A2A 1.0 HTTP+JSON transport over the shared native request dispatcher."""

import re
from urllib.parse import parse_qsl, urlsplit

from .a2a import _loads, _RPCError, _url
from .a2a_v1 import select_version
from .errors import ValidationError
from .types import canonical

JSON = b"application/a2a+json"
_BASE_PATH = re.compile(r"(?:/[A-Za-z0-9_-][A-Za-z0-9._~-]*)*")
_TASK = re.compile(r"/tasks/([^/:]+)(?::(cancel|subscribe))?")
_PUSH = re.compile(r"/tasks/([^/:]+)/pushNotificationConfigs(?:/([^/:]+))?")
_OPERATIONS = {
    ("POST", "/message:send"): "SendMessage",
    ("POST", "/message:stream"): "SendStreamingMessage",
    ("GET", "/tasks"): "ListTasks",
    ("GET", "/extendedAgentCard"): "GetExtendedAgentCard",
}
_TASK_OPERATIONS = {
    ("GET", None): "GetTask",
    ("POST", "cancel"): "CancelTask",
    ("POST", "subscribe"): "SubscribeToTask",
}
_PUSH_OPERATIONS = {
    ("POST", False): "CreateTaskPushNotificationConfig",
    ("GET", False): "ListTaskPushNotificationConfigs",
    ("GET", True): "GetTaskPushNotificationConfig",
    ("DELETE", True): "DeleteTaskPushNotificationConfig",
}
_LIST_QUERY = frozenset(
    {
        "contextId",
        "status",
        "pageSize",
        "pageToken",
        "historyLength",
        "statusTimestampAfter",
        "includeArtifacts",
    }
)
_ERRORS = {
    -32001: (404, "NOT_FOUND", "TASK_NOT_FOUND"),
    -32002: (400, "FAILED_PRECONDITION", "TASK_NOT_CANCELABLE"),
    -32003: (400, "FAILED_PRECONDITION", "PUSH_NOTIFICATION_NOT_SUPPORTED"),
    -32004: (400, "FAILED_PRECONDITION", "UNSUPPORTED_OPERATION"),
    -32005: (400, "INVALID_ARGUMENT", "CONTENT_TYPE_NOT_SUPPORTED"),
    -32009: (400, "FAILED_PRECONDITION", "VERSION_NOT_SUPPORTED"),
    -32601: (404, "NOT_FOUND", "METHOD_NOT_FOUND"),
    -32700: (400, "INVALID_ARGUMENT", "INVALID_REQUEST"),
    -32600: (400, "INVALID_ARGUMENT", "INVALID_REQUEST"),
    -32602: (400, "INVALID_ARGUMENT", "INVALID_PARAMS"),
    -32603: (500, "INTERNAL", "INTERNAL_ERROR"),
}


def _origin(url):
    port = url.port
    if port is None:
        port = 443 if url.scheme == "https" else 80
    return url.scheme, url.hostname, port


def configure(value, rpc_url):
    try:
        value = _url(value)
        if any(ord(char) <= 32 or ord(char) == 127 for char in value):
            raise ValueError
        rest, rpc = urlsplit(value), urlsplit(rpc_url)
        if (
            _origin(rest) != _origin(rpc)
            or not _BASE_PATH.fullmatch(rest.path)
            or route(rest.path, rpc.path or "/", "POST") is not None
        ):
            raise ValueError
    except ValueError:
        raise ValidationError("A2A REST requires a non-conflicting same-origin base URL") from None
    return value


def route(prefix, path, verb):
    if prefix and not path.startswith(prefix + "/"):
        return None
    relative = path[len(prefix) :]
    method = _OPERATIONS.get((verb, relative))
    if method:
        return method, None
    push = _PUSH.fullmatch(relative)
    if push:
        task_id, config_id = push.groups()
        method = _PUSH_OPERATIONS.get((verb, config_id is not None))
        return (method, task_id, config_id) if method else None
    found = _TASK.fullmatch(relative)
    if found:
        task_id, action = found.groups()
        method = _TASK_OPERATIONS.get((verb, action))
        if method:
            return method, task_id
    return None


def _query(raw, method):
    if not raw:
        return {}
    allowed = {
        "GetTask": {"historyLength"},
        "ListTasks": _LIST_QUERY,
        "ListTaskPushNotificationConfigs": {"pageSize", "pageToken"},
    }.get(method, ())
    try:
        if re.search(rb"%(?![0-9A-Fa-f]{2})", raw):
            raise ValueError
        pairs = parse_qsl(
            raw.decode("ascii"),
            keep_blank_values=True,
            strict_parsing=True,
            max_num_fields=16,
            encoding="utf-8",
            errors="strict",
        )
    except ValueError:
        raise ValidationError("Invalid A2A REST query") from None
    params = {}
    for key, value in pairs:
        if key in params or key not in allowed:
            raise ValidationError("Invalid or repeated A2A REST query parameter")
        if key in ("pageSize", "historyLength"):
            if not re.fullmatch(r"[0-9]{1,10}", value):
                raise ValidationError("A2A REST integer query fields require decimal values")
            value = int(value)
        elif key == "includeArtifacts":
            if value not in ("true", "false"):
                raise ValidationError("A2A REST boolean query fields require true or false")
            value = value == "true"
        params[key] = value
    return params


def request(operation, verb, query, body, headers, max_request):
    if not select_version(headers.get("a2a-version", "")):
        raise _RPCError(-32009, "A2A protocol version is unsupported")
    if len(query) + len(body) > max_request:
        raise _RPCError(-32600, "Request exceeds configured limit")
    method, task_id = operation[:2]
    params = _query(query, method)
    if body:
        if verb == "GET":
            raise ValidationError("GET A2A REST operations use path and query parameters")
        content_type = headers.get("content-type", "").partition(";")[0].strip().lower()
        if content_type not in ("application/json", JSON.decode("ascii")):
            raise _RPCError(-32005, "Unsupported A2A REST content type")
        try:
            params = _loads(body)
        except (ValueError, RecursionError):
            raise _RPCError(-32700, "Parse error") from None
        if type(params) is not dict:
            raise ValidationError("A2A REST parameters require an object")
    if len(operation) == 3:
        config_id = operation[2]
        if params.get("taskId", task_id) != task_id:
            raise ValidationError("A2A REST push body and path refer to different Tasks")
        params["taskId"] = task_id
        if config_id is not None:
            if params.get("id", config_id) != config_id:
                raise ValidationError(
                    "A2A REST body and path refer to different push configurations"
                )
            params["id"] = config_id
        return method, params
    if task_id is not None:
        if params.get("id", task_id) != task_id:
            raise ValidationError("A2A REST body and path refer to different Tasks")
        params["id"] = task_id
    return method, params


def sse_frame(request_id, result=None, *, error=None):
    # Once a REST stream starts, close on failure; SSE data is a StreamResponse.
    return b"" if error is not None else ("data: " + canonical(result) + "\n\n").encode("utf-8")


def _error(rpc_error, outcome):
    if outcome == "unauthorized":
        status, label, reason, message = 401, "UNAUTHENTICATED", None, "Authentication required"
    elif outcome == "timeout":
        status, label, reason, message = 504, "DEADLINE_EXCEEDED", None, "Request timed out"
    else:
        status, label, reason = _ERRORS.get(rpc_error["code"], (500, "INTERNAL", None))
        message = rpc_error["message"]
    value = {"code": status, "status": label, "message": message}
    if reason is not None:
        value["details"] = [
            {
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": reason,
                "domain": "a2a-protocol.org",
            }
        ]
    return status, {"error": value}


async def reply(send, response, size, *, outcome):
    if "result" in response:
        status, value = 200, response["result"]
    else:
        status, value = _error(response.get("error"), outcome)
    body = canonical(value).encode("utf-8")
    if len(body) > size:
        status, value = _error({"code": -32603, "message": "Response exceeds configured limit"}, "")
        body = canonical(value).encode("utf-8")
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [(b"content-type", JSON), (b"cache-control", b"no-store")],
        }
    )
    await send({"type": "http.response.body", "body": body})
