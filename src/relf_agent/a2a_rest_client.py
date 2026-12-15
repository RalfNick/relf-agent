"""Pinned HTTP+JSON requests and bounded A2A 1.0 wire responses."""

from urllib.parse import quote

import httpx

from .a2a import A2AError, A2ARemoteError, _loads
from .a2a_push import PUSH_METHODS, _config_id
from .a2a_rest import _ERRORS, _LIST_QUERY, JSON
from .errors import ValidationError
from .messaging import _text

_JSON_TYPE = JSON.decode("ascii")
_JSON_TYPES = frozenset({_JSON_TYPE, "application/json"})
_ERROR_CODES = {fields: code for code, fields in _ERRORS.items() if fields[2] is not None}
_MESSAGE_PATHS = {
    "SendMessage": "/message:send",
    "SendStreamingMessage": "/message:stream",
}
_TASK_SUFFIXES = {"GetTask": "", "CancelTask": ":cancel", "SubscribeToTask": ":subscribe"}


def wire_request(base, method, params):
    if method in _MESSAGE_PATHS:
        return "POST", base + _MESSAGE_PATHS[method], params
    if method == "ListTasks":
        if set(params) - _LIST_QUERY:
            raise ValidationError("Unsupported A2A REST Task list parameters")
        return "GET", httpx.URL(base + "/tasks", params=params), None
    if method in PUSH_METHODS:
        task_id = params.get("taskId")
        _text(task_id, "A2A Task identity")
        if task_id in {".", ".."}:
            raise ValidationError("A2A Task identity must identify one resource")
        url = base + "/tasks/" + quote(task_id, safe="") + "/pushNotificationConfigs"
        payload = {k: v for k, v in params.items() if k != "taskId"}
        if method == "CreateTaskPushNotificationConfig":
            return "POST", url, payload
        if method == "ListTaskPushNotificationConfigs":
            return "GET", httpx.URL(url, params=payload), None
        config_id = _config_id(payload.get("id"))
        verb = "DELETE" if method == "DeleteTaskPushNotificationConfig" else "GET"
        return verb, url + "/" + quote(config_id, safe=""), None
    if method not in _TASK_SUFFIXES:
        raise ValidationError("Operation has no A2A REST route")
    task_id = params.get("id")
    _text(task_id, "A2A Task identity")
    if task_id in {".", ".."}:
        raise ValidationError("A2A Task identity must identify one resource")
    url = base + "/tasks/" + quote(task_id, safe="") + _TASK_SUFFIXES[method]
    if method == "GetTask":
        if set(params) - {"id", "historyLength"}:
            raise ValidationError("Unsupported A2A REST Task query parameters")
        return (
            "GET",
            httpx.URL(url, params={key: val for key, val in params.items() if key != "id"}),
            None,
        )
    return "POST", url, params


def build_request(client, method, url, payload, *, stream=False):
    headers = client._version_headers(True)
    headers["Accept"] = (
        "text/event-stream, application/a2a+json, application/json"
        if stream
        else "application/a2a+json, application/json"
    )
    headers["Accept-Encoding"] = "identity"
    headers.pop("Last-Event-ID", None)
    if payload is not None:
        headers["Content-Type"] = _JSON_TYPE
    endpoint = httpx.URL(url)
    request = client._client.build_request(
        method, endpoint, json=payload, headers=headers, timeout=client._timeout
    )
    # HTTPX merges default client query parameters unless the final URL is pinned.
    request.url = endpoint
    return request


def raise_error(value, *, status=None):
    error = value.get("error") if type(value) is dict else None
    if type(error) is dict:
        code, label, details = error.get("code"), error.get("status"), error.get("details")
        if (
            type(code) is int
            and 400 <= code <= 599
            and (status is None or code == status)
            and type(label) is str
            and type(error.get("message")) is str
            and type(details) is list
        ):
            matches = {
                _ERROR_CODES[(code, label, detail["reason"])]
                for detail in details
                if type(detail) is dict
                and detail.get("@type") == "type.googleapis.com/google.rpc.ErrorInfo"
                and detail.get("domain") == "a2a-protocol.org"
                and type(detail.get("reason")) is str
                and (code, label, detail["reason"]) in _ERROR_CODES
            }
            if len(matches) == 1:
                raise A2ARemoteError(matches.pop())
    raise A2AError("A2A HTTP+JSON request failed")


async def read_json(response, max_bytes):
    media = response.headers.get("content-type", "").partition(";")[0].strip().lower()
    encoding = response.headers.get("content-encoding", "identity").strip().lower()
    status = response.status_code
    if (
        encoding != "identity"
        or media not in _JSON_TYPES
        or (status != 200 and not 400 <= status <= 599)
    ):
        raise A2AError("A2A HTTP+JSON response was refused")
    chunks = response.aiter_bytes() if response.is_stream_consumed else response.stream
    data = bytearray()
    async for chunk in chunks:
        if len(data) + len(chunk) > max_bytes:
            raise A2AError("A2A response exceeds its byte limit")
        data.extend(chunk)
    try:
        value = _loads(data)
    except (ValueError, RecursionError):
        raise A2AError("A2A HTTP+JSON response has invalid JSON") from None
    if status != 200:
        raise_error(value, status=status)
    return value
