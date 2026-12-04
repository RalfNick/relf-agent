"""Native A2A ListTasks over a scoped, ordered read of committed Runs."""

import base64
import json
import re
from dataclasses import asdict, replace
from datetime import UTC, datetime

from .a2a import _NATIVE_STATES, _RPCError
from .a2a_v1 import _status, task
from .errors import AuthorizationDenied, DefinitionMismatch, NotFound, ValidationError
from .messaging import _integer, _text
from .run_listing import MAX_TIMESTAMP_NS, RootRunListingUnsupported, RootRunQuery, valid_timestamp
from .types import canonical, digest

_TIMESTAMP = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})")
_BILLION = 10**9
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_STATES = {
    "TASK_STATE_UNSPECIFIED": None,
    "TASK_STATE_AUTH_REQUIRED": (),
    "TASK_STATE_REJECTED": (),
}
for _original, _projected in _NATIVE_STATES.items():
    _enum = _status({"state": _projected})["state"]
    _STATES[_enum] = (*_STATES.get(_enum, ()), _original)


def _parse_timestamp(value):
    match = _TIMESTAMP.fullmatch(value) if type(value) is str else None
    if match is None:
        raise ValidationError("Invalid statusTimestampAfter")
    stamp, fraction, offset = match.groups()
    try:
        delta = datetime.fromisoformat(stamp + offset) - _EPOCH
    except (ValueError, OverflowError) as exc:
        raise ValidationError("Invalid statusTimestampAfter") from exc
    ns = (delta.days * 86400 + delta.seconds) * _BILLION + int((fraction or "").ljust(9, "0"))
    return max(0, min(MAX_TIMESTAMP_NS, ns))


def _timestamp(ns):
    seconds, fraction = divmod(ns, _BILLION)
    stamp = datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{stamp}.{fraction:09d}Z"


def _token(binding, key):
    return base64.urlsafe_b64encode(canonical([1, binding, *key]).encode()).decode().rstrip("=")


def _boundary(cursor, binding):
    if cursor == "":
        return None
    if type(cursor) is not str or len(cursor) > 4096 or not re.fullmatch(r"[a-zA-Z0-9_-]+", cursor):
        raise ValidationError("Invalid Task page token")
    try:
        value = json.loads(base64.urlsafe_b64decode(cursor + "=" * ((-len(cursor)) % 4)))
        if (
            type(value) is not list
            or len(value) != 4
            or value[:2] != [1, binding]
            or not valid_timestamp(value[2])
            or _token(binding, value[2:]) != cursor
        ):
            raise ValueError("Invalid page token identity")
        _text(value[3], "Page boundary Task identity")
        return value[2], value[3]
    except (ValueError, UnicodeError) as exc:
        raise ValidationError("Invalid Task page token") from exc


def _request(scope, params):
    if set(params) - {
        "contextId",
        "status",
        "pageSize",
        "pageToken",
        "historyLength",
        "statusTimestampAfter",
        "includeArtifacts",
    }:
        raise ValidationError("Invalid ListTasks parameters")
    limit = params.get("pageSize", 50)
    include = params.get("includeArtifacts", False)
    _integer(limit, "Task page size", 1, 100)
    _integer(params.get("historyLength", 0), "Task history length", 0, 2**31 - 1)
    if type(include) is not bool:
        raise ValidationError("includeArtifacts requires a boolean")
    context = params.get("contextId", "")
    if context != "":
        _text(context, "Task context identity")
    status = params.get("status", "TASK_STATE_UNSPECIFIED")
    if type(status) is not str or status not in _STATES:
        raise ValidationError("Invalid Task state filter")
    states = _STATES[status]
    since = (
        _parse_timestamp(params["statusTimestampAfter"])
        if "statusTimestampAfter" in params
        else None
    )
    binding = digest({"scope": asdict(scope), "context": context, "state": status, "since": since})
    before = _boundary(params.get("pageToken", ""), binding)
    return RootRunQuery(limit + 1, states, context or None, since, before, include), binding


async def list_page(app, controls, params, request_id):
    query, binding = _request(controls.scope, params)
    contextual = app._task_contexts_enabled
    history_enabled = contextual or app._native_input_replies_enabled
    history_length = params.get("historyLength", 0) if history_enabled else 0
    expected_context = query.run_id
    if contextual:
        from .a2a_context import observe_turn

        if expected_context:
            try:
                original = await observe_turn(controls, expected_context)
            except (NotFound, AuthorizationDenied):
                original = None
            if original is not None:
                ref, sequence, _ = original
                if sequence == 1:
                    query = replace(query, run_id=None, session_ref=ref)
                else:
                    query = replace(query, states=())
        if history_length and not app._native_input_replies_enabled:
            query = replace(query, include_result=True)
    try:
        page = await controls.page_root_runs(query)
    except RootRunListingUnsupported as exc:
        raise _RPCError(-32004, "Original authority does not support Task listing") from exc
    limit = query.limit - 1
    result = {"tasks": [], "totalSize": page.total, "pageSize": limit, "nextPageToken": ""}
    envelope = (
        result if request_id is None else {"jsonrpc": "2.0", "id": request_id, "result": result}
    )
    base_bytes = len(canonical(envelope).encode())
    task_bytes = 0
    include_artifacts = params.get("includeArtifacts", False)
    for index, (stamp, snapshot) in enumerate(page.entries[:limit]):
        value = await app._task_snapshot(controls, snapshot)
        token = _token(binding, (stamp, snapshot.run_id)) if index + 1 < len(page.entries) else ""
        timestamp = _timestamp(stamp) if stamp else None
        overhead = base_bytes + len(token)
        if timestamp:
            overhead += len(canonical({"timestamp": timestamp}).encode())
        if include_artifacts and "artifacts" not in value:
            overhead += len(',"artifacts":[]')
        value = await app._native_task(controls, value, history_length, response_overhead=overhead)
        if contextual and expected_context is not None and value["contextId"] != expected_context:
            raise DefinitionMismatch("Task list differs from the original Context")
        projected = task(value, include_question=app._native_input_replies_enabled)
        if timestamp:
            projected["status"]["timestamp"] = timestamp
        if include_artifacts:
            projected.setdefault("artifacts", [])
        else:
            projected.pop("artifacts", None)
        # Canonical JSON uses one comma between items. A base64url token adds only ASCII bytes.
        added = len(canonical(projected).encode()) + bool(result["tasks"])
        if base_bytes + task_bytes + added + len(token) > app._max_response:
            if not result["tasks"]:
                raise _RPCError(-32603, "One Task exceeds configured response limit")
            break
        task_bytes += added
        result["tasks"].append(projected)
        result["nextPageToken"] = token
    controls.verify()
    return result
