"""Scoped JSON-RPC view of original Run failures."""

import re

from .control_discovery import failed_runs
from .errors import ValidationError, node_input_details
from .messaging import _text
from .run_failure import _MAX_DEPTH, _MAX_RUNS

EXTENSION = "urn:ralf:a2a:failure-trace:v1"
METHOD = "tasks/failureTrace"
_FIELDS = {"taskId", "path", "state", "code", "callId", "member", "rejectedActionIds"}
_NODE = {"nodeId", "stage"}


def trace_request(params):
    if type(params) is not dict or set(params) != {"id"}:
        raise ValidationError("Failure trace requires an original Task ID")
    _text(params["id"], "Failure trace Task ID")
    return params


async def task_failure_trace(controls, params):
    task_id = trace_request(params)["id"]
    failures = []
    for path, fields in await failed_runs(controls, task_id):
        failures.append(
            {
                "taskId": path[-1],
                "path": list(path),
                "state": fields["state"],
                "code": fields["code"],
                "callId": fields["call_id"],
                "member": fields["member"],
                "rejectedActionIds": list(fields["rejected_action_ids"]),
                **(
                    {"nodeId": fields["node_id"], "stage": fields["stage"]}
                    if "node_id" in fields
                    else {}
                ),
            }
        )
    return trace_response({"taskId": task_id, "failures": failures}, params)


def trace_response(value, params):
    task_id = trace_request(params)["id"]
    if (
        type(value) is not dict
        or set(value) != {"taskId", "failures"}
        or value["taskId"] != task_id
        or type(value["failures"]) is not list
        or len(value["failures"]) > _MAX_RUNS
    ):
        raise ValidationError("Invalid Task failure trace")
    seen = {}
    for item in value["failures"]:
        if type(item) is not dict or set(item) not in (_FIELDS, _FIELDS | _NODE):
            raise ValidationError("Invalid Task failure record")
        owner, path, state, code = item["taskId"], item["path"], item["state"], item["code"]
        _text(owner, "Failed Task ID")
        if (
            owner in seen
            or type(path) is not list
            or not 1 <= len(path) <= _MAX_DEPTH
            or path[0] != task_id
            or path[-1] != owner
            or state not in ("failed", "cancelled")
            or code is not None
            and (type(code) is not str or not re.fullmatch(r"[a-z0-9_]{1,128}", code))
        ):
            raise ValidationError("Invalid Task failure identity or state")
        for entry in path:
            _text(entry, "Failure path Task ID")
        if not seen:
            if (
                path != [task_id]
                or state != "failed"
                or item["callId"] is not None
                or item["member"] is not None
            ):
                raise ValidationError("Failure trace does not begin at its original Task")
        else:
            if len(path) < 2 or seen.get(path[-2]) != (path[:-1], "child_run_failed"):
                raise ValidationError("Failure record has no observed parent")
            _text(item["callId"], "Failure call ID")
            _text(item["member"], "Failure member")
        if "nodeId" in item and (
            code != "validation_error"
            or node_input_details({"node_id": item["nodeId"], "stage": item["stage"]}) is None
        ):
            raise ValidationError("Invalid failed node diagnostic")
        actions = item["rejectedActionIds"]
        if (
            type(actions) is not list
            or len(actions) > _MAX_RUNS
            or actions
            and code != "approval_rejected"
        ):
            raise ValidationError("Invalid rejected Action identities")
        for action in actions:
            _text(action, "Rejected Action ID")
        if len(set(actions)) != len(actions):
            raise ValidationError("Repeated rejected Action identity")
        seen[owner] = path, code
    return value
