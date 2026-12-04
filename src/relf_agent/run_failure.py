"""Project terminal failures from original managed Run observations."""

import re
from contextlib import aclosing
from dataclasses import replace

from .agent_run import RunFailure
from .errors import DefinitionMismatch, node_input_details

_MAX_RUNS = 4096
_MAX_DEPTH = 16


def _failed_calls(info, error):
    if error.get("code") != "child_run_failed":
        return []
    calls = (info.workflow or {}).get("children", [])
    if type(calls) is not list or any(type(call) is not dict for call in calls):
        raise DefinitionMismatch("Run failure requires original child call records")
    target = error.get("run_id")
    if target is not None:
        matching = [call for call in calls if call.get("run_id") == target]
        if len(matching) != 1:
            raise DefinitionMismatch("Failed child is missing from the original parent")
        return matching
    failed, cancelled = [], []
    for call in calls:
        snapshot = call.get("snapshot", {})
        if type(snapshot) is not dict:
            raise DefinitionMismatch("Run failure requires original child snapshot evidence")
        state = snapshot.get("state", call.get("state"))
        if state == "failed":
            failed.append(call)
        if state == "cancelled":
            cancelled.append(call)
    return failed or cancelled


async def observe_failures(root, info, read_child):
    if info.snapshot.state != "failed":
        return
    todo, seen = [(root, info, (root,), None)], {root}
    while todo:
        current, info, path, call = todo.pop()
        snapshot = info.snapshot
        if snapshot.run_id != current or snapshot.state not in {"failed", "cancelled"}:
            raise DefinitionMismatch("Original Run failure differs from its observed state")
        error = snapshot.error or {}
        if type(error) is not dict:
            raise DefinitionMismatch("Run failure requires an original error object")
        code = error.get("code")
        node_input = (
            node_input_details(error.get("node_input")) if code == "validation_error" else None
        )
        yield (
            info,
            path,
            {
                "state": snapshot.state,
                "code": code
                if isinstance(code, str) and re.fullmatch("[a-z0-9_]{1,128}", code)
                else None,
                "call_id": None if call is None else call["id"],
                "member": None if call is None else call["member"],
                "rejected_action_ids": tuple(
                    action["id"]
                    for action in snapshot.actions
                    if action.get("kind") == "tool" and action.get("approved") is False
                )
                if code == "approval_rejected"
                else (),
                **(node_input or {}),
            },
        )
        calls = _failed_calls(info, error)
        if len(seen) + len(calls) > _MAX_RUNS or calls and len(path) >= _MAX_DEPTH:
            raise DefinitionMismatch("Run failure trace exceeds its observed topology")
        children = []
        for call in calls:
            run_id = call.get("run_id")
            if (
                type(run_id) is not str
                or run_id in seen
                or any(type(call.get(key)) is not str for key in ("id", "member"))
            ):
                raise DefinitionMismatch("Run failure has a cyclic or invalid child identity")
            seen.add(run_id)
            details = await read_child(current, info, call)
            if details.snapshot.run_id != run_id:
                raise DefinitionMismatch("Run failure loaded another child")
            children.append((run_id, details, (*path, run_id), call))
        todo.extend(reversed(children))


async def failure_trace(root, info, read_child):
    result = []
    async with aclosing(observe_failures(root.run_id, info, read_child)) as observations:
        async for details, path, fields in observations:
            ref = replace(root, run_id=path[-1], release_digest=details.release_digest)
            result.append(RunFailure(ref=ref, path=path, **fields))
    return tuple(result)
