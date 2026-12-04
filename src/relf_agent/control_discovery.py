"""Bounded observations from the original scoped execution controls."""

from contextlib import aclosing
from dataclasses import asdict
from types import SimpleNamespace

from .errors import DefinitionMismatch
from .types import RUN_INTERACTION_CLOSED_STATES
from .user_input import PendingInput


def snapshot_inputs(snapshot, scope, *, release_digest=None, aggregate=False):
    """Project questions only when the snapshot is their original owner."""
    inputs, seen = [], set()
    for item in snapshot.pending:
        if item.get("kind") != "input":
            continue
        owner = item.get("owner")
        if type(owner) is not dict:
            raise DefinitionMismatch("Input request is missing its original owner")
        if owner.get("run_id") != snapshot.run_id and aggregate:
            continue  # Parent caches are reread through their actual child controls.
        question = PendingInput.from_dict(
            {key: value for key, value in item.items() if key not in {"kind", "run_id", "call_id"}}
        )
        if (
            question.owner
            != {
                "run_id": snapshot.run_id,
                "release_digest": release_digest or question.owner["release_digest"],
                "scope": asdict(scope),
            }
            or question.pending_id in seen
        ):
            raise DefinitionMismatch("Input request differs from its original scoped owner")
        seen.add(question.pending_id)
        if len(seen) > 4096:
            raise DefinitionMismatch("Input controls exceed bounded question projection")
        inputs.append({"kind": "input", **question.to_dict()})
    return inputs


async def _observed_runs(controls, run_id, *, composite=False):
    controls.require_input_discovery(composite=composite)
    if "diagnostics" not in controls._bindings:
        snapshot = await controls.status(run_id)
        if snapshot.consistency != "authoritative":
            raise DefinitionMismatch("Control discovery requires an authoritative snapshot")
        yield snapshot, None, False, snapshot.state in RUN_INTERACTION_CLOSED_STATES
        return
    todo, seen = [(run_id, 0, None, None, False)], set()
    discovered = {run_id}
    while todo:
        owner, depth, expected_release, expected_manifest, closed = todo.pop()
        if owner in seen or len(seen) >= 4096 or depth > 16:
            raise DefinitionMismatch("Controls exceed bounded original ownership")
        seen.add(owner)
        info = await controls.input_diagnostics(owner)
        if (
            expected_release is not None
            and info.release_digest != expected_release
            or expected_manifest is not None
            and info.manifest != expected_manifest
        ):
            raise DefinitionMismatch("Control child differs from its original parent release")
        workflow = info.workflow or {}
        backend = workflow.get("backend")
        closed = closed or info.snapshot.state in RUN_INTERACTION_CLOSED_STATES
        yield info.snapshot, info.release_digest, backend == "temporal-parent", closed
        calls = workflow.get("children", [])
        if type(calls) is not list or len(seen) + len(todo) + len(calls) > 4096:
            raise DefinitionMismatch("Control child diagnostics exceed bounded ownership")
        if calls and depth >= 16:
            raise DefinitionMismatch("Control child diagnostics exceed bounded depth")
        if backend == "temporal-parent":
            from .temporal_agent_controls import child_identity, validate_pruning

            for call in calls:
                child, release = child_identity(controls.scope, owner, info, call)
                if child in discovered or len(discovered) >= 4096:
                    raise DefinitionMismatch("Control child ownership is cyclic or duplicated")
                discovered.add(child)
                if not call["started"] or call["settled"]:
                    validate_pruning(call, SimpleNamespace(run_id=child))
                    continue
                todo.append((child, depth + 1, release, info.manifest, closed))
        elif calls:
            if controls._async or "parent_run_id" not in controls._bindings:
                raise DefinitionMismatch("Control children require original verifiable ownership")
            for call in calls:
                if type(call) is not dict or type(call.get("run_id")) is not str:
                    raise DefinitionMismatch("Control child has no original Run identity")
                child = call["run_id"]
                if child in discovered or len(discovered) >= 4096:
                    raise DefinitionMismatch("Control child ownership is cyclic or duplicated")
                discovered.add(child)
                if await controls.input_parent(child) != owner:
                    raise DefinitionMismatch("Control child differs from its original parent")
                todo.append((child, depth + 1, None, None, closed))


async def pending_inputs(controls, run_id):
    """Read original diagnostics; this observer never hosts or drives a Run."""
    pending, questions = [], set()
    async with aclosing(_observed_runs(controls, run_id)) as runs:
        async for snapshot, release, aggregate, closed in runs:
            if closed:
                continue
            inputs = snapshot_inputs(
                snapshot, controls.scope, release_digest=release, aggregate=aggregate
            )
            for question in inputs:
                if question["pending_id"] in questions or len(questions) >= 4096:
                    raise DefinitionMismatch("Input controls exceed bounded original questions")
                questions.add(question["pending_id"])
                pending.append(question)
    return pending


async def failed_runs(controls, run_id):
    """Read only the failed branches with proven original ownership."""
    from .run_failure import observe_failures

    controls.require_input_discovery()
    if "diagnostics" not in controls._bindings:
        raise DefinitionMismatch("Failure trace requires original diagnostics")

    async def read_child(parent, info, call):
        child = call["run_id"]
        if (info.workflow or {}).get("backend") == "temporal-parent":
            from .temporal_agent_controls import child_identity

            _, release = child_identity(controls.scope, parent, info, call)
            if not call["started"]:
                raise DefinitionMismatch("Failed child was never dispatched")
            details = await controls.input_diagnostics(child)
            if details.release_digest != release or details.manifest != info.manifest:
                raise DefinitionMismatch("Failure child differs from its original parent release")
            return details
        if (
            "parent_run_id" not in controls._bindings
            or await controls.input_parent(child) != parent
        ):
            raise DefinitionMismatch("Failure child differs from its original parent")
        return await controls.input_diagnostics(child)

    root = await controls.input_diagnostics(run_id)
    async with aclosing(observe_failures(run_id, root, read_child)) as observations:
        return [(path, fields) async for _, path, fields in observations]


def snapshot_action_targets(snapshot, *, aggregate, closed):
    if aggregate:
        return []  # Parent snapshots can lag the actual child approval.
    approvals = [
        {
            "kind": "approval",
            "ownerTaskId": snapshot.run_id,
            "actionId": action.get("action_id"),
            "targetDigest": action.get("digest"),
        }
        for action in snapshot.pending
        if not closed and action.get("kind") is None
    ]
    return approvals + [
        {
            "kind": "reconciliation",
            "ownerTaskId": snapshot.run_id,
            "actionId": action.get("id"),
            "targetDigest": action.get("digest"),
        }
        for action in snapshot.actions
        if action.get("kind") == "tool" and action.get("status") == "outcome_unknown"
    ]


async def pending_action_targets(controls, run_id, *, composite=False):
    """Return approval and tool reconciliation identities without arguments or results."""
    pending = []
    async with aclosing(_observed_runs(controls, run_id, composite=composite)) as runs:
        async for snapshot, _, aggregate, closed in runs:
            pending.extend(snapshot_action_targets(snapshot, aggregate=aggregate, closed=closed))
            if len(pending) > 4096:
                raise DefinitionMismatch("Controls exceed bounded action targets")
    return pending
