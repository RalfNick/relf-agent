"""Read bounded, actionable input and effect control targets from one Run tree."""

import asyncio
from contextlib import aclosing
from dataclasses import asdict, dataclass

from .a2a_controls import action_target_key
from .control_discovery import _observed_runs, snapshot_action_targets, snapshot_inputs
from .errors import DefinitionMismatch, ValidationError
from .event_stream import _seconds
from .messaging import _text
from .types import RUN_INTERACTION_CLOSED_STATES, RUN_TERMINAL_STATES, Scope
from .user_input import PendingInput

METHOD = "tasks/interaction"
EXTENSION = "urn:ralf:a2a:run-interaction:v1"
_KIND = "ralf.run-interaction"
_STATES = RUN_INTERACTION_CLOSED_STATES | {
    "queued",
    "running",
    "waiting_input",
    "waiting_approval",
    "waiting_reconciliation",
    "outcome_unknown",
}


@dataclass(frozen=True)
class A2AInteractionWait:
    interaction: dict
    wait_reason: str


def interaction_request(params):
    if type(params) is not dict or set(params) != {"id"}:
        raise ValidationError("Run interaction requires its original Task ID")
    _text(params["id"], "Run interaction Task ID")
    return params


async def interaction(controls, params, *, composite):
    run_id = interaction_request(params)["id"]
    scope = asdict(controls.scope)
    targets = []
    async with aclosing(_observed_runs(controls, run_id, composite=composite)) as runs:
        async for snapshot, release, aggregate, closed in runs:
            targets.extend(snapshot_action_targets(snapshot, aggregate=aggregate, closed=closed))
            if not closed:
                for item in snapshot_inputs(
                    snapshot, controls.scope, release_digest=release, aggregate=aggregate
                ):
                    request = {key: value for key, value in item.items() if key != "kind"}
                    targets.append(
                        {
                            "kind": "input",
                            "ownerTaskId": snapshot.run_id,
                            "ownerStateRevision": snapshot.state_revision,
                            "request": request,
                        }
                    )
            if len(targets) > 4096:
                raise DefinitionMismatch("Run interaction exceeds bounded control targets")
    # Cancellation of the root during a sibling read still retires its questions
    # and approvals. An unresolved external effect can still need reconciliation.
    root = await controls.status(run_id)
    if root.consistency != "authoritative":
        raise DefinitionMismatch("Run interaction requires an authoritative root")
    if root.state in RUN_INTERACTION_CLOSED_STATES:
        targets = [target for target in targets if target["kind"] == "reconciliation"]
    controls.verify()
    return validate_interaction(
        {
            "kind": _KIND,
            "taskId": run_id,
            "scope": scope,
            "state": root.state,
            "stateRevision": root.state_revision,
            "controls": targets,
        },
        params,
    )


def _revision(value):
    if type(value) is not int or value < 0:
        raise ValidationError("Run interaction requires a nonnegative state revision")


def validate_interaction(value, params):
    task_id = interaction_request(params)["id"]
    if (
        type(value) is not dict
        or set(value) != {"kind", "taskId", "scope", "state", "stateRevision", "controls"}
        or value["kind"] != _KIND
        or value["taskId"] != task_id
        or type(value["state"]) is not str
        or value["state"] not in _STATES
        or type(value["scope"]) is not dict
        or set(value["scope"]) != {"workspace", "principal"}
        or type(value["controls"]) is not list
        or len(value["controls"]) > 4096
    ):
        raise ValidationError("Invalid Run interaction")
    scope = asdict(Scope(**value["scope"]))
    _revision(value["stateRevision"])
    seen = set()
    for target in value["controls"]:
        if type(target) is not dict:
            raise ValidationError("Invalid Run interaction target")
        kind = target.get("kind")
        if value["state"] in RUN_INTERACTION_CLOSED_STATES and kind != "reconciliation":
            raise ValidationError("Closed Run interaction contains a retired control")
        if kind == "input":
            if set(target) != {"kind", "ownerTaskId", "ownerStateRevision", "request"}:
                raise ValidationError("Invalid Run interaction input target")
            _revision(target["ownerStateRevision"])
            question = PendingInput.from_dict(target["request"])
            if (
                question.owner["scope"] != scope
                or question.owner["run_id"] != target["ownerTaskId"]
            ):
                raise ValidationError("Run interaction input differs from its original owner")
            key = ("input", question.pending_id)
        else:
            key = ("action", *action_target_key(target))
        if key in seen:
            raise ValidationError("Duplicate Run interaction target")
        seen.add(key)
    return value


async def wait_for_interaction(client, task_id, *, scope, wait_timeout, poll_interval):  # noqa: ASYNC109
    from .agent_runtime import seconds

    interval = _seconds(poll_interval, "Run interaction polling interval", 0.01, 60)
    timeout = None if wait_timeout is None else seconds(wait_timeout, "Wait timeout")
    loop = asyncio.get_running_loop()
    deadline = None if timeout is None else loop.time() + timeout
    current = await client.get_interaction(task_id, scope=scope)
    while True:
        if current["controls"]:
            return A2AInteractionWait(current, "control_available")
        if current["state"] in RUN_TERMINAL_STATES:
            return A2AInteractionWait(current, "state_reached")
        if deadline is not None and loop.time() >= deadline:
            break
        try:
            async with asyncio.timeout_at(deadline):
                await asyncio.sleep(interval)
                current = await client.get_interaction(task_id, scope=scope)
        except TimeoutError:
            break
    return A2AInteractionWait(current, "observation_timeout")
