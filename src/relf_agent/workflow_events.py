"""Node lifecycle metadata on the original Run event sequence."""

import re
from dataclasses import dataclass

from .errors import ValidationError

_STATES = {
    "workflow_node_started": "scheduled",
    "workflow_node_completed": "completed",
    "workflow_alternative_failed": "failed",
    "workflow_node_skipped": "skipped",
}


@dataclass(frozen=True)
class WorkflowNodeTransition:
    node_id: str
    state: str
    plan_revision: int | None = None
    call_id: str | None = None
    child_run_id: str | None = None

    def __post_init__(self):
        if (
            type(self.node_id) is not str
            or re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,63}", self.node_id) is None
            or type(self.state) is not str
            or self.state not in _STATES.values()
            or self.plan_revision is not None
            and (type(self.plan_revision) is not int or self.plan_revision < 0)
            or (self.call_id is None) != (self.child_run_id is None)
            or any(
                type(value) is not str or not value or len(value) > 1024
                for value in (self.call_id, self.child_run_id)
                if value is not None
            )
        ):
            raise ValidationError("Invalid Workflow node transition")


def node_transition(node_id, state, *, revision=None, call=None):
    return {
        "node_id": node_id,
        "state": state,
        "plan_revision": revision,
        "call_id": call["id"] if call is not None else None,
        "child_run_id": call["run_id"] if call is not None else None,
    }


def node_transitions(event):
    if "workflow_nodes" not in event.data:
        # Existing Local graph events already carry the committed node ID.
        state = _STATES.get(event.kind)
        if state is not None and "node_id" in event.data:
            return (WorkflowNodeTransition(event.data["node_id"], state),)
        return ()
    return decode_transitions(event.data["workflow_nodes"])


def decode_transitions(rows):
    fields = WorkflowNodeTransition.__dataclass_fields__
    if (
        type(rows) is not list
        or not 1 <= len(rows) <= 256
        or any(type(row) is not dict or row.keys() != fields.keys() for row in rows)
    ):
        raise ValidationError("Invalid Workflow node transition fields")
    parsed = tuple(WorkflowNodeTransition(**row) for row in rows)
    if len({row.node_id for row in parsed}) != len(parsed):
        raise ValidationError("Duplicate node in a Workflow transition event")
    return parsed
