"""Read-only checkpoints at durable adoption of Workflow graph nodes."""

from dataclasses import asdict, dataclass

from .errors import NotFound, ValidationError
from .orchestration_types import _identifier
from .types import canonical
from .workflow_checkpoint import (
    decode_checkpoint,
    encode_checkpoint,
    project_checkpoint,
    temporal_flow,
)
from .workflow_events import WorkflowNodeTransition, decode_transitions
from .workflow_progress import WorkflowNodeProgress

_ADOPTED = {"completed", "failed", "skipped"}
_MAX_ENTRIES = 8
_MAX_BYTES = 4 * 1024**2


@dataclass(frozen=True)
class WorkflowNodeCheckpoint:
    """The state committed at one adoption and the revision its commit replaced."""

    run_id: str
    plan_revision: int | None
    based_on_revision: int
    run_state: str
    proposal_digest: str
    transitions: tuple[WorkflowNodeTransition, ...]
    nodes: tuple[WorkflowNodeProgress, ...]
    result_digests: dict[str, str]
    graph_state_status: str
    graph_state: dict | None

    def to_dict(self):
        return asdict(self)


def validate_location(node_id, plan_revision):
    _identifier(node_id)
    if plan_revision is not None and (type(plan_revision) is not int or plan_revision < 0):
        raise ValidationError("Node checkpoint requires a non-negative plan revision or None")


def _terminal_rows(data):
    return [row for row in (data or {}).get("workflow_nodes", ()) if row["state"] in _ADOPTED]


def _save(archive, run_id, run_state, revision, flow, rows):
    key = str(revision)
    snapshot = project_checkpoint(run_id, run_state, revision, flow, "node")
    view = {"changes": rows, "snapshot": encode_checkpoint(snapshot)}
    size = len(canonical(view).encode("utf-8"))
    archive[key] = {"view": view, "bytes": size}
    total = sum(entry["bytes"] for entry in archive.values())
    while len(archive) > _MAX_ENTRIES or total > _MAX_BYTES:
        total -= archive.pop(min(archive, key=int))["bytes"]


def capture_local(run, data):
    flow = run.get("orchestration", {})
    rows = _terminal_rows(data)
    if rows and flow.get("dag") is not None:
        _save(
            run.setdefault("node_checkpoints", {}),
            run["id"],
            run["state"],
            run["revision"],
            flow,
            rows,
        )


def capture_static_local(run, rows):
    if rows:
        _save(
            run.setdefault("node_checkpoints", {}),
            run["id"],
            run["state"],
            run["revision"],
            {**run["workflow"], "plan": run["plan"]},
            rows,
        )


def capture_temporal(state, data):
    rows = _terminal_rows(data)
    if not rows:
        return
    flow = (
        {**state.dag, "children": state.children}
        if state.kind == "graph" and state.dag is not None
        else temporal_flow(state)
    )
    if "plan" in flow or flow.get("dag") is not None:
        if not hasattr(state, "_node_checkpoints"):
            state._node_checkpoints = {}
        _save(state._node_checkpoints, state.run_id, state.state, state.revision, flow, rows)


def find_view(archive, node_id, plan_revision):
    for entry in archive.values():
        view = entry["view"]
        if any(
            row["node_id"] == node_id and row["plan_revision"] == plan_revision
            for row in view["changes"]
        ):
            return view
    raise NotFound("No retained adoption checkpoint for this node and plan revision")


def read_local_node_checkpoint(run_id, run, node_id, plan_revision):
    view = find_view(run.get("node_checkpoints", {}), node_id, plan_revision)
    return decode_node_checkpoint(view, run_id, node_id, plan_revision)


def decode_node_checkpoint(value, run_id, node_id, plan_revision):
    if type(value) is not dict or value.keys() != {"changes", "snapshot"}:
        raise ValidationError("Invalid Workflow node checkpoint")
    changes = decode_transitions(value["changes"])
    snapshot = decode_checkpoint(value["snapshot"])
    progress = snapshot.progress
    nodes = {node.node_id: node for node in progress.nodes}
    if (
        snapshot.source != "node"
        or progress.run_id != run_id
        or progress.plan_revision != plan_revision
        or not any(change.node_id == node_id for change in changes)
        or any(
            change.plan_revision != plan_revision
            or change.state not in _ADOPTED
            or change.node_id not in nodes
            or nodes[change.node_id].state != change.state
            or nodes[change.node_id].call_id != change.call_id
            or nodes[change.node_id].owner_run_id not in {None, change.child_run_id or run_id}
            for change in changes
        )
    ):
        raise ValidationError("Node checkpoint differs from its original adoption")
    return WorkflowNodeCheckpoint(
        run_id,
        plan_revision,
        progress.state_revision,
        progress.state,
        snapshot.proposal_digest,
        changes,
        progress.nodes,
        snapshot.result_digests,
        snapshot.graph_state_status,
        snapshot.graph_state,
    )
