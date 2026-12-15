"""Bounded DAG checkpoints projected by the original execution authority."""

import copy
from dataclasses import asdict, dataclass

from .errors import NotFound, ValidationError
from .session_types import sha
from .types import canonical, digest
from .workflow import _state_view
from .workflow_progress import (
    WorkflowNodeProgress,
    WorkflowProgress,
    decode_workflow_progress,
    workflow_progress,
)

_MAX_RETIRED = 8
_SOURCES = ("current", "patch", "replan", "node")
_STATE_STATUSES = ("available", "undeclared", "invalid_projection")
_DEPENDENCIES = ("dependencies", "selected_dependencies")


@dataclass(frozen=True)
class WorkflowCheckpoint:
    """Plan progress, adopted result identities and declared shared state."""

    source: str
    proposal_digest: str
    progress: WorkflowProgress
    result_digests: dict[str, str]
    graph_state_status: str
    graph_state: dict | None

    def to_dict(self):
        return asdict(self)


def project_checkpoint(run_id, run_state, state_revision, flow, source):
    graph = flow if "plan" in flow else flow["dag"]
    progress = workflow_progress(run_id, run_state, state_revision, flow)
    states, plan = graph["nodes"], graph["plan"]
    results = {
        name: digest(record["result"])
        for name, record in states.items()
        if record["state"] == "completed"
    }
    graph_state, status = None, "undeclared"
    if "state" in plan:
        try:
            graph_state = copy.deepcopy(_state_view(plan, states))
            status = "available"
        except ValidationError:
            # A partial projection can fail the workflow's state Schema.
            # Observability must never turn that into an execution failure.
            status = "invalid_projection"
    return WorkflowCheckpoint(
        source,
        digest(plan if progress.kind == "graph" else graph["proposal"]),
        progress,
        results,
        status,
        graph_state,
    )


def _archive(archive, run_id, run_state, state_revision, flow, source):
    key = str(flow["plan_revision"])
    if key not in archive:
        archive[key] = encode_checkpoint(
            project_checkpoint(run_id, run_state, state_revision, flow, source)
        )
        if len(archive) > _MAX_RETIRED:
            del archive[min(archive, key=int)]


def archive_local(run, source):
    flow = run["orchestration"]
    if flow.get("dag") is not None:
        from .local_dag_fork import archive

        archive(run)
        _archive(
            run.setdefault("plan_checkpoints", {}),
            run["id"],
            run["state"],
            run["revision"],
            flow,
            source,
        )


def temporal_flow(state):
    if getattr(state, "kind", None) != "dynamic" or state.definition.get("plan_mode") != "dag":
        return {}
    return {
        "kind": state.kind,
        "plan_revision": state.plan_revision,
        "dag": state.dag,
        "children": state.children,
    }


def archive_temporal(state, source):
    flow = temporal_flow(state)
    if flow.get("dag") is not None:
        from .temporal_graph_fork import archive_source

        archive_source(state)
        if not hasattr(state, "_plan_checkpoints"):
            state._plan_checkpoints = {}
        _archive(
            state._plan_checkpoints,
            state.run_id,
            state.state,
            state.revision,
            flow,
            source,
        )


def inspect_checkpoint(run_id, run_state, state_revision, flow, archive, revision):
    current = flow["plan_revision"] if flow.get("dag") is not None else None
    if revision is None:
        revision = current if current is not None else max(map(int, archive), default=None)
        if revision is None:
            return None
    if str(revision) in archive:
        value = decode_checkpoint(archive[str(revision)])
        if (
            value.source not in {"patch", "replan"}
            or value.progress.run_id != run_id
            or value.progress.plan_revision != revision
        ):
            raise ValidationError("Stored checkpoint belongs to another Run or revision")
        return value
    if revision != current:
        raise NotFound("Plan checkpoint is unavailable for this revision")
    return project_checkpoint(run_id, run_state, state_revision, flow, "current")


def encode_checkpoint(checkpoint):
    """Store dependency edges by node position to bound dense DAG payloads."""
    encoded = checkpoint.to_dict()
    nodes = encoded["progress"]["nodes"]
    positions = {node["node_id"]: index for index, node in enumerate(nodes)}
    for node in nodes:
        for field in _DEPENDENCIES:
            if node[field] is not None:
                node[field] = tuple(positions[reference] for reference in node[field])
    return {**encoded, "wire_version": 1}


def _decode_progress(progress):
    nodes = progress.get("nodes") if type(progress) is dict else None
    if (
        type(nodes) not in (list, tuple)
        or not 1 <= len(nodes) <= 256
        or any(
            type(row) is not dict or row.keys() != WorkflowNodeProgress.__dataclass_fields__.keys()
            for row in nodes
        )
    ):
        raise ValidationError("Invalid compact Workflow progress")
    names = tuple(row["node_id"] for row in nodes)
    expanded = []
    for row in nodes:
        node = dict(row)
        for field in _DEPENDENCIES:
            references = row[field]
            if field == "selected_dependencies" and references is None:
                continue
            if (
                type(references) not in (list, tuple)
                or len(references) >= 256
                or any(
                    type(index) is not int or not 0 <= index < len(names) for index in references
                )
            ):
                raise ValidationError("Invalid Workflow checkpoint dependency")
            node[field] = tuple(names[index] for index in references)
        expanded.append(node)
    return decode_workflow_progress({**progress, "nodes": expanded})


def decode_checkpoint(value):
    if (
        type(value) is not dict
        or value.keys() != {*WorkflowCheckpoint.__dataclass_fields__, "wire_version"}
        or type(value["wire_version"]) is not int
        or value["wire_version"] != 1
        or value["source"] not in _SOURCES
        or value["graph_state_status"] not in _STATE_STATUSES
        or type(value["result_digests"]) is not dict
    ):
        raise ValidationError("Invalid Workflow checkpoint")
    progress = _decode_progress(value["progress"])
    if (progress.kind != "dynamic" and value["source"] != "node") or set(
        value["result_digests"]
    ) != {node.node_id for node in progress.nodes if node.state == "completed"}:
        raise ValidationError("Checkpoint results differ from original completed nodes")
    sha(value["proposal_digest"])
    for result in value["result_digests"].values():
        sha(result)
    state = value["graph_state"]
    if (
        (type(state) is not dict or len(canonical(state).encode("utf-8")) > 1_048_576)
        if value["graph_state_status"] == "available"
        else state is not None
    ):
        raise ValidationError("Invalid Workflow checkpoint graph state")
    return WorkflowCheckpoint(
        value["source"],
        value["proposal_digest"],
        progress,
        dict(value["result_digests"]),
        value["graph_state_status"],
        copy.deepcopy(state),
    )
