"""Portable, read-only observations of an adopted graph."""

from dataclasses import asdict, dataclass

from .errors import DefinitionMismatch, ValidationError

_BLOCKED = {"waiting_approval", "waiting_input", "waiting_reconciliation", "outcome_unknown"}
_CONTROL_STATES = {
    "approval": "waiting_approval",
    "coding_file_approval": "waiting_approval",
    "input": "waiting_input",
    "reconciliation": "waiting_reconciliation",
}
_STATES = _BLOCKED | {
    "pending",
    "queued",
    "running",
    "completed",
    "succeeded",
    "failed",
    "cancelled",
    "cancelling",
    "skipped",
}


@dataclass(frozen=True)
class WorkflowNodeProgress:
    """A node and the original dependencies available at its admission."""

    node_id: str
    state: str
    dependencies: tuple[str, ...]
    selected_dependencies: tuple[str, ...] | None
    owner_run_id: str | None
    call_id: str | None
    child_state: str | None
    failure_source: str | None
    min_successes: int | None


@dataclass(frozen=True)
class WorkflowProgress:
    """The adopted graph at one observed parent revision."""

    run_id: str
    kind: str
    state: str
    state_revision: int
    plan_revision: int | None
    nodes: tuple[WorkflowNodeProgress, ...]
    schema_version: int = 1

    def to_dict(self):
        return asdict(self)


def workflow_progress(run_id, run_state, state_revision, flow, *, read_child=None):
    if "plan" in flow and "nodes" in flow:
        graph, kind = flow, "graph"
    elif flow.get("dag") is not None:
        graph, kind = flow["dag"], flow.get("kind", "dynamic")
    else:
        return None

    records = graph["nodes"]
    calls = {call["id"]: call for call in flow.get("children", ())}
    nodes = []
    for node in graph["plan"]["nodes"]:
        node_id = node["id"]
        record = records[node_id]
        state = record["state"]
        call_id = record.get("call_id")
        owner = child_state = None
        observed = {}
        if call_id is not None:
            call = calls.get(call_id)
            if call is None:
                raise DefinitionMismatch("Graph node lacks its original child observation")
            if call.get("started", True):
                owner = call["run_id"]
            observed = call.get("snapshot", {}) if read_child is None else read_child(call)
            if observed and observed["run_id"] != call["run_id"]:
                raise DefinitionMismatch("Graph node observation belongs to another child")
            child_state = observed.get("state", call.get("state"))
        elif "input" in record:
            owner = run_id
        if state == "running":
            if child_state in _BLOCKED:
                state = child_state
            elif owner == run_id and flow.get("current") == node_id:
                if run_state in _BLOCKED:
                    state = run_state
            else:
                # Composite children may stay running with a recorded control
                # in their own tree. Use the parent's adopted observation only.
                controls = {
                    _CONTROL_STATES.get(item.get("kind", "approval"))
                    for item in observed.get("pending", ())
                }
                for blocked in ("waiting_reconciliation", "waiting_approval", "waiting_input"):
                    if blocked in controls:
                        state = blocked
                        break
        dependencies = tuple(node["depends_on"])
        selected = None
        if "joined" in record:
            selected = tuple(record["joined"])
        elif "min_successes" not in node and (call_id is not None or "input" in record):
            selected = tuple(dep for dep in dependencies if records[dep]["state"] != "skipped")
        nodes.append(
            WorkflowNodeProgress(
                node_id,
                state,
                dependencies,
                selected,
                owner,
                call_id,
                child_state,
                node.get("on_failure_of"),
                node.get("min_successes"),
            )
        )
    return WorkflowProgress(
        run_id,
        kind,
        run_state,
        state_revision,
        flow["plan_revision"] if kind == "dynamic" else None,
        tuple(nodes),
    )


def decode_workflow_progress(value):
    fields = WorkflowProgress.__dataclass_fields__
    if (
        type(value) is not dict
        or value.keys() != fields.keys()
        or type(value["schema_version"]) is not int
        or value["schema_version"] != 1
        or value["kind"] not in ("graph", "dynamic")
        or type(value["state_revision"]) is not int
        or value["state_revision"] < 0
        or (
            (type(value["plan_revision"]) is not int or value["plan_revision"] < 0)
            if value["kind"] == "dynamic"
            else value["plan_revision"] is not None
        )
        or not _text(value["run_id"])
        or not _state(value["state"])
        or type(value["nodes"]) not in (list, tuple)
        or not 1 <= len(value["nodes"]) <= 256
    ):
        raise ValidationError("Invalid Workflow progress response")
    nodes = tuple(_decode_node(row) for row in value["nodes"])
    node_ids = {node.node_id for node in nodes}
    if len(node_ids) != len(nodes) or any(
        not set(node.dependencies) <= node_ids
        or node.selected_dependencies is not None
        and not set(node.selected_dependencies) <= set(node.dependencies)
        for node in nodes
    ):
        raise ValidationError("Invalid Workflow progress node lineage")
    return WorkflowProgress(**{**value, "nodes": nodes})


def _text(value, limit=1024):
    return type(value) is str and 0 < len(value) <= limit


def _state(value):
    return type(value) is str and value in _STATES


def _dependencies(value):
    return (
        type(value) in (list, tuple)
        and len(value) <= 256
        and all(_text(name, 64) for name in value)
    )


def _decode_node(row):
    if (
        type(row) is not dict
        or row.keys() != WorkflowNodeProgress.__dataclass_fields__.keys()
        or not _text(row["node_id"], 64)
        or not _state(row["state"])
        or not _dependencies(row["dependencies"])
        or row["selected_dependencies"] is not None
        and not _dependencies(row["selected_dependencies"])
        or any(not _text(row[key]) for key in ("owner_run_id", "call_id") if row[key] is not None)
        or row["failure_source"] is not None
        and not _text(row["failure_source"], 64)
        or row["child_state"] is not None
        and not _state(row["child_state"])
        or row["min_successes"] is not None
        and (type(row["min_successes"]) is not int or not 1 <= row["min_successes"] <= 256)
    ):
        raise ValidationError("Invalid Workflow progress node")
    selected = row["selected_dependencies"]
    return WorkflowNodeProgress(
        **{
            **row,
            "dependencies": tuple(row["dependencies"]),
            "selected_dependencies": tuple(selected) if selected is not None else None,
        }
    )
