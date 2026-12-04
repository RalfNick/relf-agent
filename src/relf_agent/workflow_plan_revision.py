"""Read-only topology of an adopted dynamic DAG revision."""

from dataclasses import asdict, dataclass
from itertools import islice

from .errors import NotFound, ValidationError
from .orchestration_types import _identifier
from .session_types import sha
from .types import digest

_RETAINED_REVISIONS = 32


@dataclass(frozen=True)
class WorkflowPlanNode:
    node_id: str
    member: str
    dependencies: tuple[str, ...]
    definition_digest: str


@dataclass(frozen=True)
class WorkflowPlanRevision:
    """An original adopted topology without task input, bindings or results."""

    run_id: str
    revision: int
    oldest_available: int
    proposal_digest: str
    nodes: tuple[WorkflowPlanNode, ...]

    def to_dict(self):
        return asdict(self)


def validate_revision(revision):
    if revision is not None and (type(revision) is not int or revision < 0):
        raise ValidationError("Plan revision must be a non-negative integer")


def select_revision(newest_first, revision):
    # Filter planning conclusions before passing this iterator. They never
    # identify an adopted DAG revision.
    available = dict(islice(newest_first, _RETAINED_REVISIONS))
    if revision is None:
        revision = next(iter(available), None)
        if revision is None:
            return None
    if revision not in available:
        raise NotFound("Adopted plan revision is outside the retained range")
    return revision, min(available), available[revision]


def topology(proposal):
    return digest(proposal), tuple(
        WorkflowPlanNode(node["id"], node["member"], tuple(node["depends_on"]), digest(node))
        for node in proposal["nodes"]
    )


def local_revision(run, revision):
    """Project one retained revision from a previously authorized Local record."""
    records = run.get("orchestration", {}).get("revisions", ())
    selected = select_revision(
        (
            (entry["plan_revision"], entry["proposal"])
            for entry in reversed(records)
            if "plan_revision" in entry
        ),
        revision,
    )
    if selected is None:
        return None
    number, oldest, proposal = selected
    return WorkflowPlanRevision(run["id"], number, oldest, *topology(proposal))


def decode_revision(value):
    if type(value) is not dict or value.keys() != WorkflowPlanRevision.__dataclass_fields__.keys():
        raise ValidationError("Invalid Workflow plan revision")
    revision, oldest = value["revision"], value["oldest_available"]
    validate_revision(revision)
    validate_revision(oldest)
    if (
        type(value["run_id"]) is not str
        or not value["run_id"]
        or revision is None
        or oldest is None
        or not 0 <= revision - oldest < _RETAINED_REVISIONS
        or type(value["nodes"]) not in (list, tuple)
        or not 1 <= len(value["nodes"]) <= 256
    ):
        raise ValidationError("Invalid Workflow plan revision")
    sha(value["proposal_digest"])
    nodes = []
    for node in value["nodes"]:
        if (
            type(node) is not dict
            or node.keys() != WorkflowPlanNode.__dataclass_fields__.keys()
            or type(node["dependencies"]) not in (tuple, list)
            or len(node["dependencies"]) >= 256
        ):
            raise ValidationError("Invalid Workflow plan node")
        node_id = _identifier(node["node_id"])
        member = _identifier(node["member"])
        dependencies = tuple(_identifier(name) for name in node["dependencies"])
        sha(node["definition_digest"])
        nodes.append(WorkflowPlanNode(node_id, member, dependencies, node["definition_digest"]))
    ids = {node.node_id for node in nodes}
    if len(ids) != len(nodes) or any(
        node.node_id in node.dependencies or not ids.issuperset(node.dependencies) for node in nodes
    ):
        raise ValidationError("Invalid Workflow plan topology")
    return WorkflowPlanRevision(**{**value, "nodes": tuple(nodes)})
