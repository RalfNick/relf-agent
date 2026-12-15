"""Read a Workflow node adoption from the original scoped execution authority."""

from dataclasses import asdict

from .errors import ValidationError
from .messaging import _text
from .workflow_checkpoint import WorkflowCheckpoint, encode_checkpoint
from .workflow_node_checkpoint import (
    WorkflowNodeCheckpoint,
    decode_node_checkpoint,
    validate_location,
)
from .workflow_progress import WorkflowProgress, decode_workflow_progress

EXTENSION = "urn:ralf:a2a:node-checkpoint:v1"
METHOD = "tasks/nodeCheckpoint"


def checkpoint_request(params):
    if type(params) is not dict or set(params) not in (
        {"id", "nodeId"},
        {"id", "nodeId", "planRevision"},
    ):
        raise ValidationError("Node checkpoint requires its original Task ID and node ID")
    _text(params["id"], "Node checkpoint Task ID")
    if "planRevision" in params and params["planRevision"] is None:
        raise ValidationError("Omit the plan revision for static graph nodes")
    validate_location(params["nodeId"], params.get("planRevision"))
    return params


def checkpoint_response(value, params):
    params = checkpoint_request(params)
    run_id = params["id"]
    if (
        type(value) is not dict
        or set(value) != {"taskId", "checkpoint"}
        or value["taskId"] != run_id
    ):
        raise ValidationError("Node checkpoint belongs to another Task")
    return decode_node_checkpoint(
        value["checkpoint"], run_id, params["nodeId"], params.get("planRevision")
    )


async def read_checkpoint(controls, params):
    params = checkpoint_request(params)
    value = await controls.node_checkpoint(
        params["id"], params["nodeId"], plan_revision=params.get("planRevision")
    )
    if type(value) is not WorkflowNodeCheckpoint:
        raise ValidationError("Node checkpoint requires the original typed adoption")
    progress = WorkflowProgress(
        value.run_id,
        "graph" if value.plan_revision is None else "dynamic",
        value.run_state,
        value.based_on_revision,
        value.plan_revision,
        value.nodes,
    )
    snapshot = WorkflowCheckpoint(
        "node",
        value.proposal_digest,
        decode_workflow_progress(progress.to_dict()),
        value.result_digests,
        value.graph_state_status,
        value.graph_state,
    )
    response = {
        "taskId": params["id"],
        "checkpoint": {
            "changes": [asdict(transition) for transition in value.transitions],
            "snapshot": encode_checkpoint(snapshot),
        },
    }
    checkpoint_response(response, params)
    return response
