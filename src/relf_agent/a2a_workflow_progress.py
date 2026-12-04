"""Scoped JSON-RPC projection of the original Workflow progress view."""

from .errors import ValidationError
from .messaging import _text
from .workflow_progress import decode_workflow_progress

EXTENSION = "urn:ralf:a2a:workflow-progress:v1"
METHOD = "tasks/workflowProgress"


def progress_request(params):
    if type(params) is not dict or set(params) != {"id"}:
        raise ValidationError("Workflow progress requires its original Task ID")
    _text(params["id"], "Workflow progress Task ID")
    return params


def progress_response(value, params):
    task_id = progress_request(params)["id"]
    if (
        type(value) is not dict
        or set(value) != {"taskId", "progress"}
        or value["taskId"] != task_id
    ):
        raise ValidationError("Workflow progress belongs to another Task")
    if value["progress"] is None:
        return None
    progress = decode_workflow_progress(value["progress"])
    if progress.run_id != task_id:
        raise ValidationError("Workflow progress belongs to another Run")
    return progress
