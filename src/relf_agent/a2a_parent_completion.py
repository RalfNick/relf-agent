"""Optional scoped JSON-RPC projection of parent verification metadata."""

from .errors import ValidationError
from .messaging import _text
from .parent_completion_inspection import ParentCompletionInspection

EXTENSION = "urn:ralf:a2a:parent-completion:v1"
METHOD = "tasks/parentCompletion"


def inspection_request(params):
    if type(params) is not dict or set(params) != {"id"}:
        raise ValidationError("Parent completion requires an original Task ID")
    _text(params["id"], "Parent completion Task ID")
    return params


def inspection_response(value, params):
    if (
        type(value) is not dict
        or set(value) != {"taskId", "inspection"}
        or value["taskId"] != inspection_request(params)["id"]
    ):
        raise ValidationError("Parent completion response differs from its original Task")
    if value["inspection"] is None:
        return None
    result = ParentCompletionInspection.from_dict(value["inspection"])
    if result.run_id != value["taskId"]:
        raise ValidationError("Parent completion observation differs from its original Task")
    return result
