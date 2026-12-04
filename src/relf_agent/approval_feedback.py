"""Record a rejected model tool call without creating execution evidence."""

from .errors import DefinitionMismatch, ValidationError
from .types import canonical

MODEL_FEEDBACK = "model_feedback"


def validate_rejection_mode(mode, requires_approval):
    if type(mode) is not str or mode not in ("fail", MODEL_FEEDBACK):
        raise ValidationError("Unknown approval rejection policy")
    if mode == MODEL_FEEDBACK and requires_approval is not True:
        raise ValidationError("Model feedback requires a regular tool with explicit approval")


def rejection_message(action):
    if (
        action["kind"] != "tool"
        or action["status"] != "waiting_approval"
        or action["attempts"]
        or action["approved"] is not False
    ):
        raise DefinitionMismatch("Approval feedback requires an unexecuted pending tool call")
    action.update(status="failed", approval_feedback=True)
    return {
        "role": "tool",
        "tool_call_id": action["call_id"],
        "content": canonical({"error": {"code": "approval_rejected"}, "executed": False}),
    }


def tool_pending(action):
    if "approval_feedback" in action:
        if (
            action["approval_feedback"] is not True
            or action["status"] != "failed"
            or action["approved"] is not False
            or action["attempts"]
        ):
            raise DefinitionMismatch("Rejected tool feedback conflicts with original execution")
        return False
    return action["status"] != "completed"
