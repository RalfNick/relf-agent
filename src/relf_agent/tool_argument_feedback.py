"""Pure feedback for a complete tool batch that never entered dispatch."""

from .decisions import validate_call_ids
from .errors import AuthorizationDenied, ValidationError
from .schema_validation import is_valid
from .types import canonical

TOOL_ARGUMENT_FEEDBACK_PREFIX = "Tool argument validation: "


def is_tool_argument_feedback(message):
    return (
        message.get("role") == "user"
        and isinstance(message.get("content"), str)
        and message["content"].startswith(TOOL_ARGUMENT_FEEDBACK_PREFIX)
    )


def invalid_tool_arguments(spec, proposal, manifests, prepared_tools):
    if not spec.max_argument_corrections or not proposal.tool_calls:
        return []
    offered = {description["function"]["name"] for description in prepared_tools}
    if any(call.name not in spec.tools or call.name not in offered for call in proposal.tool_calls):
        raise AuthorizationDenied("Tool was not authorized and offered to the model")
    validate_call_ids([call.call_id for call in proposal.tool_calls if call.call_id])
    return sorted(
        {
            call.name
            for call in proposal.tool_calls
            if not is_valid(call.arguments, manifests[call.name]["input_schema"])
        }
    )


def feedback_message(actions, node, decisions, step, invalid):
    corrections = sum(
        action["node"] == node and "argument_feedback" in action for action in actions
    )
    if corrections >= step.max_argument_corrections or decisions >= step.max_decisions:
        raise ValidationError("Model tool arguments do not match Schema")
    return {
        "role": "user",
        "content": (
            TOOL_ARGUMENT_FEEDBACK_PREFIX + "The entire batch was declined before execution. "
            "Use the published schemas to correct the invalid calls and propose any needed tools again. "
            "Tools with invalid arguments: " + canonical(invalid)
        ),
    }
