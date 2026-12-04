"""An opt-in expert review using an ordinary managed Tool Action and graph branch."""

from dataclasses import asdict

from .errors import DefinitionMismatch, ValidationError
from .model_protocol import json_object
from .tools import ToolRegistry, ToolSpec
from .types import AgentSpec, ModelResponse, ToolCall, canonical
from .workflow import BranchCondition, GraphNode, GraphWorkflowSpec, InputMap, Literal, ValueRef

_NAME = "specialist-approval"
_STAGE = "relf-specialist-review"
_TOOL = ToolSpec(
    "review_specialist",
    "Approve sending these arguments to the named specialist.",
    {
        "type": "object",
        "properties": {"specialist": {"type": "string"}, "arguments": {"type": "object"}},
        "required": ["specialist", "arguments"],
        "additionalProperties": False,
    },
    requires_approval=True,
    approval_rejection="model_feedback",
    cost=0,
)
_DENIED = {"error": {"code": "approval_rejected"}, "executed": False}
_ACK = {"reviewed": True}


def _acknowledge(arguments, context):
    return dict(_ACK)


class SpecialistApproval:
    """The deterministic provider and registration for reviewed Agent delegation."""

    @property
    def identity(self):
        return {"kind": _NAME, "version": "1"}

    @staticmethod
    def tools():
        """Create a registry containing only the read-only review acknowledgement."""
        tools = ToolRegistry()
        tools.register(_TOOL, _acknowledge)
        return tools

    @staticmethod
    def wrap(agent, *, specialist=None):
        """Build a two-stage workflow that calls the original Agent after approval."""
        if not isinstance(agent, AgentSpec):
            raise ValidationError("Specialist approval requires an AgentSpec")
        name = agent.name if specialist is None else specialist
        if type(name) is not str or not name.strip() or len(name) > 256:
            raise ValidationError("Review requires a bounded specialist name")
        review = AgentSpec(
            _STAGE,
            "Request explicit approval before invoking the specialist.",
            (_TOOL.name,),
            provider=_NAME,
            max_decisions=2,
            model_credits=0,
            output_schema={
                "type": "object",
                "properties": {"approved": {"type": "boolean"}},
                "required": ["approved"],
                "additionalProperties": False,
            },
        )
        return GraphWorkflowSpec(
            agent.name + "-reviewed",
            [
                GraphNode(
                    "review",
                    agent=review,
                    input=InputMap({"specialist": Literal(name), "arguments": ValueRef()}),
                ),
                GraphNode(
                    "expert",
                    agent=agent,
                    depends_on=("review",),
                    when=BranchCondition(ValueRef("review", ("approved",)), True),
                ),
            ],
            output=ValueRef("expert", required=False, default=_DENIED),
        )

    async def complete(self, messages, tools):
        if tools != [
            {
                "type": "function",
                "function": {
                    "name": _TOOL.name,
                    "description": _TOOL.description,
                    "parameters": _TOOL.input_schema,
                },
            }
        ]:
            raise DefinitionMismatch("Specialist review requires its original approval tool")
        return _review_response(_review_frame(messages))


def _review_frame(messages):
    if len(messages) < 2 or messages[1].get("role") != "user":
        raise ValidationError("Specialist review requires the original invocation input")
    try:
        target = json_object(messages[1]["content"])
    except (KeyError, TypeError, ValueError) as exc:
        raise DefinitionMismatch("Specialist review invocation input is invalid") from exc
    group = [item for item in messages[2:] if item.get("role") in {"assistant", "tool"}]
    return target, group


def _review_response(frame):
    target, group = frame
    call_id = "review-specialist"
    if not group:
        return ModelResponse(tool_calls=(ToolCall(_TOOL.name, target, call_id),))
    try:
        assistant, reply = group
        (call,) = assistant["tool_calls"]
        if (
            assistant["role"] != "assistant"
            or call["id"] != call_id
            or call["type"] != "function"
            or call["function"]["name"] != _TOOL.name
            or canonical(json_object(call["function"]["arguments"])) != canonical(target)
            or reply["role"] != "tool"
            or reply["tool_call_id"] != call_id
        ):
            raise ValueError("Review call or approval result changed")
        outcome = canonical(json_object(reply["content"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise DefinitionMismatch(
            "Specialist review must use the original invocation evidence"
        ) from exc
    if outcome not in (canonical(_ACK), canonical(_DENIED)):
        raise DefinitionMismatch("Specialist review requires an original approval outcome")
    return ModelResponse(output={"approved": outcome == canonical(_ACK)})


def validate_specialist_request(name, original, prepared):
    if name != _STAGE:
        return
    original_frame = _review_frame(original)
    if canonical(original_frame) != canonical(_review_frame(prepared)):
        raise DefinitionMismatch("Specialist review input or approval evidence changed")
    _review_response(original_frame)


def validate_specialist_proposal(name, original, proposal):
    if name != _STAGE:
        return
    expected = _review_response(_review_frame(original))
    if canonical([proposal.output, [asdict(call) for call in proposal.tool_calls]]) != canonical(
        [expected.output, [asdict(call) for call in expected.tool_calls]]
    ):
        raise DefinitionMismatch("Specialist review decision differs from the original invocation")


def validate_specialist_review(name, tool_names, provider, tools):
    if name != _STAGE and provider.get("kind") != _NAME:
        return
    expected = asdict(_TOOL)
    tool = tools.get(_TOOL.name, {})
    # The release already pins the handler fingerprint. Compare its declared policy here.
    metadata = {field: value for field, value in tool.items() if field != "implementation_digest"}
    if (
        tuple(tool_names) != (_TOOL.name,)
        or provider != SpecialistApproval().identity
        or metadata != expected
    ):
        raise DefinitionMismatch("Specialist review requires its fixed provider and approval tool")
