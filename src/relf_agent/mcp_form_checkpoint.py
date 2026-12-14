"""Explicit MCP HTTP rounds and revalidatable host-owned checkpoints."""

import json
from dataclasses import dataclass, field

from .errors import DefinitionMismatch, ValidationError
from .mcp_elicitation import MCPFormPolicy, _forms, _response
from .mcp_protocol import require_complete_result
from .tool_sources import ToolSourceError
from .types import canonical, digest

_FIELDS = {"schema_version", "binding_digest", "round", "request_state", "forms"}


def require_manual_policy(forms):
    if type(forms) is not MCPFormPolicy:
        raise ValidationError("Explicit MCP form rounds require MCPFormPolicy")


@dataclass(frozen=True, init=False)
class MCPFormCheckpoint:
    """Opaque pending transport evidence for a trusted host store."""

    _json: str = field(repr=False)

    def __init__(self, value, *, forms):
        require_manual_policy(forms)
        if (
            type(value) is not dict
            or value.keys() != _FIELDS
            or type(value["schema_version"]) is not int
            or value["schema_version"] != 1
            or type(value["binding_digest"]) is not str
            or len(value["binding_digest"]) != 64
            or any(char not in "0123456789abcdef" for char in value["binding_digest"])
            or type(value["round"]) is not int
            or not 1 <= value["round"] <= forms.max_rounds
            or type(value["request_state"]) is not str
            or not value["request_state"]
            or type(value["forms"]) is not list
            or not 1 <= len(value["forms"]) <= 16
        ):
            raise ValidationError("Invalid MCP form checkpoint")
        requests = {}
        for form in value["forms"]:
            if (
                type(form) is not dict
                or form.keys() != {"key", "message", "schema"}
                or type(form["key"]) is not str
                or form["key"] in requests
            ):
                raise ValidationError("Invalid MCP form checkpoint form")
            requests[form["key"]] = {
                "method": "elicitation/create",
                "params": {"message": form["message"], "requestedSchema": form["schema"]},
            }
        try:
            _forms({"requestState": value["request_state"], "inputRequests": requests}, forms)
            encoded = canonical(value)
            encoded.encode("utf-8")
        except (ToolSourceError, UnicodeError, ValueError, TypeError, RecursionError):
            raise ValidationError("Invalid MCP form checkpoint evidence") from None
        object.__setattr__(self, "_json", encoded)

    @classmethod
    def from_dict(cls, value, *, forms):
        return cls(value, forms=forms)

    def to_dict(self):
        """Serialize for private host storage. Use `forms` for display."""
        return json.loads(self._json)

    @property
    def forms(self):
        return self.to_dict()["forms"]


def validate_form_answers(checkpoint, answers):
    selected = {form["key"]: form["schema"] for form in checkpoint.forms}
    if type(answers) is not dict or answers.keys() != selected.keys():
        raise ToolSourceError("MCP continuation requires exactly the pending form replies")
    replies = {key: _response(answers[key], schema) for key, schema in selected.items()}
    if len(canonical(replies).encode("utf-8")) > 65536:
        raise ToolSourceError("MCP form replies exceed their aggregate byte limit")
    return replies


def form_policy_from_identity(config):
    try:
        policy = MCPFormPolicy(
            version=config["version"],
            allowed_fields=config["allowed_fields"],
            max_rounds=config["max_rounds"],
        )
    except (KeyError, TypeError, ValidationError):
        raise DefinitionMismatch("MCP checkpoint has an invalid form policy") from None
    if policy.identity != config:
        raise DefinitionMismatch("MCP checkpoint form policy changed")
    return policy


def form_input_record(*, run_id, release_digest, scope, source, checkpoint, ordinal):
    from .user_input import UserInputPolicy, make_input_record

    forms = checkpoint.forms
    reply_schema = {
        "type": "object",
        "properties": {form["key"]: _reply_schema(form["schema"]) for form in forms},
        "required": [form["key"] for form in forms],
        "additionalProperties": False,
    }
    policy = UserInputPolicy(
        reply_schema=reply_schema, max_requests=32, max_prompt_chars=16384, max_reply_bytes=65536
    )
    prompt = "\n\n".join(f"{form['key']}\n{form['message']}" for form in forms)
    return make_input_record(
        run_id=run_id,
        release_digest=release_digest,
        scope=scope,
        source={
            **source,
            "kind": "mcp-form",
            "proposal_digest": digest(
                [
                    source["proposal_digest"],
                    checkpoint.to_dict(),
                ]
            ),
        },
        prompt=prompt,
        policy=policy,
        ordinal=ordinal,
    )


def _reply_schema(content):
    return {
        "type": "object",
        "oneOf": [
            {
                "properties": {"action": {"const": "accept"}, "content": content},
                "required": ["action", "content"],
                "additionalProperties": False,
            },
            {
                "properties": {"action": {"enum": ["decline", "cancel"]}},
                "required": ["action"],
                "additionalProperties": False,
            },
        ],
    }


class ExplicitFormRound:
    def __init__(self, forms, binding, checkpoint=None, answers=None):
        self._forms, self._binding = forms, binding
        self._round, self._continuation = 0, {}
        if checkpoint is not None:
            if type(checkpoint) is not MCPFormCheckpoint:
                raise ValidationError("MCP continuation requires typed checkpoint evidence")
            saved = checkpoint.to_dict()
            if saved["binding_digest"] != binding:
                raise DefinitionMismatch("MCP form checkpoint differs from its original binding")
            self._round = saved["round"]
            self._continuation = {
                "inputResponses": validate_form_answers(checkpoint, answers),
                "requestState": saved["request_state"],
            }

    @property
    def request_id_offset(self):
        # A round can use up to 32 discovery pages before its business RPC.
        return self._round * 64

    def complete(self, send, original, check):
        check()
        result = send({**original, **self._continuation})
        check()
        if result.get("resultType") != "input_required":
            require_complete_result(result)
            return result
        if self._round == self._forms.max_rounds:
            raise ToolSourceError("MCP form continuation exceeded its round limit")
        forms, state = _forms(result, self._forms)
        if not state:
            raise ToolSourceError("Explicit MCP form rounds require resumable request state")
        return MCPFormCheckpoint(
            {
                "schema_version": 1,
                "binding_digest": self._binding,
                "round": self._round + 1,
                "request_state": state,
                "forms": forms,
            },
            forms=self._forms,
        )
