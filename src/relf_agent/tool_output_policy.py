"""Deterministic publication of a confirmed tool result."""

import json
from dataclasses import dataclass, field

from .errors import ValidationError
from .schema_validation import validate_input
from .structured_output import encode_output_schema
from .types import canonical
from .workflow import _references, _resolve, decode_binding, encode_binding

_CONFIG = "relf_tool_output_policy"
_PARENT_PUBLICATION_PROTOCOL = 2


@dataclass(frozen=True, init=False)
class ToolOutputPolicy:
    """Validate actual output and bind the JSON published to downstream consumers."""

    _json: str = field(repr=False)

    def __init__(self, *, projection=None, schema=None, on_reject="fail"):
        if on_reject not in ("fail", "replace"):
            raise ValidationError("Tool output rejection must use fail or replace")
        if projection is None and schema is None:
            raise ValidationError("Tool output policy requires a Schema or projection")
        if projection is not None and _references(projection):
            raise ValidationError("Tool output projection may only reference its own input")
        if schema is not None and type(schema) is not bool:
            encode_output_schema(schema)
        value = canonical(
            {
                "protocol": _PARENT_PUBLICATION_PROTOCOL,
                "schema": schema,
                "projection": None if projection is None else encode_binding(projection),
                "on_reject": on_reject,
            }
        )
        if len(value.encode("utf-8")) > 16_384:
            raise ValidationError("Tool output policy exceeds 16384 UTF-8 bytes")
        object.__setattr__(self, "_json", value)

    def to_dict(self):
        return json.loads(self._json)

    @classmethod
    def from_dict(cls, value):
        if (
            type(value) is not dict
            or set(value) != {"protocol", "schema", "projection", "on_reject"}
            or type(value["protocol"]) is not int
            or value["protocol"] not in (1, _PARENT_PUBLICATION_PROTOCOL)
        ):
            raise ValidationError("Invalid fixed tool output policy")
        binding = value["projection"]
        policy = cls(
            projection=None if binding is None else decode_binding(binding),
            schema=value["schema"],
            on_reject=value["on_reject"],
        )
        if value["protocol"] == 1:
            object.__setattr__(policy, "_json", canonical({**policy.to_dict(), "protocol": 1}))
        return policy


def tool_result_for_consumer(action):
    """Return the adopted publication, including an explicit JSON null."""
    return action.get("published_result", action["result"])


def tool_result_for_parent(action):
    """Select the result under the original parent evidence protocol."""
    if action.get("output_policy_protocol") == _PARENT_PUBLICATION_PROTOCOL:
        return tool_result_for_consumer(action)
    return action["result"]


def publish_tool_result(action, tool_manifest, result):
    """Keep the authoritative effect result apart from downstream content."""
    config = tool_manifest.get("config")
    if not isinstance(config, dict) or _CONFIG not in config:
        return result, False
    fail = True
    try:
        policy = ToolOutputPolicy.from_dict(config[_CONFIG]).to_dict()
        fail = policy["on_reject"] == "fail"
        if policy["protocol"] == _PARENT_PUBLICATION_PROTOCOL:
            action["output_policy_protocol"] = _PARENT_PUBLICATION_PROTOCOL
        validate_input(result, policy["schema"], "Tool output")
        projection = policy["projection"]
        public = result if projection is None else _resolve(decode_binding(projection), result, {})
    except (ValidationError, TypeError, ValueError, RecursionError):
        public = {"error": {"code": "guardrail_rejected"}}
        action.update(
            published_result=public, output_policy_state="blocked" if fail else "replaced"
        )
        return public, fail
    action.update(published_result=public, output_policy_state="published")
    return public, False
