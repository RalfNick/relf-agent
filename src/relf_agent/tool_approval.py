"""Declarative exemptions for an otherwise approval-required Tool Action."""

import json

from .errors import ValidationError
from .schema_validation import is_valid

EXEMPTION = "approval_exemption"


def approval_exemption_schema(schema, *, requires_approval):
    from .structured_output import encode_output_schema

    if requires_approval is not True:
        raise ValidationError("Approval exemption requires explicit approval on the tool")
    try:
        return json.loads(encode_output_schema(schema))
    except ValidationError as exc:
        raise ValidationError(
            "Approval exemption requires a bounded Schema with local references"
        ) from exc


def requires_tool_approval(manifest, action):
    if action["approved"]:
        return False
    if action["status"] == "waiting_approval":
        return True
    if not manifest["requires_approval"]:
        return False
    schema = manifest.get("config", {}).get(EXEMPTION)
    arguments = action["arguments"]
    if schema is None or type(arguments) is not dict:
        return True
    try:
        return not is_valid(arguments, schema)
    except ValidationError:
        return True
