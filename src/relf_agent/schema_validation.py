"""Pure instance validation against resources contained in a fixed Schema."""

import copy
import json

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from referencing.exceptions import Unresolvable

from .errors import ValidationError
from .responses_format import LOCAL_SCHEMA_REGISTRY
from .types import canonical


def is_valid(value, schema):
    try:
        return Draft202012Validator(schema, registry=LOCAL_SCHEMA_REGISTRY).is_valid(value)
    except Unresolvable:
        raise ValidationError(
            "Schema reference cannot be resolved within its fixed resources"
        ) from None
    except RecursionError:
        raise ValidationError("Schema validation exceeds the supported recursion depth") from None


def copy_input_schema(schema, *, label="Workflow input"):
    if schema is None:
        return None
    canonical(schema)
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise ValidationError(f"Invalid {label} Schema") from exc
    return copy.deepcopy(schema)


def validate_input(value, schema, label):
    if schema is not None and not is_valid(json.loads(canonical(value)), schema):
        raise ValidationError(f"{label} does not match its Schema")


def validate_workflow_input(definition, value):
    steps = definition.get("steps")
    if definition.get("kind") in {"agent", "sequence"} and steps:
        validate_agent_input(steps[0], value)
    else:
        validate_input(value, definition.get("input_schema"), "Workflow input")


def validate_agent_input(agent, value):
    validate_input(value, agent.get("input_schema"), "Agent input")
