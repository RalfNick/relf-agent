"""Fixed native output schemas and validation at the complete response boundary."""

import json

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from referencing.exceptions import Unresolvable
from referencing.jsonschema import DRAFT202012

from .errors import ValidationError
from .model_evidence import ModelOutputSchemaMismatch
from .model_protocol import json_value
from .responses_format import LOCAL_SCHEMA_REGISTRY
from .schema_validation import is_valid
from .types import canonical


def encode_output_schema(value, *, closed_objects=False):
    try:
        encoded = canonical(value)
        size = len(encoded.encode("utf-8"))
    except (ValueError, RecursionError) as exc:
        raise ValidationError("Native output Schema requires finite JSON") from exc
    if type(value) is not dict or size > 65_536:
        raise ValidationError("Native output Schema requires a bounded JSON Schema")
    if closed_objects and value.get("type") != "object":
        raise ValidationError("Anthropic output Schema requires a root object")
    schema = json.loads(encoded)
    try:
        Draft202012Validator.check_schema(schema)
    except (SchemaError, RecursionError) as exc:
        raise ValidationError("Invalid native output Schema") from exc

    root = DRAFT202012.create_resource(schema)
    resolver = LOCAL_SCHEMA_REGISTRY.resolver_with_root(root)
    visiting, checked = set(), set()

    def visit(resource):
        node = resource.contents
        if type(node) is not dict or id(node) in checked:
            return
        if id(node) in visiting:
            raise ValidationError("Native output Schema references must not recurse")
        if node.keys() & {"$id", "$dynamicRef", "$recursiveRef"}:
            raise ValidationError("Native output Schema references require fixed local resources")
        kinds = node.get("type", ())
        kinds = (kinds,) if isinstance(kinds, str) else kinds
        if closed_objects and (
            "object" in kinds or "properties" in node or "additionalProperties" in node
        ):
            if node.get("additionalProperties") is not False:
                raise ValidationError("Anthropic object Schemas require additionalProperties=false")
        visiting.add(id(node))
        if "$ref" in node:
            ref = node["$ref"]
            if ref != "#" and not ref.startswith("#/"):
                raise ValidationError("Native output Schema references must be local pointers")
            try:
                target = resolver.lookup(ref).contents
            except Unresolvable:
                raise ValidationError("Native output Schema reference is unresolved") from None
            if type(target) not in {dict, bool}:
                raise ValidationError("Native output Schema reference must identify a Schema")
            visit(DRAFT202012.create_resource(target))
        for child in resource.subresources():
            visit(child)
        visiting.remove(id(node))
        checked.add(id(node))

    try:
        visit(root)
    except RecursionError as exc:
        raise ValidationError("Native output Schema exceeds supported depth") from exc
    return encoded


def validate_structured_response(result, schema_json):
    if schema_json is not None and not result.tool_calls:
        try:
            value = json_value(result.output)
        except (ValueError, RecursionError):
            raise ModelOutputSchemaMismatch(result.usage) from None
        if not is_valid(value, json.loads(schema_json)):
            raise ModelOutputSchemaMismatch(result.usage)
    return result
