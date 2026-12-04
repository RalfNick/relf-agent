"""Route completed member directives through the existing managed Team scheduler."""

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from referencing.exceptions import Unresolvable
from referencing.jsonschema import DRAFT202012

from .errors import AuthorizationDenied, ValidationError
from .orchestration_types import ChildCall, TeamRequest, TeamSelection, _identifier
from .responses_format import LOCAL_SCHEMA_REGISTRY
from .schema_validation import is_valid


class HandoffSchemaError(ValidationError):
    """A safe diagnostic from preflighting an immutable Team declaration."""


def validate_handoff_schemas(definition):
    """Preflight every recipient's fixed Schema before accepting a new Run."""
    schemas = definition["strategy_config"].get("input_schemas", {})
    if type(schemas) is not dict or schemas.keys() - definition["members"].keys():
        raise HandoffSchemaError("Handoff input schemas must name registered Team members")
    for name, schema in schemas.items():
        try:
            Draft202012Validator.check_schema(schema)
        except SchemaError:
            raise HandoffSchemaError(f"Invalid handoff input Schema for member {name!r}") from None
        root = DRAFT202012.create_resource(schema)
        stack = [(root, LOCAL_SCHEMA_REGISTRY.resolver_with_root(root))]
        while stack:
            resource, resolver = stack.pop()
            if isinstance(resource.contents, bool):
                continue
            for keyword in ("$ref", "$dynamicRef"):
                if keyword in resource.contents:
                    try:
                        target = resolver.lookup(resource.contents[keyword]).contents
                    except Unresolvable:
                        raise HandoffSchemaError(
                            f"Handoff input Schema for member {name!r} has an unresolved reference"
                        ) from None
                    if not isinstance(target, (dict, bool)):
                        raise HandoffSchemaError(
                            f"Handoff input Schema for member {name!r} has a reference to a non-Schema value"
                        )
            stack.extend(
                (child, resolver.in_subresource(child)) for child in resource.subresources()
            )


def validate_local_handoff_tree(definition, strategies):
    """For a fresh Local root, check any built-in handoff Team it can dispatch."""
    stack = [definition]
    while stack:
        current = stack.pop()
        kind = current.get("kind")
        if kind == "team" and type(strategies.get(current["strategy"])) is HandoffTeam:
            validate_handoff_schemas(current)
        if kind in {"team", "dynamic"}:
            stack.extend(current["members"].values())


class HandoffTeam:
    """Let the active member choose a configured recipient or finish the Team."""

    identity = {"kind": "handoff-team", "version": "3"}

    @staticmethod
    def output_schema(*targets: str, writes_state: bool = False) -> dict:
        """Build a member output Schema. A member without targets can only finish."""
        if len(targets) > 64 or len({_identifier(name) for name in targets}) != len(targets):
            raise ValidationError("Handoff targets must name distinct Team members")
        if type(writes_state) is not bool:
            raise ValidationError("Handoff state writer flag must be a boolean")
        finish = {
            "type": "object",
            "properties": {"kind": {"const": "finish"}, "result": {}},
            "required": ["kind", "result"],
            "additionalProperties": False,
        }
        directive = finish
        if targets:
            handoff = {
                "type": "object",
                "properties": {
                    "kind": {"const": "handoff"},
                    "target": {"enum": list(targets)},
                    "input": {},
                },
                "required": ["kind", "target", "input"],
                "additionalProperties": False,
            }
            directive = {"type": "object", "oneOf": [handoff, finish]}
        if not writes_state:
            return directive
        return {
            "type": "object",
            "properties": {"result": directive, "state_update": {"type": "object"}},
            "required": ["result", "state_update"],
            "additionalProperties": False,
        }

    def select(self, request: TeamRequest) -> TeamSelection:
        value = request.to_dict()
        members = set(value["members"])
        config = value["config"]
        if type(config) is not dict or set(config) not in (
            {"entry", "routes"},
            {"entry", "routes", "input_schemas"},
        ):
            raise ValidationError("Handoff config requires entry and routes")
        member, routes = config["entry"], config["routes"]
        if (
            type(member) is not str
            or member not in members
            or type(routes) is not dict
            or set(routes) - members
            or any(
                type(targets) is not list
                or len(targets) > len(members)
                or any(type(target) is not str or target not in members for target in targets)
                or len(targets) != len(set(targets))
                for targets in routes.values()
            )
        ):
            raise ValidationError("Handoff config must route only to registered Team members")
        schemas = config.get("input_schemas", {})
        if type(schemas) is not dict or set(schemas) - members:
            raise ValidationError("Handoff input schemas must name registered Team members")
        for name, schema in schemas.items():
            try:
                Draft202012Validator.check_schema(schema)
            except SchemaError:
                raise ValidationError(f"Invalid handoff input Schema for member {name!r}") from None
        results = value["results"]
        if type(results) is not dict or set(results) - members:
            raise ValidationError("Handoff requires original Team results")
        payload = value["task"]
        completed = value.get("completed_calls")
        if completed is not None:
            if completed:
                active = completed[-1]["member"]
                directive = self._directive(results[active], active, routes)
                if directive["kind"] == "finish":
                    return TeamSelection(done=True, result=directive["result"])
                member, payload = directive["target"], directive["input"]
        else:
            # The original protocol reconstructs one result per member.
            visited = set()
            while member in results:
                if member in visited:
                    raise ValidationError("Handoff cannot revisit an already completed member")
                visited.add(member)
                directive = self._directive(results[member], member, routes)
                if directive["kind"] == "finish":
                    if visited != results.keys():
                        raise ValidationError(
                            "Completed Team results contain an unreachable member"
                        )
                    return TeamSelection(done=True, result=directive["result"])
                member, payload = directive["target"], directive["input"]
            if visited != results.keys():
                raise ValidationError("Completed Team results contain an unreachable member")
        if member in schemas and not is_valid(payload, schemas[member]):
            raise ValidationError(f"Handoff input does not match Schema for member {member!r}")
        call_id = member if completed is None else f"visit-{len(completed) + 1}"
        return TeamSelection([ChildCall(call_id, member, payload)])

    @staticmethod
    def _directive(value, member, routes):
        if type(value) is dict:
            if value.get("kind") == "finish" and set(value) == {"kind", "result"}:
                return value
            if (
                value.get("kind") == "handoff"
                and set(value) == {"kind", "target", "input"}
                and type(value["target"]) is str
            ):
                if value["target"] not in routes.get(member, ()):
                    raise AuthorizationDenied("Target is outside the active member's handoff route")
                return value
        raise ValidationError("Member output must be a handoff or finish directive")
