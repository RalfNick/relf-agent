"""Finite, versioned static plans and pure compilation/selection contracts."""

from __future__ import annotations

import copy
import json
import math
import operator
import re
from dataclasses import asdict, dataclass, field, replace
from typing import Any, Protocol

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from .errors import NodeInputError, ValidationError
from .graph_state import STATE_SOURCE, GraphState
from .schema_validation import copy_input_schema, is_valid, validate_input
from .types import AgentSpec, WorkflowSpec, _require_text, canonical, digest
from .workflow_compensation import EFFECT_SOURCE
from .workflow_join import (
    FAILURE_SOURCE,
    JOIN_FAILURES,
    JOIN_SOURCE,
    JOIN_TERMINAL,
    admitted_dependencies,
    alternative_sources,
    failure_sources,
)


def _schema(schema):
    if schema is not None:
        canonical(schema)
        try:
            Draft202012Validator.check_schema(schema)
        except SchemaError as exc:
            raise ValidationError("Invalid Workflow output Schema") from exc
    return copy.deepcopy(schema)


def validate_output(value, schema):
    canonical(value)
    if schema is not None:
        if not is_valid(value, schema):
            raise ValidationError("Workflow output does not match its Schema")
    return copy.deepcopy(value)


@dataclass(frozen=True)
class ValueRef:
    source: str = "input"
    path: tuple[str | int, ...] = ()
    required: bool = True
    default: Any = None

    def __post_init__(self):
        _require_text(self.source, "Value reference source")
        if (
            not isinstance(self.path, (tuple, list))
            or len(self.path) > 32
            or any(not isinstance(p, str) and not (type(p) is int and p >= 0) for p in self.path)
            or type(self.required) is not bool
        ):
            raise ValidationError("Invalid value reference path or required flag")
        canonical(self.default)
        object.__setattr__(self, "path", tuple(self.path))
        object.__setattr__(self, "default", copy.deepcopy(self.default))


@dataclass(frozen=True)
class Literal:
    value: Any

    def __post_init__(self):
        canonical(self.value)
        object.__setattr__(self, "value", copy.deepcopy(self.value))


@dataclass(frozen=True)
class InputMap:
    fields: dict[str, Binding]

    def __post_init__(self):
        encode_binding(self)
        object.__setattr__(self, "fields", copy.deepcopy(self.fields))


@dataclass(frozen=True)
class InputList:
    items: tuple[Binding, ...] | list[Binding]

    def __post_init__(self):
        encode_binding(self)
        object.__setattr__(self, "items", copy.deepcopy(tuple(self.items)))


Binding = ValueRef | Literal | InputMap | InputList

_MAX_ARRAY_BINDINGS = 256


def encode_binding(value):
    try:
        result = _encode_binding(value, 0, set())
        canonical(result)
        return result
    except RecursionError as exc:
        raise ValidationError("Workflow bindings must be finite JSON data") from exc


def _encode_binding(value, depth, active):
    if isinstance(value, ValueRef):
        return {"kind": "ref", **asdict(value)}
    if isinstance(value, Literal):
        return {"kind": "literal", "value": copy.deepcopy(value.value)}
    if isinstance(value, InputMap):
        if (
            depth >= 32
            or id(value) in active
            or not isinstance(value.fields, dict)
            or any(not isinstance(key, str) for key in value.fields)
        ):
            raise ValidationError("InputMap requires finite string fields within 32 map levels")
        active.add(id(value))
        try:
            return {
                "kind": "object",
                "fields": {
                    key: _encode_binding(item, depth + 1, active)
                    for key, item in value.fields.items()
                },
            }
        finally:
            active.remove(id(value))
    if isinstance(value, InputList):
        if (
            depth >= 32
            or id(value) in active
            or not isinstance(value.items, (list, tuple))
            or len(value.items) > _MAX_ARRAY_BINDINGS
        ):
            raise ValidationError("InputList requires up to 256 items within 32 binding levels")
        active.add(id(value))
        try:
            return {
                "kind": "array",
                "items": [_encode_binding(item, depth + 1, active) for item in value.items],
            }
        finally:
            active.remove(id(value))
    raise ValidationError("Workflow values require an explicit binding")


def decode_binding(value):
    try:
        return _decode_binding(value, 0, set())
    except RecursionError as exc:
        raise ValidationError("Workflow bindings must be finite JSON data") from exc


def declares_array_binding(binding):
    """Inspect an already validated plan binding without traversing literal values."""
    if binding is None:
        return False
    if binding["kind"] == "array":
        return True
    return binding["kind"] == "object" and any(
        declares_array_binding(child) for child in binding["fields"].values()
    )


def _decode_binding(value, depth, active):
    if not isinstance(value, dict):
        raise ValidationError("Workflow binding must be an object")
    kind = value.get("kind")
    fields = {key: item for key, item in value.items() if key != "kind"}
    try:
        if kind == "ref":
            return ValueRef(**fields)
        if kind == "literal":
            return Literal(**fields)
        if kind == "object" and set(fields) == {"fields"} and isinstance(fields["fields"], dict):
            if depth >= 32 or id(value) in active:
                raise ValidationError("InputMap requires a finite tree within 32 map levels")
            active.add(id(value))
            try:
                return InputMap(
                    {
                        key: _decode_binding(item, depth + 1, active)
                        for key, item in fields["fields"].items()
                    }
                )
            finally:
                active.remove(id(value))
        if kind == "array" and set(fields) == {"items"} and isinstance(fields["items"], list):
            if depth >= 32 or id(value) in active or len(fields["items"]) > _MAX_ARRAY_BINDINGS:
                raise ValidationError("InputList requires up to 256 items within 32 binding levels")
            active.add(id(value))
            try:
                return InputList(
                    tuple(_decode_binding(item, depth + 1, active) for item in fields["items"])
                )
            finally:
                active.remove(id(value))
    except TypeError as exc:
        raise ValidationError("Invalid Workflow binding fields") from exc
    raise ValidationError("Unknown or invalid Workflow binding kind")


@dataclass(frozen=True)
class BranchCondition:
    value: ValueRef
    equals: Any
    negate: bool = False

    def __post_init__(self):
        if not isinstance(self.value, ValueRef) or type(self.negate) is not bool:
            raise ValidationError("Condition requires a ValueRef and boolean negate")
        canonical(self.equals)
        object.__setattr__(self, "value", copy.deepcopy(self.value))
        object.__setattr__(self, "equals", copy.deepcopy(self.equals))


_ORDERED_OPERATORS = {
    "lt": operator.lt,
    "lte": operator.le,
    "gt": operator.gt,
    "gte": operator.ge,
}


def _ordered_number(value):
    if type(value) not in (int, float) or (type(value) is float and not math.isfinite(value)):
        raise ValidationError("Ordered branch comparison requires a finite JSON number")
    return value


@dataclass(frozen=True)
class BranchComparison:
    """Compare two finite numbers, with a literal or an original value reference."""

    value: ValueRef
    operator: str
    operand: int | float | ValueRef
    negate: bool = False

    def __post_init__(self):
        if (
            not isinstance(self.value, ValueRef)
            or type(self.operator) is not str
            or self.operator not in _ORDERED_OPERATORS
            or type(self.negate) is not bool
        ):
            raise ValidationError("Invalid ordered branch comparison")
        if not isinstance(self.operand, ValueRef):
            _ordered_number(self.operand)
        object.__setattr__(self, "value", copy.deepcopy(self.value))
        object.__setattr__(self, "operand", copy.deepcopy(self.operand))


def _membership_array(value):
    if type(value) is not list:
        raise ValidationError("Branch membership requires a JSON array")
    return value


@dataclass(frozen=True)
class BranchMembership:
    """Match a complete JSON value against the elements of an array."""

    value: ValueRef
    collection: list | ValueRef
    negate: bool = False

    def __post_init__(self):
        if not isinstance(self.value, ValueRef) or type(self.negate) is not bool:
            raise ValidationError("Branch membership requires a ValueRef and boolean negate")
        if not isinstance(self.collection, ValueRef):
            canonical(_membership_array(self.collection))
        object.__setattr__(self, "value", copy.deepcopy(self.value))
        object.__setattr__(self, "collection", copy.deepcopy(self.collection))


_BranchLeaf = BranchCondition | BranchComparison | BranchMembership
_MAX_BRANCH_DEPTH = 16
_MAX_BRANCH_CONDITIONS = 256


@dataclass(frozen=True)
class BranchGroup:
    """Match all or any child conditions in declaration order."""

    kind: str
    conditions: tuple[_BranchLeaf | BranchGroup, ...] | list[_BranchLeaf | BranchGroup]
    negate: bool = False

    def __post_init__(self):
        if (
            type(self.kind) is not str
            or self.kind not in {"all", "any"}
            or type(self.negate) is not bool
            or not isinstance(self.conditions, (tuple, list))
            or not 1 <= len(self.conditions) <= _MAX_BRANCH_CONDITIONS
            or any(not isinstance(item, _BranchLeaf | BranchGroup) for item in self.conditions)
        ):
            raise ValidationError("Branch group requires all or any and finite child conditions")
        stack, visited = [(self, 0)], 0
        while stack:
            condition, depth = stack.pop()
            visited += 1
            if depth > _MAX_BRANCH_DEPTH or visited > _MAX_BRANCH_CONDITIONS:
                raise ValidationError("Branch condition exceeds depth or size limit")
            if isinstance(condition, BranchGroup):
                stack.extend((child, depth + 1) for child in condition.conditions)
        object.__setattr__(self, "conditions", tuple(copy.deepcopy(self.conditions)))


def _encode_condition(condition):
    if isinstance(condition, BranchGroup):
        return {
            "kind": condition.kind,
            "conditions": [_encode_condition(child) for child in condition.conditions],
            "negate": condition.negate,
        }
    if isinstance(condition, BranchComparison):
        operand = condition.operand
        return {
            "kind": "compare",
            "value": encode_binding(condition.value),
            "operator": condition.operator,
            "operand": encode_binding(operand) if isinstance(operand, ValueRef) else operand,
            "negate": condition.negate,
        }
    if isinstance(condition, BranchMembership):
        collection = condition.collection
        return {
            "kind": "membership",
            "value": encode_binding(condition.value),
            "collection": (
                encode_binding(collection)
                if isinstance(collection, ValueRef)
                else copy.deepcopy(collection)
            ),
            "negate": condition.negate,
        }
    return {
        "value": encode_binding(condition.value),
        "equals": copy.deepcopy(condition.equals),
        "negate": condition.negate,
    }


def _decode_condition(value):
    visited = 0

    def decode(node, depth):
        nonlocal visited
        visited += 1
        if depth > _MAX_BRANCH_DEPTH or visited > _MAX_BRANCH_CONDITIONS:
            raise ValidationError("Branch condition exceeds depth or size limit")
        if type(node) is not dict:
            raise ValidationError("Invalid branch condition declaration")
        fields = set(node) - {"negate"}
        negate = node.get("negate", False)
        if fields == {"kind", "conditions"}:
            children = node["conditions"]
            if not isinstance(children, list) or not 1 <= len(children) <= _MAX_BRANCH_CONDITIONS:
                raise ValidationError("Branch group requires an array of child conditions")
            return BranchGroup(
                node["kind"], tuple(decode(child, depth + 1) for child in children), negate
            )
        if fields == {"value", "equals"}:
            return BranchCondition(decode_binding(node["value"]), node["equals"], negate)
        if fields == {"kind", "value", "operator", "operand"} and node["kind"] == "compare":
            operand = node["operand"]
            if isinstance(operand, dict):
                operand = decode_binding(operand)
            return BranchComparison(
                decode_binding(node["value"]), node["operator"], operand, negate
            )
        if fields == {"kind", "value", "collection"} and node["kind"] == "membership":
            collection = node["collection"]
            if isinstance(collection, dict):
                collection = decode_binding(collection)
            return BranchMembership(decode_binding(node["value"]), collection, negate)
        raise ValidationError("Invalid branch condition declaration")

    return decode(value, 0)


def _condition_values(condition):
    if isinstance(condition, BranchGroup):
        for child in condition.conditions:
            yield from _condition_values(child)
    else:
        yield condition.value
        if isinstance(condition, BranchComparison) and isinstance(condition.operand, ValueRef):
            yield condition.operand
        if isinstance(condition, BranchMembership) and isinstance(condition.collection, ValueRef):
            yield condition.collection


def _condition_matches(condition, resolve):
    if isinstance(condition, BranchGroup):
        combine = all if condition.kind == "all" else any
        matched = combine(_condition_matches(child, resolve) for child in condition.conditions)
    elif isinstance(condition, BranchComparison):
        value = _ordered_number(resolve(condition.value))
        operand = condition.operand
        limit = _ordered_number(resolve(operand) if isinstance(operand, ValueRef) else operand)
        matched = _ORDERED_OPERATORS[condition.operator](value, limit)
    elif isinstance(condition, BranchMembership):
        value = canonical(resolve(condition.value))
        collection = condition.collection
        if isinstance(collection, ValueRef):
            collection = resolve(collection)
        matched = any(value == canonical(item) for item in _membership_array(collection))
    else:
        matched = canonical(resolve(condition.value)) == canonical(condition.equals)
    return matched != condition.negate


@dataclass(frozen=True)
class GraphNode:
    id: str
    agent: AgentSpec | None = None
    transform: str | None = None
    depends_on: tuple[str, ...] = ()
    input: Binding = field(default_factory=ValueRef)
    when: _BranchLeaf | BranchGroup | None = None
    allow_skipped_dependencies: bool = False
    config: dict = field(default_factory=dict)
    output_schema: dict | bool | None = None
    tool: str | None = None
    executor: str | None = None
    writes_state: bool = False
    min_successes: int | None = None
    on_failure_of: str | None = None
    compensates: str | None = None
    include_images: bool = False
    input_schema: dict | bool | None = None

    def __post_init__(self):
        if (
            not isinstance(self.id, str)
            or self.id == "input"
            or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,63}", self.id)
        ):
            raise ValidationError("Node requires a stable identifier (input is reserved)")
        variants = (self.agent, self.transform, self.tool, self.executor)
        if sum(value is not None for value in variants) != 1:
            raise ValidationError(
                "Node requires exactly one Agent, pure transform, Tool or executor"
            )
        if self.agent is not None and not isinstance(self.agent, AgentSpec):
            raise ValidationError("Agent node requires AgentSpec")
        if self.transform is not None:
            _require_text(self.transform, "Transform name")
        if self.tool is not None:
            _require_text(self.tool, "Tool name")
        if self.executor is not None and (
            not isinstance(self.executor, str)
            or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,63}", self.executor)
        ):
            raise ValidationError("Node executor requires a stable registered name")
        if (
            not isinstance(self.depends_on, (tuple, list))
            or any(not isinstance(name, str) or not name for name in self.depends_on)
            or type(self.allow_skipped_dependencies) is not bool
            or type(self.writes_state) is not bool
            or not isinstance(self.config, dict)
            or (self.transform is None and self.executor is None and self.config)
            or (self.when is not None and not isinstance(self.when, _BranchLeaf | BranchGroup))
        ):
            raise ValidationError("Invalid Workflow node configuration")
        encode_binding(self.input)
        if type(self.include_images) is not bool or (
            self.include_images and (self.agent is None or self.input != ValueRef())
        ):
            raise ValidationError(
                "Graph image routing requires an Agent bound to the original input"
            )
        if self.min_successes is not None and (
            type(self.min_successes) is not int
            or not 1 <= self.min_successes <= len(self.depends_on)
            or self.allow_skipped_dependencies
        ):
            raise ValidationError("Workflow quorum must require 1 to the number of dependencies")
        if self.on_failure_of is not None and (
            type(self.on_failure_of) is not str
            or self.on_failure_of not in self.depends_on
            or self.min_successes is not None
        ):
            raise ValidationError("Failure handler requires a direct dependency and no quorum")
        if self.compensates is not None and (
            type(self.compensates) is not str
            or self.compensates not in self.depends_on
            or self.compensates == self.on_failure_of
            or self.on_failure_of is None
            or (self.tool is None and self.executor is None)
        ):
            raise ValidationError(
                "Compensation requires a write node and distinct direct failure and effect dependencies"
            )
        canonical(self.config)
        object.__setattr__(self, "depends_on", tuple(self.depends_on))
        for name in ("agent", "input", "when", "config"):
            object.__setattr__(self, name, copy.deepcopy(getattr(self, name)))
        object.__setattr__(self, "output_schema", _schema(self.output_schema))
        object.__setattr__(self, "input_schema", copy_input_schema(self.input_schema))

    def to_dict(self):
        return {
            **({"tool": self.tool} if self.tool is not None else {}),
            **({"executor": self.executor} if self.executor is not None else {}),
            **({"writes_state": True} if self.writes_state else {}),
            **({"include_images": True} if self.include_images else {}),
            **({"min_successes": self.min_successes} if self.min_successes is not None else {}),
            **({"on_failure_of": self.on_failure_of} if self.on_failure_of is not None else {}),
            **({"compensates": self.compensates} if self.compensates is not None else {}),
            "id": self.id,
            "agent": None if self.agent is None else self.agent.to_dict(),
            "transform": self.transform,
            "depends_on": list(self.depends_on),
            "input": encode_binding(self.input),
            "when": None if self.when is None else _encode_condition(self.when),
            "allow_skipped_dependencies": self.allow_skipped_dependencies,
            "config": copy.deepcopy(self.config),
            **(
                {"input_schema": copy.deepcopy(self.input_schema)}
                if self.input_schema is not None
                else {}
            ),
            "output_schema": copy.deepcopy(self.output_schema),
        }

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict):
            raise ValidationError("Workflow node must be an object")
        try:
            value = copy.deepcopy(value)
            if value.get("agent") is not None:
                value["agent"] = AgentSpec(**value["agent"])
            if "input" in value:
                value["input"] = decode_binding(value["input"])
            if value.get("when") is not None:
                value["when"] = _decode_condition(value["when"])
            return cls(**value)
        except (TypeError, KeyError, RecursionError) as exc:
            raise ValidationError("Invalid Workflow node declaration") from exc


def image_recipients(graph):
    return {node["id"]: node for node in graph["nodes"] if node.get("include_images") is True}


def lower_node(node):
    """Compile one public executor declaration to the original managed Tool IR."""
    if not isinstance(node, GraphNode):
        raise ValidationError("Lower a GraphNode declaration")
    if node.executor is None:
        return node
    return replace(
        node,
        executor=None,
        tool="__relf_node__:" + node.executor,
        input=InputMap({"input": node.input, "config": Literal(node.config)}),
        config={},
    )


def _binding_children(binding):
    if isinstance(binding, InputMap):
        return binding.fields.values()
    if isinstance(binding, InputList):
        return binding.items
    return ()


def _references(binding):
    # Bindings can contain mutable dictionaries even inside frozen declarations.
    # Validate before walking so cycles or late invalid values fail as typed errors.
    encode_binding(binding)

    def collect(value):
        if isinstance(value, ValueRef):
            return {value.source} - {"input"}
        return set().union(*(collect(item) for item in _binding_children(value)))

    return collect(binding)


def _binds_effect(binding):
    if isinstance(binding, ValueRef):
        return binding.source == EFFECT_SOURCE and binding.required and not binding.path
    return any(_binds_effect(item) for item in _binding_children(binding))


def _ancestry(dependencies):
    ancestors = {}
    remaining = dict(dependencies)
    while remaining:
        ready = [name for name, deps in remaining.items() if all(d in ancestors for d in deps)]
        if not ready:
            raise ValidationError("Workflow dependency cycle")
        for name in ready:
            deps = remaining.pop(name)
            ancestors[name] = set(deps).union(*(ancestors[d] for d in deps))
    return ancestors


def _validate_nodes(nodes, output, *, allow_state=False):
    if (
        not isinstance(nodes, (tuple, list))
        or not 1 <= len(nodes) <= 256
        or any(not isinstance(n, GraphNode) for n in nodes)
    ):
        raise ValidationError("Workflow requires 1 to 256 GraphNodes")
    by_id = {node.id: node for node in nodes}
    if len(by_id) != len(nodes):
        raise ValidationError("Duplicate Workflow node identifier")
    for node in nodes:
        if len(set(node.depends_on)) != len(node.depends_on) or set(node.depends_on) - by_id.keys():
            raise ValidationError("Duplicate or unknown Workflow dependency")
    ancestors = _ancestry({node.id: node.depends_on for node in nodes})
    state_ref = {STATE_SOURCE} if allow_state else set()
    for node in nodes:
        refs = _references(node.input)
        if node.when is not None:
            for value in _condition_values(node.when):
                refs |= _references(value)
        if node.min_successes is not None:
            refs.discard(JOIN_SOURCE)
        if node.on_failure_of is not None:
            refs.discard(FAILURE_SOURCE)
        if node.compensates is not None:
            original = by_id[node.compensates]
            if original.tool is None and original.executor is None:
                raise ValidationError("Compensation source requires a direct managed write node")
            if not _binds_effect(node.input):
                raise ValidationError("Compensation input requires the complete confirmed effect")
            refs.discard(EFFECT_SOURCE)
        if not allow_state and (node.writes_state or STATE_SOURCE in refs):
            raise ValidationError("Graph state access requires an explicit state declaration")
        if refs - state_ref - ancestors[node.id]:
            raise ValidationError("Node reference must name a dependency ancestor")
    if output is not None and _references(output) - state_ref - by_id.keys():
        raise ValidationError("Output reference names an unknown node")


@dataclass(frozen=True, init=False)
class ExecutionPlan:
    _data_json: str

    def __init__(self, value):
        fields = {"format", "schema_version", "name", "version", "nodes", "output", "output_schema"}
        if isinstance(value, dict) and value.get("schema_version") == 3:
            fields.add("max_concurrency")
        if isinstance(value, dict) and value.get("schema_version") == 4:
            fields.update(("max_concurrency", "state"))
        if isinstance(value, dict) and value.get("schema_version") in (5, 6):
            fields.add("max_concurrency")
            if "state" in value:
                fields.add("state")
        if isinstance(value, dict) and value.get("input_schema") is not None:
            fields.add("input_schema")
        if (
            not isinstance(value, dict)
            or set(value) != fields
            or value["format"] != "ralf-static-plan"
            or type(value["schema_version"]) is not int
            or value["schema_version"] not in (1, 2, 3, 4, 5, 6)
        ):
            raise ValidationError("Unsupported static execution plan format")
        if value["schema_version"] in (3, 5):
            _concurrency(value["max_concurrency"], 2)
        if value["schema_version"] == 6:
            _concurrency(value["max_concurrency"])
        graph_state = None
        if "state" in value:
            _concurrency(value["max_concurrency"])
            try:
                graph_state = GraphState(**value["state"])
            except TypeError as exc:
                raise ValidationError("Invalid Workflow state declaration") from exc
        _require_text(value["name"], "Workflow name")
        _require_text(value["version"], "Workflow version")
        if not isinstance(value["nodes"], (list, tuple)):
            raise ValidationError("Plan nodes must be a list")
        if any(isinstance(node, dict) and "executor" in node for node in value["nodes"]):
            raise ValidationError("Static execution plans require lowered executor nodes")
        nodes = [GraphNode.from_dict(node) for node in value["nodes"]]
        if (value["schema_version"] == 6) != any(node.on_failure_of is not None for node in nodes):
            raise ValidationError("Workflow failure routes require static plan v6")
        quorum = any(node.min_successes is not None for node in nodes)
        if (value["schema_version"] == 5 and not quorum) or (
            quorum and value["schema_version"] not in (5, 6)
        ):
            raise ValidationError("Workflow quorum nodes require static plan v5 or v6")
        if quorum:
            _concurrency(value["max_concurrency"], 2)
        if value["schema_version"] == 1 and any(node.tool is not None for node in nodes):
            raise ValidationError("Tool nodes require static plan v2")
        if value["schema_version"] == 2 and not any(node.tool is not None for node in nodes):
            raise ValidationError("Plans without Tool nodes retain static plan v1")
        output = None if value["output"] is None else decode_binding(value["output"])
        _validate_nodes(nodes, output, allow_state=graph_state is not None)
        normalized = {
            **value,
            "nodes": [node.to_dict() for node in nodes],
            "output": None if output is None else encode_binding(output),
            "output_schema": _schema(value["output_schema"]),
            **({"state": graph_state.to_dict()} if graph_state is not None else {}),
        }
        if "input_schema" in value:
            normalized["input_schema"] = copy_input_schema(value["input_schema"])
        encoded = canonical(normalized)
        if len(encoded.encode("utf-8")) > 1048576:
            raise ValidationError("Static execution plan exceeds 1 MiB")
        object.__setattr__(self, "_data_json", encoded)

    def to_dict(self):
        return json.loads(self._data_json)

    @property
    def identity(self):
        return {
            "format": "ralf-static-plan",
            "schema_version": self.to_dict()["schema_version"],
            "digest": digest(self.to_dict()),
        }


@dataclass(frozen=True, init=False)
class GraphWorkflowSpec:
    _data_json: str

    def __init__(
        self,
        name,
        nodes,
        version="1",
        output=None,
        output_schema=None,
        max_concurrency=1,
        *,
        state=None,
        input_schema=None,
        state_reducer_member_protocol=None,
    ):
        _concurrency(max_concurrency)
        if state_reducer_member_protocol is not None and (
            type(state_reducer_member_protocol) is not int or state_reducer_member_protocol != 1
        ):
            raise ValidationError("Unsupported state reducer member protocol")
        if state is not None and not isinstance(state, GraphState):
            raise ValidationError("Workflow state requires a GraphState declaration")
        _validate_nodes(nodes, output, allow_state=state is not None)
        lowered = [lower_node(node) for node in nodes]
        quorum = any(node.min_successes is not None for node in nodes)
        fallback = any(node.on_failure_of is not None for node in nodes)
        plan = ExecutionPlan(
            {
                "format": "ralf-static-plan",
                "schema_version": 6
                if fallback
                else 5
                if quorum
                else 4
                if state is not None
                else 3
                if max_concurrency > 1
                else (2 if any(node.tool is not None for node in lowered) else 1),
                **(
                    {"max_concurrency": max_concurrency}
                    if max_concurrency > 1 or state is not None or quorum or fallback
                    else {}
                ),
                **({"state": state.to_dict()} if state is not None else {}),
                "name": name,
                "version": version,
                "nodes": [node.to_dict() for node in lowered],
                "output": None if output is None else encode_binding(output),
                "output_schema": output_schema,
                **({"input_schema": input_schema} if input_schema is not None else {}),
            }
        )
        value = plan.to_dict()
        value.pop("format")
        value.pop("schema_version")
        value["nodes"] = [node.to_dict() for node in nodes]
        if state_reducer_member_protocol is not None:
            value["state_reducer_member_protocol"] = state_reducer_member_protocol
        object.__setattr__(self, "_data_json", canonical({"kind": "graph", **value}))

    def to_dict(self):
        return json.loads(self._data_json)

    @property
    def name(self):
        return self.to_dict()["name"]

    @property
    def version(self):
        return self.to_dict()["version"]

    @property
    def max_concurrency(self):
        return self.to_dict().get("max_concurrency", 1)

    @property
    def nodes(self):
        return tuple(GraphNode.from_dict(value) for value in self.to_dict()["nodes"])

    @classmethod
    def from_node(cls, node, *, name=None, version="1", input_schema=None):
        """Use a single node as a Workflow and return its value directly."""
        if not isinstance(node, GraphNode):
            raise ValidationError("Create a single-node Workflow from a GraphNode")
        return cls(
            node.id if name is None else name,
            [node],
            version=version,
            output=ValueRef(node.id),
            input_schema=input_schema,
        )

    @classmethod
    def from_plan(cls, plan):
        if not isinstance(plan, ExecutionPlan):
            raise ValidationError("Convert an ExecutionPlan to a graph declaration")
        value = plan.to_dict()
        value.pop("format")
        value.pop("schema_version")
        return cls.from_dict(value)

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict):
            raise ValidationError("Graph declaration must be an object")
        try:
            value = copy.deepcopy(value)
            if value.pop("kind", "graph") != "graph":
                raise ValidationError("Graph declaration kind must be graph")
            value["nodes"] = [GraphNode.from_dict(node) for node in value["nodes"]]
            if value.get("output") is not None:
                value["output"] = decode_binding(value["output"])
            if "state" in value:
                value["state"] = GraphState(**value["state"])
            return cls(**value)
        except (TypeError, KeyError, RecursionError) as exc:
            raise ValidationError("Invalid Graph Workflow declaration") from exc


class WorkflowCompiler(Protocol):
    identity: dict

    def compile(self, spec: AgentSpec | WorkflowSpec | GraphWorkflowSpec) -> ExecutionPlan: ...


class StaticWorkflowCompiler:
    identity = {"kind": "static-workflow-compiler", "version": "1"}

    def compile(self, spec):
        if isinstance(spec, GraphWorkflowSpec):
            value = spec.to_dict()
            value.pop("kind")
            value.pop("state_reducer_member_protocol", None)
            value["nodes"] = [
                lower_node(GraphNode.from_dict(node)).to_dict() for node in value["nodes"]
            ]
            return ExecutionPlan(
                {
                    "format": "ralf-static-plan",
                    "schema_version": 6
                    if failure_sources(value["nodes"])
                    else 5
                    if any("min_successes" in node for node in value["nodes"])
                    else 4
                    if "state" in value
                    else 3
                    if value.get("max_concurrency", 1) > 1
                    else (2 if any(node.get("tool") is not None for node in value["nodes"]) else 1),
                    **value,
                }
            )
        if isinstance(spec, AgentSpec):
            name, version, steps = spec.name, spec.version, (spec,)
        elif isinstance(spec, WorkflowSpec):
            name, version, steps = spec.name, spec.version, spec.steps
        else:
            raise ValidationError("Compile an Agent, sequence or Graph Workflow")
        nodes = [
            GraphNode(
                f"step-{i}",
                agent=step,
                depends_on=() if i == 0 else (f"step-{i - 1}",),
                input=ValueRef() if i == 0 else ValueRef(f"step-{i - 1}"),
            )
            for i, step in enumerate(steps)
        ]
        return self.compile(GraphWorkflowSpec(name, nodes, version, ValueRef(nodes[-1].id)))


def _state_view(value, states, target=None):
    nodes = {node["id"]: node for node in value["nodes"]}
    ordered = _ancestry({name: node["depends_on"] for name, node in nodes.items()})
    visible = ordered.keys() if target is None else ordered[target]
    if target is not None and value["schema_version"] in (5, 6):
        visible = set()
        pending = list(admitted_dependencies(nodes[target], states))
        while pending:
            name = pending.pop()
            if name not in visible:
                visible.add(name)
                pending.extend(admitted_dependencies(nodes[name], states))
    return GraphState(**value["state"]).project(
        states[name]["result"]
        for name in ordered
        if name in visible
        and nodes[name].get("writes_state")
        and states[name]["state"] == "completed"
    )


def _resolve(binding, root_input, states, *, plan=None, node_id=None):
    if isinstance(binding, Literal):
        return copy.deepcopy(binding.value)
    if isinstance(binding, InputMap):
        return {
            key: _resolve(item, root_input, states, plan=plan, node_id=node_id)
            for key, item in binding.fields.items()
        }
    if isinstance(binding, InputList):
        return [
            _resolve(item, root_input, states, plan=plan, node_id=node_id) for item in binding.items
        ]
    missing = object()
    if binding.source == "input":
        result = root_input
    elif binding.source == EFFECT_SOURCE and plan is not None:
        node = next(node for node in plan.to_dict()["nodes"] if node["id"] == node_id)
        effect = states[node["compensates"]].get("confirmed_effect")
        if not isinstance(effect, dict):
            raise ValidationError("Compensation requires original confirmed effect evidence")
        result = effect
    elif binding.source == FAILURE_SOURCE and plan is not None:
        node = next(node for node in plan.to_dict()["nodes"] if node["id"] == node_id)
        result = states[node["on_failure_of"]]["failure"]
    elif binding.source == JOIN_SOURCE and plan is not None:
        node = next(node for node in plan.to_dict()["nodes"] if node["id"] == node_id)
        result = {name: states[name]["result"] for name in admitted_dependencies(node, states)}
    elif binding.source == STATE_SOURCE and plan is not None:
        result = _state_view(plan.to_dict(), states, node_id)
    else:
        record = states.get(binding.source, {})
        result = record.get("result", missing) if record.get("state") == "completed" else missing
    for key in binding.path:
        if isinstance(key, str) and isinstance(result, dict):
            result = result.get(key, missing)
        elif type(key) is int and isinstance(result, list) and key < len(result):
            result = result[key]
        else:
            result = missing
        if result is missing:
            break
    if result is missing:
        if binding.required:
            raise ValidationError("Required Workflow value reference is missing")
        result = binding.default
    return copy.deepcopy(result)


def resolve_node_input(node, root_input, states, plan):
    try:
        value = _resolve(node.input, root_input, states, plan=plan, node_id=node.id)
    except ValidationError as exc:
        raise NodeInputError(str(exc), node_id=node.id, stage="binding") from exc
    if node.input_schema is not None:
        from .workflow_executors import is_alias

        if is_alias(node.tool):
            if not isinstance(value, dict) or "input" not in value:
                raise NodeInputError(
                    "Executor binding requires its business input", node_id=node.id, stage="binding"
                )
            business_input = value["input"]
        else:
            business_input = value
        try:
            validate_input(business_input, node.input_schema, f"Workflow node {node.id!r} input")
        except ValidationError as exc:
            raise NodeInputError(str(exc), node_id=node.id, stage="schema") from exc
    if node.agent is not None and node.agent.input_schema is not None:
        try:
            validate_input(value, node.agent.input_schema, f"Workflow node {node.id!r} Agent input")
        except ValidationError as exc:
            raise NodeInputError(str(exc), node_id=node.id, stage="schema") from exc
    return value


@dataclass(frozen=True)
class WorkflowSelection:
    node_id: str | None = None
    input: Any = None
    skipped: tuple[str, ...] = ()
    done: bool = False
    result: Any = None

    def __post_init__(self):
        if (
            type(self.done) is not bool
            or (self.node_id is not None and not isinstance(self.node_id, str))
            or not isinstance(self.skipped, (tuple, list))
            or any(not isinstance(n, str) for n in self.skipped)
        ):
            raise ValidationError("Invalid Workflow selection")
        canonical(self.input)
        canonical(self.result)
        object.__setattr__(self, "input", copy.deepcopy(self.input))
        object.__setattr__(self, "result", copy.deepcopy(self.result))
        object.__setattr__(self, "skipped", tuple(self.skipped))


def _concurrency(value, minimum=1):
    if type(value) is not int or not minimum <= value <= 32:
        raise ValidationError("Workflow concurrency requires an integer from 1 to 32")


def is_parallel_plan(plan):
    return plan is not None and (
        plan.get("max_concurrency", 1) > 1 or plan.get("schema_version") == 6
    )


def _choices(plan, root_input, states, *, parallel=False):
    if not isinstance(plan, ExecutionPlan):
        raise ValidationError("Interpreter requires ExecutionPlan")
    value = plan.to_dict()
    nodes = [GraphNode.from_dict(node) for node in value["nodes"]]
    if not isinstance(states, dict) or set(states) != {node.id for node in nodes}:
        raise ValidationError("Workflow state must include every node")
    state = copy.deepcopy(states)
    sequenced = value["schema_version"] in (5, 6)
    alternatives = alternative_sources(value["nodes"])
    handled = failure_sources(value["nodes"])
    for name, record in state.items():
        if (
            not isinstance(record, dict)
            or record.get("state")
            not in (
                {
                    "pending",
                    "completed",
                    "skipped",
                    "running",
                    "waiting_approval",
                    "waiting_reconciliation",
                    "waiting_input",
                }
                | ({"failed"} if name in alternatives else set())
                if parallel
                else {"pending", "completed", "skipped"}
            )
            or (record["state"] == "completed" and "result" not in record)
            or sequenced
            and record["state"] == "completed"
            and (type(record.get("completion_order")) is not int or record["completion_order"] < 1)
        ):
            raise ValidationError("Workflow selection requires settled or pending nodes")
        if name in handled and record["state"] == "failed":
            failure = record.get("failure")
            if (
                type(failure) is not dict
                or set(failure) != {"node_id", "code"}
                or failure["node_id"] != name
                or type(failure["code"]) is not str
                or failure["code"] not in JOIN_FAILURES
            ):
                raise ValidationError("Failure route requires the original settled failure")
        canonical(record)
    if "state" in value:
        graph_state = GraphState(**value["state"])
        for node in nodes:
            if node.writes_state and state[node.id]["state"] == "completed":
                graph_state.validate_patch(state[node.id]["result"])
    skipped = []
    while True:
        ready, newly_skipped = [], []
        for node in nodes:
            if state[node.id]["state"] != "pending":
                continue
            dependencies = [state[dep]["state"] for dep in node.depends_on]
            if node.min_successes is None:
                if any(status not in JOIN_TERMINAL for status in dependencies):
                    continue
                source = node.on_failure_of
                other = [state[dep]["state"] for dep in node.depends_on if dep != source]
                skip = (
                    (source is not None and state[source]["state"] != "failed")
                    or (
                        node.compensates is not None
                        and state[node.compensates]["state"] != "completed"
                    )
                    or "failed" in other
                    or (not node.allow_skipped_dependencies and "skipped" in other)
                )
            else:
                if (
                    len(dependencies) - dependencies.count("failed") - dependencies.count("skipped")
                    < node.min_successes
                ):
                    raise ValidationError("Workflow success quorum cannot be met")
                if dependencies.count("completed") < node.min_successes:
                    continue
                skip = False
            if not skip and node.when is not None:
                skip = not _condition_matches(
                    node.when,
                    lambda binding, node_id=node.id: _resolve(
                        binding, root_input, state, plan=plan, node_id=node_id
                    ),
                )
            if skip:
                state[node.id] = {"state": "skipped"}
                newly_skipped.append(node.id)
            else:
                ready.append(node)
        skipped.extend(newly_skipped)
        if not newly_skipped:
            break
    if ready:
        return ready, tuple(skipped), state, None
    if parallel and any(record["state"] not in JOIN_TERMINAL for record in state.values()):
        return [], tuple(skipped), state, None
    if any(record["state"] == "pending" for record in state.values()):
        raise ValidationError("Workflow has no eligible node")
    recovered = {
        node.on_failure_of
        for node in nodes
        if node.on_failure_of is not None and state[node.id]["state"] == "completed"
    }
    if any(state[name]["state"] == "failed" for name in handled - recovered):
        raise ValidationError("No matching failure handler completed")
    if "state" in value:
        result = _state_view(value, state)
    else:
        result = {
            key: record["result"] for key, record in state.items() if record["state"] == "completed"
        }
    if value["output"] is not None:
        result = _resolve(decode_binding(value["output"]), root_input, state, plan=plan)
    return [], tuple(skipped), state, validate_output(result, value["output_schema"])


class WorkflowInterpreter(Protocol):
    identity: dict

    def select(self, plan: ExecutionPlan, input: Any, states: dict) -> WorkflowSelection: ...


class StaticWorkflowInterpreter:
    identity = {"kind": "static-workflow-interpreter", "version": "1"}

    def select(self, plan, input, states):
        ready, skipped, settled, result = _choices(plan, input, states)
        if not ready:
            return WorkflowSelection(skipped=skipped, done=True, result=result)
        node = ready[0]
        return WorkflowSelection(node.id, resolve_node_input(node, input, settled, plan), skipped)


def validate_selection(plan, root_input, states, selection):
    """Host strategies may choose a ready node, never rewrite plan semantics."""
    ready, skipped, settled, result = _choices(plan, root_input, states)
    if len(selection.skipped) != len(skipped) or set(selection.skipped) != set(skipped):
        raise ValidationError("Interpreter returned invalid skipped nodes")
    if not ready:
        if (
            not selection.done
            or selection.node_id is not None
            or selection.input is not None
            or canonical(selection.result) != canonical(result)
        ):
            raise ValidationError("Interpreter returned invalid Workflow completion")
    else:
        node = next((node for node in ready if node.id == selection.node_id), None)
        if (
            node is None
            or selection.done
            or selection.result is not None
            or canonical(selection.input)
            != canonical(resolve_node_input(node, root_input, settled, plan))
        ):
            raise ValidationError("Interpreter returned an ineligible node or input")


class NodeTransform(Protocol):
    identity: dict

    def transform(self, input: Any, config: dict) -> Any: ...


class IdentityTransform:
    identity = {"kind": "identity-transform", "version": "1"}

    def transform(self, input, config):
        if config:
            raise ValidationError("IdentityTransform accepts an empty config")
        canonical(input)
        return copy.deepcopy(input)
