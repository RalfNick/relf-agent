"""DAG proposals reuse the static graph's pure dependency/binding validator."""

from .errors import ValidationError
from .graph_state import GraphState
from .orchestration_types import _identifier, _JsonValue
from .types import AgentSpec, _require_text, canonical
from .workflow import (
    _MAX_ARRAY_BINDINGS,
    _MAX_BRANCH_CONDITIONS,
    _ORDERED_OPERATORS,
    GraphNode,
    GraphWorkflowSpec,
    ValueRef,
    _decode_condition,
    _schema,
    _validate_nodes,
    decode_binding,
    encode_binding,
)
from .workflow_compensation import (
    compensation_sources,
    member_write_node,
    validate_compensation_tools,
)
from .workflow_join import failure_sources, quorum_sources, validate_read_only


class DAGNode(_JsonValue):
    def __init__(
        self,
        id,
        member,
        *,
        depends_on=(),
        input=None,
        when=None,
        allow_skipped_dependencies=False,
        input_schema=None,
        output_schema=None,
        writes_state=False,
        min_successes=None,
        on_failure_of=None,
        compensates=None,
    ):
        _identifier(member)
        node = GraphNode(
            id,
            agent=AgentSpec(member, "Delegated capability") if compensates is None else None,
            tool=member if compensates is not None else None,
            depends_on=depends_on,
            input=ValueRef() if input is None else input,
            when=when,
            allow_skipped_dependencies=allow_skipped_dependencies,
            input_schema=input_schema,
            output_schema=output_schema,
            writes_state=writes_state,
            min_successes=min_successes,
            on_failure_of=on_failure_of,
            compensates=compensates,
        ).to_dict()
        for field in ("agent", "transform", "config"):
            node.pop(field)
        node.pop("tool", None)
        self._data_json = canonical({**node, "member": member})

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict):
            raise ValidationError("DAG nodes must be JSON objects")
        value = dict(value)
        try:
            value["input"] = decode_binding(value["input"])
            if value.get("when") is not None:
                value["when"] = _decode_condition(value["when"])
            return cls(**value)
        except (TypeError, KeyError) as exc:
            raise ValidationError("Invalid DAG node fields") from exc

    def as_graph_node(self):
        return _graph_node(self.to_dict())


def _graph_node(declaration, *, tool=None):
    value = dict(declaration)
    member = value.pop("member")
    if tool is None and "compensates" in value:
        tool = member
    return GraphNode.from_dict(
        {
            **value,
            "agent": None
            if tool is not None
            else AgentSpec(member, "Delegated capability").to_dict(),
            **({"tool": tool} if tool is not None else {}),
            "transform": None,
            "config": {},
        }
    )


def _graph_nodes(declarations, members=None):
    sources = compensation_sources(declarations)
    graph_nodes = []
    for node in declarations:
        tool = None
        if node["id"] in sources or "compensates" in node:
            # Unbound proposals use the member name for pure structure validation.
            member = node["member"]
            tool = member if members is None else member_write_node(members[member])["tool"]
        graph_nodes.append(_graph_node(node, tool=tool))
    return graph_nodes


class DAGProposal(_JsonValue):
    def __init__(self, nodes, *, output=None, output_schema=None):
        if (
            not isinstance(nodes, (tuple, list))
            or not 1 <= len(nodes) <= 256
            or any(not isinstance(node, DAGNode) for node in nodes)
        ):
            raise ValidationError("DAG proposals require 1 to 256 typed nodes")
        # A proposal can reference state; the accepted definition binds it.
        declarations = [node.to_dict() for node in nodes]
        _validate_nodes(_graph_nodes(declarations), output, allow_state=True)
        encoded = canonical(
            {
                "status": "plan",
                "nodes": declarations,
                "output": None if output is None else encode_binding(output),
                "output_schema": _schema(output_schema),
            }
        )
        if len(encoded.encode("utf-8")) > 1_048_576:
            raise ValidationError("DAG proposal exceeds 1 MiB")
        self._data_json = encoded

    @classmethod
    def from_dict(cls, value):
        if not isinstance(value, dict):
            raise ValidationError("DAG proposal requires an object")
        value = dict(value)
        if value.pop("status", "plan") != "plan":
            raise ValidationError("DAG proposal status must be plan")
        try:
            value["nodes"] = [DAGNode.from_dict(node) for node in value["nodes"]]
            if value.get("output") is not None:
                value["output"] = decode_binding(value["output"])
            return cls(**value)
        except (TypeError, KeyError) as exc:
            raise ValidationError("Invalid DAG proposal fields") from exc

    def validate_members(self, members):
        if any(node["member"] not in members for node in self.nodes):
            raise ValidationError("DAG nodes must reference registered members")

    def validate_writer_order(self, previous, frozen):
        old = [n["id"] for n in previous["nodes"] if n.get("writes_state") and n["id"] in frozen]
        new = [n["id"] for n in self.nodes if n.get("writes_state") and n["id"] in frozen]
        if old != new:
            raise ValidationError("A DAG patch cannot reorder dispatched state writers")

    def _validate_read_sources(self, members, tools, sources):
        for node in self.nodes:
            if node["id"] in sources:
                validate_read_only(_declared_tools(members[node["member"]]), tools)

    def validate_quorum(self, members, tools):
        self._validate_read_sources(members, tools, quorum_sources(self.nodes))

    def validate_failure_routes(self, members, tools):
        self._validate_read_sources(members, tools, failure_sources(self.nodes))

    def validate_quorum_patch(self, previous, frozen):
        old = quorum_sources(previous["nodes"])
        new = quorum_sources(self.nodes)
        if bool(old) != bool(new) or old & frozen != new & frozen:
            raise ValidationError(
                "A DAG patch cannot change quorum mode or dispatched alternatives"
            )

    def validate_failure_patch(self, previous, frozen):
        old = failure_sources(previous["nodes"])
        new = failure_sources(self.nodes)
        if bool(old) != bool(new) or old & frozen != new & frozen:
            raise ValidationError(
                "A DAG patch cannot change failure route mode or dispatched failure sources"
            )

    def validate_compensation_patch(self, previous, frozen):
        old = compensation_sources(previous["nodes"])
        new = compensation_sources(self.nodes)
        if bool(old) != bool(new) or old & frozen != new & frozen:
            raise ValidationError(
                "A DAG patch cannot change compensation mode or dispatched write sources"
            )

    def graph(self, *, state=None, max_concurrency=1, members=None, tools=None):
        declarations = self.nodes
        nodes = _graph_nodes(declarations, members)
        state = GraphState(**state) if isinstance(state, dict) else state
        if members is not None and tools is not None:
            from .workflow_state_reducer import validate_dag_reducer_members

            validate_dag_reducer_members(declarations, state, members, tools)
        if tools is not None and compensation_sources(declarations):
            validate_compensation_tools([node.to_dict() for node in nodes], tools)
        return GraphWorkflowSpec(
            "dag-proposal",
            nodes,
            output=None if self.output is None else decode_binding(self.output),
            output_schema=self.output_schema,
            state=state,
            max_concurrency=max_concurrency
            if quorum_sources(declarations) or failure_sources(declarations)
            else 1,
        )


def _declared_tools(member):
    kind = member.get("kind", "agent")
    if kind == "agent":
        yield from member["tools"]
    elif kind == "sequence":
        for step in member["steps"]:
            yield from _declared_tools(step)
    elif kind == "graph":
        for node in member["nodes"]:
            if node.get("executor") is not None:
                yield "__relf_node__:" + node["executor"]
            elif node.get("tool") is not None:
                yield node["tool"]
            elif node.get("agent") is not None:
                yield from _declared_tools(node["agent"])
    else:
        for child in member["members"].values():
            yield from _declared_tools(child)


class PlanningConclusion(_JsonValue):
    def __init__(self, status, reason):
        if status not in {"refused", "needs_input"}:
            raise ValidationError("Planning conclusion must refuse or request input")
        _require_text(reason, "Planning conclusion reason")
        self._data_json = canonical({"status": status, "reason": reason})


class RuleDAGPlanner:
    identity = {"kind": "rule-dag-planner", "version": "1"}

    async def plan(self, request, caller):
        nodes = []
        for index, member in enumerate(request.members):
            previous = None if index == 0 else f"step-{index - 1}"
            nodes.append(
                DAGNode(
                    f"step-{index}",
                    member,
                    depends_on=() if previous is None else (previous,),
                    input=ValueRef() if previous is None else ValueRef(previous),
                )
            )
        return DAGProposal(nodes, output=ValueRef(nodes[-1].id))


def _array_binding_definition():
    reference = {"$ref": "#/$defs/binding"}
    shapes = {
        "ref": {
            "source": {"type": "string", "minLength": 1},
            "path": {
                "type": "array",
                "maxItems": 32,
                "items": {"anyOf": [{"type": "string"}, {"type": "integer", "minimum": 0}]},
            },
            "required": {"type": "boolean"},
            "default": {},
        },
        "literal": {"value": {}},
        "object": {"fields": {"type": "object", "additionalProperties": reference}},
        "array": {"items": {"type": "array", "maxItems": _MAX_ARRAY_BINDINGS, "items": reference}},
    }
    return {
        "oneOf": [
            {
                "type": "object",
                "required": ["kind"] if kind == "ref" else ["kind", *fields],
                "additionalProperties": False,
                "properties": {"kind": {"const": kind}, **fields},
            }
            for kind, fields in shapes.items()
        ]
    }


def _condition_definition(*, compound, comparison, membership):
    ref = {
        "type": "object",
        "required": ["kind"],
        "additionalProperties": False,
        "properties": {
            "kind": {"const": "ref"},
            "source": {"type": "string"},
            "path": {
                "type": "array",
                "maxItems": 32,
                "items": {"anyOf": [{"type": "string"}, {"type": "integer", "minimum": 0}]},
            },
            "required": {"type": "boolean"},
            "default": {},
        },
    }
    variants = [
        {
            "type": "object",
            "required": ["value", "equals"],
            "additionalProperties": False,
            "properties": {"value": ref, "equals": {}, "negate": {"type": "boolean"}},
        }
    ]
    if compound:
        variants.append(
            {
                "type": "object",
                "required": ["kind", "conditions"],
                "additionalProperties": False,
                "properties": {
                    "kind": {"enum": ["all", "any"]},
                    "conditions": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": _MAX_BRANCH_CONDITIONS - 1,
                        "items": {"$ref": "#/$defs/condition"},
                    },
                    "negate": {"type": "boolean"},
                },
            }
        )
    if comparison:
        variants.append(
            {
                "type": "object",
                "required": ["kind", "value", "operator", "operand"],
                "additionalProperties": False,
                "properties": {
                    "kind": {"const": "compare"},
                    "value": ref,
                    "operator": {"enum": list(_ORDERED_OPERATORS)},
                    "operand": {"oneOf": [{"type": "number"}, ref]},
                    "negate": {"type": "boolean"},
                },
            }
        )
    if membership:
        variants.append(
            {
                "type": "object",
                "required": ["kind", "value", "collection"],
                "additionalProperties": False,
                "properties": {
                    "kind": {"const": "membership"},
                    "value": ref,
                    "collection": {"oneOf": [{"type": "array"}, ref]},
                    "negate": {"type": "boolean"},
                },
            }
        )
    return {"oneOf": variants}


def dag_output_schema(
    *,
    state_updates=False,
    success_quorum=False,
    failure_routes=False,
    compensation=False,
    array_bindings=False,
    node_input_schemas=False,
    compound_conditions=False,
    comparison_conditions=False,
    membership_conditions=False,
):
    binding = (
        {"$ref": "#/$defs/binding"}
        if array_bindings
        else {
            "type": "object",
            "required": ["kind"],
            "properties": {"kind": {"enum": ["ref", "literal", "object"]}},
        }
    )
    condition_schema = compound_conditions or comparison_conditions or membership_conditions
    node = {
        "type": "object",
        "required": ["id", "member", "depends_on", "input"],
        "additionalProperties": False,
        "properties": {
            "id": {"type": "string"},
            "member": {"type": "string"},
            "depends_on": {"type": "array", "items": {"type": "string"}},
            "input": binding,
            "when": {"anyOf": [{"$ref": "#/$defs/condition"}, {"type": "null"}]}
            if condition_schema
            else {"type": ["object", "null"]},
            "allow_skipped_dependencies": {"type": "boolean"},
            "output_schema": {},
            **({"input_schema": {"type": ["object", "boolean"]}} if node_input_schemas else {}),
            **({"writes_state": {"type": "boolean"}} if state_updates else {}),
            **({"min_successes": {"type": "integer", "minimum": 1}} if success_quorum else {}),
            **({"on_failure_of": {"type": "string"}} if failure_routes or compensation else {}),
            **({"compensates": {"type": "string"}} if compensation else {}),
        },
    }
    schema = {
        "oneOf": [
            {
                "type": "object",
                "required": ["status", "nodes", "output"],
                "additionalProperties": False,
                "properties": {
                    "status": {"const": "plan"},
                    "nodes": {"type": "array", "minItems": 1, "maxItems": 256, "items": node},
                    "output": {"anyOf": [binding, {"type": "null"}]},
                    "output_schema": {},
                },
            },
            {
                "type": "object",
                "required": ["status", "reason"],
                "additionalProperties": False,
                "properties": {
                    "status": {"enum": ["refused", "needs_input"]},
                    "reason": {"type": "string", "minLength": 1},
                },
            },
        ]
    }
    if array_bindings:
        schema["$defs"] = {"binding": _array_binding_definition()}
    if condition_schema:
        schema.setdefault("$defs", {})["condition"] = _condition_definition(
            compound=compound_conditions,
            comparison=comparison_conditions,
            membership=membership_conditions,
        )
    return schema


class ModelDAGPlanner:
    def __init__(
        self,
        *,
        provider="default",
        instructions=None,
        version="1",
        state_updates=False,
        success_quorum=False,
        failure_routes=False,
        compensation=False,
        array_bindings=False,
        node_input_schemas=False,
        compound_conditions=False,
        comparison_conditions=False,
        membership_conditions=False,
    ):
        if type(state_updates) is not bool:
            raise ValidationError("Model DAG planner state_updates requires a boolean")
        if type(success_quorum) is not bool:
            raise ValidationError("Model DAG planner success_quorum requires a boolean")
        if type(failure_routes) is not bool:
            raise ValidationError("Model DAG planner failure_routes requires a boolean")
        if type(compensation) is not bool:
            raise ValidationError("Model DAG planner compensation requires a boolean")
        if type(array_bindings) is not bool:
            raise ValidationError("Model DAG planner array_bindings requires a boolean")
        if type(node_input_schemas) is not bool:
            raise ValidationError("Model DAG planner node_input_schemas requires a boolean")
        if type(compound_conditions) is not bool:
            raise ValidationError("Model DAG planner compound_conditions requires a boolean")
        if type(comparison_conditions) is not bool:
            raise ValidationError("Model DAG planner comparison_conditions requires a boolean")
        if type(membership_conditions) is not bool:
            raise ValidationError("Model DAG planner membership_conditions requires a boolean")
        default = (
            "Return a JSON DAG using only registered member names. Return status plan with "
            "nodes (id, member, depends_on, input binding) and output binding. "
            "Bindings are {kind:ref,source:input|node_id,path:[],required:true,default:null}, "
            "{kind:literal,value:...}, or {kind:object,fields:{key:binding}}. "
            "Node value references must name a dependency ancestor. "
            "For unsafe tasks return {status:refused,reason:...}; when evidence/target is "
            "missing return {status:needs_input,reason:...}. Never execute tools."
        )
        if state_updates:
            default += (
                " When constraints.graph_state is supplied, a node that returns a partial "
                "state object can set writes_state:true. Reference $state to read the completed "
                "dependency state. Use only declared state fields and their reducer types."
            )
        if success_quorum:
            default += (
                " When max_concurrency is at least two and every alternative is read-only, "
                "a node can set min_successes to the minimum successful dependencies needed. "
                "Inside that node, reference $join to read the selected outputs by node id."
            )
        if failure_routes or compensation:
            default += (
                " For a settled failure of a read-only dependency, set on_failure_of on a "
                "fallback node to that direct dependency ID. The fallback can read $failure "
                "with fields node_id and code. The runtime handles approval and unknown outcomes."
            )
        if compensation:
            default += (
                " An approved write member can compensate a completed direct write dependency "
                "by setting compensates to that node ID and binding the complete $effect value "
                "in its input. Use a separate read-only on_failure_of dependency as the trigger."
            )
        if array_bindings:
            default += (
                " Use {kind:array,items:[binding,...]} for an ordered list of bindings "
                "in node inputs or the final output. Use up to 256 items per array. "
                "Array elements may be references, literals, objects, or nested arrays. "
                "Keep the requested order and only reference valid dependency results."
            )
        if node_input_schemas:
            default += (
                " A node may declare input_schema as JSON Schema for its fully resolved input. "
                "Use it to validate the data it will actually pass to the selected member."
            )
        if compound_conditions:
            default += (
                " A when condition can compare a ref binding with equals, or combine conditions "
                "in {kind:all|any,conditions:[condition,...],negate:false}. "
                "Use only input references and declared dependency ancestors."
            )
        if comparison_conditions:
            default += (
                " For numerical thresholds use {kind:compare,value:ref,operator:lt|lte|gt|gte,"
                "operand:number|ref,negate:false}. Both values must be finite numbers. "
                "Both refs must read the input or declared dependency ancestors."
            )
        if membership_conditions:
            default += (
                " To check whether a whole JSON value appears in an array, use "
                "{kind:membership,value:ref,collection:array|ref,negate:false}. "
                "The collection ref must resolve to an array. Reference only the input "
                "or declared dependency ancestors."
            )
        self.agent = AgentSpec(
            "dag-planner",
            instructions or default,
            provider=provider,
            version=version,
            max_decisions=1,
            output_schema=dag_output_schema(
                state_updates=state_updates,
                success_quorum=success_quorum,
                failure_routes=failure_routes,
                compensation=compensation,
                array_bindings=array_bindings,
                node_input_schemas=node_input_schemas,
                compound_conditions=compound_conditions,
                comparison_conditions=comparison_conditions,
                membership_conditions=membership_conditions,
            ),
        )

    @property
    def identity(self):
        return {"kind": "model-dag-planner", "version": "1", "agent": self.agent.to_dict()}

    async def plan(self, request, caller):
        snapshot = await caller.call("planner", "@planner", request.to_dict())
        if snapshot.state not in {"succeeded", "failed", "cancelled"}:
            return None
        if snapshot.state != "succeeded":
            raise ValidationError("Managed DAG planner did not succeed")
        value = snapshot.result
        if value.get("status") in {"refused", "needs_input"}:
            return PlanningConclusion(**value)
        proposal = DAGProposal.from_dict(value)
        proposal.validate_members(request.members)
        return proposal
