"""Run application reducers as managed nodes with adopted JSON results."""

import asyncio
import inspect
import json

from .component_fingerprint import executable_digest
from .errors import DefinitionMismatch, ValidationError
from .graph_state import STATE_SOURCE, GraphState, _bounded_json, state_overwrite
from .tools import ThreadExecutionTracker, _entry_pin, _same_entry_pin, current_thread_tracker
from .types import _require_text, canonical
from .workflow import (
    GraphNode,
    GraphWorkflowSpec,
    InputList,
    InputMap,
    Literal,
    ValueRef,
    encode_binding,
)
from .workflow_executors import NodeExecutorRegistry, NodeExecutorSpec, alias_name, is_alias

_MAX_UPDATES = 64


class _StateReducerExecutor:
    def __init__(self, reducer, field, version):
        if (
            not inspect.isfunction(reducer)
            or inspect.iscoroutinefunction(reducer)
            or inspect.isgeneratorfunction(reducer)
            or inspect.isasyncgenfunction(reducer)
        ):
            raise ValidationError("State reducer requires a synchronous Python function")
        try:
            inspect.signature(reducer).bind(None, None)
        except (TypeError, ValueError) as exc:
            raise ValidationError("State reducer must accept current and incoming values") from exc
        self._function = reducer
        self._pin = _entry_pin(reducer)
        self._digest = executable_digest(reducer)
        self._field = field
        self._version = version

    def _check(self):
        try:
            current = _entry_pin(self._function)
            fingerprint = executable_digest(self._function)
        except ValidationError as exc:
            raise DefinitionMismatch("The original state reducer changed") from exc
        if not _same_entry_pin(current, self._pin) or fingerprint != self._digest:
            raise DefinitionMismatch("The original state reducer changed")

    @property
    def identity(self):
        self._check()
        return {
            "kind": "managed-state-reducer",
            "version": self._version,
            "field": self._field,
            "implementation_digest": self._digest,
        }

    def _fold(self, input):
        self._check()
        # Detach from the adopted source payload, even when a reducer mutates
        # its Python arguments during the fold.
        values = json.loads(_bounded_json(input, "State reducer input"))
        current = values["current"]
        for update in values["updates"]:
            current = self._function(current, update)
            if (
                inspect.isawaitable(current)
                or inspect.isgenerator(current)
                or inspect.isasyncgen(current)
            ):
                if inspect.iscoroutine(current) or inspect.isgenerator(current):
                    current.close()
                raise ValidationError("State reducer must return a completed JSON value")
            current = json.loads(_bounded_json(current, "State reducer result"))
        self._check()
        return {self._field: state_overwrite(current)}

    async def execute(self, input, config, context):
        tracker = current_thread_tracker.get()
        if tracker is not None:
            return await tracker.run(self._fold, input, group=context.run_id)

        # A remote Activity has no Local Engine thread owner. Hold that
        # Activity open until its blocking reducer exits, even under cancellation.
        tracker = ThreadExecutionTracker()
        try:
            return await tracker.run(self._fold, input)
        except asyncio.CancelledError:
            while tracker.has_active:
                try:
                    await tracker.drain()
                except asyncio.CancelledError:
                    continue
            raise


def register_state_reducer(
    registry, reducer, *, name, field, version="1", requires_approval=False, cost=1
):
    """Register a trusted Python fold through the existing read-only node port."""
    if not isinstance(registry, NodeExecutorRegistry):
        raise ValidationError("State reducer requires a NodeExecutorRegistry")
    _require_text(field, "State reducer field")
    spec = NodeExecutorSpec(
        name,
        "Fold ordered updates into a declared workflow state field",
        effect="read_only",
        version=version,
        input_schema={
            "type": "object",
            "properties": {
                "field": {"const": field},
                "current": True,
                "updates": {"type": "array", "minItems": 1, "maxItems": _MAX_UPDATES},
            },
            "required": ["field", "current", "updates"],
            "additionalProperties": False,
        },
        config_schema={"type": "object", "additionalProperties": False},
        requires_approval=requires_approval,
        cost=cost,
    )
    registry.register(spec, _StateReducerExecutor(reducer, field, version))


def validate_reducer_nodes(graph, tools):
    """Require the original field grant before admitting a reducer node."""
    state = graph.get("state") or {}
    for node in graph["nodes"]:
        alias = node.get("tool")
        if node.get("executor") is not None:
            alias = alias_name(node["executor"])
        if not is_alias(alias):
            continue
        component = (
            tools.get(alias, {}).get("config", {}).get("node_executor", {}).get("component", {})
        )
        if component.get("kind") != "managed-state-reducer":
            continue
        field = component.get("field")
        if (
            type(field) is not str
            or field not in state.get("overwrite_fields", ())
            or field not in state.get("initial", {})
            or node.get("writes_state") is not True
        ):
            raise ValidationError(
                "State reducer needs an initial state field with overwrite enabled"
            )


def _reducer_input(field, sources):
    _require_text(field, "State reducer field")
    if (
        type(sources) not in (tuple, list)
        or not 1 <= len(sources) <= _MAX_UPDATES
        or any(type(name) is not str or not name for name in sources)
        or len(set(sources)) != len(sources)
    ):
        raise ValidationError("State reducer requires 1 to 64 distinct source nodes")
    return InputMap(
        {
            "field": Literal(field),
            "current": ValueRef(STATE_SOURCE, (field,)),
            "updates": InputList([ValueRef(name, (field,)) for name in sources]),
        }
    )


def state_reducer_node(node_id, *, executor, field, sources):
    """Build an ordinary write node folding outputs from explicit dependencies."""
    _require_text(executor, "State reducer executor")
    return GraphNode(
        node_id,
        executor=executor,
        depends_on=sources,
        writes_state=True,
        input=_reducer_input(field, sources),
    )


def state_reducer_member(*, executor, field, name="state-reducer", version="1"):
    """Expose a pinned reducer as a DAG member returning its original state patch."""
    _require_text(executor, "State reducer executor")
    _require_text(field, "State reducer field")
    return GraphWorkflowSpec(
        name,
        [GraphNode("reduce", executor=executor, writes_state=True)],
        version=version,
        output=ValueRef("reduce"),
        state=GraphState({field: "replace"}, {field: None}, overwrite_fields=(field,)),
        state_reducer_member_protocol=1,
    )


def state_reducer_dag_node(node_id, *, member, field, sources, when=None):
    """Bind a managed reducer member to the outer DAG state and ordered sources."""
    from .dag_planning import DAGNode

    return DAGNode(
        node_id,
        member,
        input=_reducer_input(field, sources),
        depends_on=sources,
        writes_state=True,
        when=when,
    )


def _member_reducer_field(member, tools, *, label="DAG state reducer"):
    if "state_reducer_member_protocol" not in member:
        return None
    nodes = member.get("nodes") or ()
    executor = nodes[0].get("executor") if len(nodes) == 1 else None
    if executor is None:
        raise ValidationError(f"{label} requires its original registered executor")
    component = (
        tools.get(alias_name(executor), {})
        .get("config", {})
        .get("node_executor", {})
        .get("component", {})
    )
    field = component.get("field")
    if component.get("kind") != "managed-state-reducer" or not isinstance(field, str):
        raise ValidationError(f"{label} requires its original registered executor")
    template = state_reducer_member(
        executor=executor, field=field, name=member["name"], version=member["version"]
    )
    if template.to_dict() != member:
        raise ValidationError(f"{label} member definition differs from its template")
    return field


def validate_dag_reducer_members(nodes, state, members, tools):
    """Validate reducer member inputs before the original DAG adopts a proposal."""
    state = state.to_dict() if isinstance(state, GraphState) else {}
    fields = {}
    for node in nodes:
        member = node["member"]
        if member not in fields:
            fields[member] = _member_reducer_field(members.get(member, {}), tools)
        field = fields[member]
        if field is None:
            continue
        if field not in state.get("overwrite_fields", ()) or field not in state.get("initial", {}):
            raise ValidationError(
                "DAG state reducer requires an initial field with overwrite enabled"
            )
        if (
            node.get("writes_state") is not True
            or node.get("min_successes") is not None
            or node.get("allow_skipped_dependencies")
            or "compensates" in node
            or canonical(encode_binding(_reducer_input(field, node["depends_on"])))
            != canonical(node["input"])
        ):
            raise ValidationError(
                "DAG state reducer must use original state and ordered dependencies"
            )


def validate_team_reducer_members(definition, tools):
    state = definition.get("state", {})
    grants = definition.get("state_access", {})
    for name in definition.get("state_reducer_members", ()):
        field = _member_reducer_field(
            definition["members"][name], tools, label="Team state reducer"
        )
        access = grants.get(name, {})
        if (
            field is None
            or field not in state.get("initial", {})
            or field not in state.get("overwrite_fields", ())
            or field not in access.get("read", ())
            or field not in access.get("write", ())
        ):
            raise ValidationError(
                "Team state reducer requires an initial field and read, write and overwrite grants"
            )
