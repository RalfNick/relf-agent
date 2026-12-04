"""Compound branches are declarative, bounded and stable after resuming a Run."""

import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError


def test_grouped_conditions_compose_and_keep_legacy_wire_form():
    first = r.BranchCondition(r.ValueRef(path=("approved",)), True)
    second = r.BranchCondition(r.ValueRef(path=("zone",)), "west")
    nested = r.BranchGroup("all", [first, r.BranchGroup("any", [second], negate=True)])
    graph = r.GraphWorkflowSpec(
        "conditions", [r.GraphNode("check", transform="identity", when=nested)]
    )
    wire = graph.to_dict()
    condition = wire["nodes"][0]["when"]
    assert condition["kind"] == "all"
    assert condition["conditions"][0] == {
        "value": {
            "kind": "ref",
            "source": "input",
            "path": ["approved"],
            "required": True,
            "default": None,
        },
        "equals": True,
        "negate": False,
    }
    assert r.GraphWorkflowSpec.from_dict(wire).to_dict() == wire
    node = r.DAGNode("check", "check", when=nested)
    assert r.DAGNode.from_dict(node.to_dict()).to_dict() == node.to_dict()


def test_groups_reject_unknown_ancestors_and_bounded_or_invalid_shapes():
    leaf = r.BranchCondition(r.ValueRef(), True)
    for kind, children in (("none", [leaf]), ("all", []), ("any", [{}])):
        with pytest.raises(ValidationError):
            r.BranchGroup(kind, children)
    group = leaf
    for _ in range(16):
        group = r.BranchGroup("all", [group])
    with pytest.raises(ValidationError, match="depth"):
        r.BranchGroup("all", [group])
    with pytest.raises(ValidationError, match="ancestor"):
        r.GraphWorkflowSpec(
            "invalid",
            [
                r.GraphNode(
                    "check",
                    transform="identity",
                    when=r.BranchGroup(
                        "any", [leaf, r.BranchCondition(r.ValueRef("missing"), True)]
                    ),
                )
            ],
        )


def test_condition_json_shape_and_model_schema_are_explicit_and_finite():
    from jsonschema import Draft202012Validator

    node = r.DAGNode(
        "work", "worker", when=r.BranchGroup("all", [r.BranchCondition(r.ValueRef(), 1)])
    )
    proposal = r.DAGProposal([node], output=r.ValueRef("work")).to_dict()
    enabled = r.ModelDAGPlanner(compound_conditions=True, array_bindings=True)
    enabled_schema = enabled.agent.output_schema
    assert set(enabled_schema["$defs"]) == {"binding", "condition"}
    assert "condition" not in r.ModelDAGPlanner().agent.output_schema.get("$defs", {})
    validator = Draft202012Validator(enabled_schema)
    assert validator.is_valid(proposal)
    condition = proposal["nodes"][0]["when"]
    condition["conditions"] = [condition["conditions"][0]] * 256
    assert not validator.is_valid(proposal)
    with pytest.raises(ValidationError, match="size limit"):
        r.DAGProposal.from_dict(proposal)

    with pytest.raises(ValidationError, match="compound_conditions"):
        r.ModelDAGPlanner(compound_conditions=1)


def test_ordered_comparison_supports_a_literal_or_bound_threshold():
    from relf_agent.workflow import _condition_matches, _decode_condition, _encode_condition

    quantity = r.ValueRef(path=("quantity",))
    limit = r.ValueRef(path=("limit",))
    value = {"quantity": 10, "limit": 10.5}

    def resolve(binding):
        return value[binding.path[0]]

    for operator, operand, expected in (
        ("lt", limit, True),
        ("lte", 10, True),
        ("gt", limit, False),
        ("gte", 10, True),
    ):
        condition = r.BranchComparison(quantity, operator, operand)
        wire = _encode_condition(condition)
        assert wire["kind"] == "compare"
        assert _encode_condition(_decode_condition(wire)) == wire
        assert _condition_matches(condition, resolve) is expected
    assert not _condition_matches(r.BranchComparison(quantity, "gte", 10, negate=True), resolve)

    for invalid in (True, None, "10", float("nan"), float("inf")):
        with pytest.raises(ValidationError, match="finite JSON number"):
            r.BranchComparison(quantity, "gte", invalid)
        value["quantity"] = invalid
        with pytest.raises(ValidationError, match="finite JSON number"):
            _condition_matches(r.BranchComparison(quantity, "gte", 10), resolve)
    with pytest.raises(ValidationError, match="comparison"):
        r.BranchComparison(quantity, "unknown", 10)


def test_ordered_comparison_validates_both_references_and_model_declaration():
    from jsonschema import Draft202012Validator

    quantity = r.ValueRef(path=("quantity",))
    threshold = r.BranchComparison(quantity, "lt", r.ValueRef(path=("limit",)))
    proposal = r.DAGProposal([r.DAGNode("work", "worker", when=threshold)]).to_dict()
    enabled = r.ModelDAGPlanner(comparison_conditions=True)
    strict = Draft202012Validator(enabled.agent.output_schema)
    assert strict.is_valid(proposal)
    without_comparison = r.ModelDAGPlanner(compound_conditions=True)
    assert not Draft202012Validator(without_comparison.agent.output_schema).is_valid(proposal)
    proposal["nodes"][0]["when"]["operand"] = False
    assert not strict.is_valid(proposal)
    with pytest.raises(ValidationError):
        r.DAGProposal.from_dict(proposal)
    with pytest.raises(ValidationError, match="ancestor"):
        r.GraphWorkflowSpec(
            "bad-threshold",
            [
                r.GraphNode(
                    "route",
                    transform="identity",
                    when=r.BranchComparison(quantity, "lt", r.ValueRef("unrelated")),
                )
            ],
        )
    with pytest.raises(ValidationError, match="comparison_conditions"):
        r.ModelDAGPlanner(comparison_conditions="true")
    r.ComponentRegistry().prepare(
        "planners", {"adapter": "dag-model", "config": {"comparison_conditions": True}}
    )


def test_array_membership_matches_complete_json_values_and_round_trips():
    from relf_agent.workflow import _condition_matches, _decode_condition, _encode_condition

    value = r.ValueRef(path=("requested",))
    collection = r.ValueRef(path=("allowed",))
    input = {
        "requested": {"quantity": 1, "sku": "A"},
        "allowed": [{"sku": "A", "quantity": 1}, False, None],
    }

    def resolve(binding):
        return input[binding.path[0]]

    condition = r.BranchMembership(value, collection)
    wire = _encode_condition(condition)
    assert wire["kind"] == "membership"
    assert _encode_condition(_decode_condition(wire)) == wire
    assert _condition_matches(condition, resolve)
    input["requested"] = 0
    assert not _condition_matches(condition, resolve)
    input["requested"] = None
    assert _condition_matches(condition, resolve)
    assert not _condition_matches(r.BranchMembership(value, []), resolve)
    assert _condition_matches(r.BranchMembership(value, [], negate=True), resolve)

    input["allowed"] = "A"
    with pytest.raises(ValidationError, match="array"):
        _condition_matches(condition, resolve)
    with pytest.raises(ValidationError, match="array"):
        r.BranchMembership(value, {"A": True})
    with pytest.raises(ValidationError):
        r.BranchMembership(value, [float("nan")])


def test_membership_list_binding_and_model_schema_are_explicit():
    from jsonschema import Draft202012Validator

    value = r.ValueRef(path=("region",))
    condition = r.BranchMembership(value, r.ValueRef(path=("allowed",)))
    proposal = r.DAGProposal([r.DAGNode("work", "worker", when=condition)]).to_dict()
    selected = r.ModelDAGPlanner(membership_conditions=True)
    schema = Draft202012Validator(selected.agent.output_schema)
    assert schema.is_valid(proposal)
    assert not Draft202012Validator(
        r.ModelDAGPlanner(comparison_conditions=True).agent.output_schema
    ).is_valid(proposal)
    assert r.DAGProposal.from_dict(proposal).to_dict() == proposal

    proposal["nodes"][0]["when"]["collection"] = "west"
    assert not schema.is_valid(proposal)
    with pytest.raises(ValidationError, match="array"):
        r.DAGProposal.from_dict(proposal)
    with pytest.raises(ValidationError, match="ancestor"):
        r.GraphWorkflowSpec(
            "unbound",
            [
                r.GraphNode(
                    "route",
                    transform="identity",
                    when=r.BranchMembership(value, r.ValueRef("unrelated")),
                )
            ],
        )
    with pytest.raises(ValidationError, match="membership_conditions"):
        r.ModelDAGPlanner(membership_conditions="yes")
    r.ComponentRegistry().prepare(
        "planners", {"adapter": "dag-model", "config": {"membership_conditions": True}}
    )


@pytest.mark.parametrize(
    "predicate,input",
    [
        ("numeric", {"quantity": True}),
        ("numeric", {"quantity": "10"}),
        ("membership", {"quantity": 10, "allowed": "10"}),
        ("membership", {"quantity": 10, "allowed": {"ten": 10}}),
    ],
)
def test_invalid_runtime_condition_does_not_dispatch_tool(tmp_path, predicate, input):
    invocations = []
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True)
    async def reserve(quantity: int):
        invocations.append(quantity)
        return {"reserved": quantity}

    value = r.ValueRef(path=("quantity",))
    when = (
        r.BranchComparison(value, "gte", 10)
        if predicate == "numeric"
        else r.BranchMembership(value, r.ValueRef(path=("allowed",)))
    )
    graph = r.GraphWorkflowSpec(
        "inventory",
        [
            r.GraphNode(
                "reserve",
                tool="reserve",
                when=when,
            )
        ],
    )

    async def scenario():
        with r.LocalEngine(
            r.SQLiteStore(tmp_path / "invalid.sqlite"), providers={}, tools=tools
        ) as engine:
            handle = engine.submit(graph, input, command_id="inventory")
            result = await engine.drive(handle.run_id)
            assert result.state == "failed" and result.error["code"] == "validation_error"
            assert result.pending == () and invocations == []
            assert all(
                event.kind != "tool_dispatch_intent" for event in engine.events(handle.run_id)
            )

    asyncio.run(scenario())


ROOT_INPUT = {"approved": True}
POSITIVE_REPLY = {"zone": "west"}
NEGATIVE_REPLY = {"zone": "east"}


def branch_group(negate=False, *, predicate="equals"):
    if predicate == "numeric":
        signal = r.BranchComparison(
            r.ValueRef("human", ("reply", "quantity")), "gte", r.ValueRef(path=("minimum",))
        )
    elif predicate == "membership":
        signal = r.BranchMembership(
            r.ValueRef(path=("region",)), r.ValueRef("human", ("reply", "allowed"))
        )
    else:
        signal = r.BranchCondition(r.ValueRef("human", ("reply", "zone")), "west")
    return r.BranchGroup(
        "all",
        [
            r.BranchCondition(r.ValueRef(path=("approved",)), True),
            r.BranchGroup(
                "any",
                [
                    signal,
                    r.BranchCondition(r.ValueRef(path=("urgent",)), True),
                ],
            ),
        ],
        negate=negate,
    )


def selection_result():
    return r.InputMap(
        {name: r.ValueRef(name, required=False, default=None) for name in ("ship", "hold")}
    )


class BranchProvider:
    def __init__(self, name, calls, proposal=None):
        self.name = name
        self.calls = calls
        self.proposal = proposal
        self.identity = {"kind": "compound-branch-fixture", "version": "1", "name": name}

    async def complete(self, messages, tools):
        assert not tools
        self.calls.append(self.name)
        return r.ModelResponse(self.name if self.proposal is None else self.proposal.to_dict())


def scenario(kind, calls, *, predicate="equals"):
    tools = r.ToolRegistry()
    fields = {
        "equals": {"zone": {"enum": ["east", "west"]}},
        "numeric": {"quantity": {"type": "number"}},
        "membership": {"allowed": {"type": "array", "items": {"type": "string"}}},
    }[predicate]
    r.register_user_input(
        tools,
        policy=r.UserInputPolicy(
            {
                "type": "object",
                "required": list(fields),
                "properties": fields,
            }
        ),
    )
    members = {
        "human": r.AgentSpec("human", "Choose a zone.", provider="human", tools=("request_input",)),
        **{name: r.AgentSpec(name, "Return route.", provider=name) for name in ("ship", "hold")},
    }
    providers = {
        "human": r.UserInputProvider(prompt="Which zone?"),
        **{name: BranchProvider(name, calls) for name in ("ship", "hold")},
    }
    options = {"tools": tools, "providers": providers}
    if kind == "dynamic":
        planned = r.DAGProposal(
            [
                r.DAGNode("human", "human", input=r.ValueRef()),
                *[
                    r.DAGNode(
                        name,
                        name,
                        depends_on=("human",),
                        when=branch_group(name == "hold", predicate=predicate),
                    )
                    for name in ("ship", "hold")
                ],
            ],
            output=selection_result(),
        )
        providers["planner"] = BranchProvider("planner", calls, planned)
        options["planners"] = {
            "model": r.ModelDAGPlanner(
                provider="planner",
                compound_conditions=True,
                array_bindings=True,
                comparison_conditions=predicate == "numeric",
                membership_conditions=predicate == "membership",
            )
        }
        return r.DynamicWorkflowSpec(
            "compound-dag", members, planner="model", plan_mode="dag"
        ), options
    return r.GraphWorkflowSpec(
        "compound-graph",
        [
            r.GraphNode("human", agent=members["human"]),
            *[
                r.GraphNode(
                    name,
                    agent=members[name],
                    depends_on=("human",),
                    when=branch_group(name == "hold", predicate=predicate),
                )
                for name in ("ship", "hold")
            ],
        ],
        output=selection_result(),
    ), options


async def reply_and_follow(host, ref, question, reply, route, calls, kind, seconds):
    handle = await host.aattach(ref)
    assert (await handle.wait_for_control(wait_timeout=seconds)).controls == (question,)
    asking = await host.aattach(r.RunRef.from_dict(question["ref"]))
    target = (question["pending_id"], question["target_digest"])
    receipt = await asking.send_input(*target, reply, command_id="reply")
    assert receipt.apply_state == "applied"
    done = (await handle.wait(wait_timeout=seconds, terminal_only=True)).snapshot
    expected = {name: name if name == route else None for name in ("ship", "hold")}
    assert done.state == "succeeded" and done.result == expected, done
    assert await asking.send_input(*target, reply, command_id="reply") == receipt
    assert calls == (["planner"] if kind == "dynamic" else []) + [route]
    return handle


@pytest.mark.parametrize("kind", ["static", "dynamic"])
@pytest.mark.parametrize(
    "root,reply,route,predicate",
    [
        (ROOT_INPUT, POSITIVE_REPLY, "ship", "equals"),
        ({"approved": False}, NEGATIVE_REPLY, "hold", "equals"),
        ({"approved": True, "minimum": 10}, {"quantity": 10.0}, "ship", "numeric"),
        ({"approved": True, "minimum": 10, "urgent": False}, {"quantity": 9}, "hold", "numeric"),
        ({"approved": True, "region": "west"}, {"allowed": ["west", "east"]}, "ship", "membership"),
        (
            {"approved": True, "region": "west", "urgent": False},
            {"allowed": ["east"]},
            "hold",
            "membership",
        ),
    ],
)
def test_short_circuit_routing_continues_after_sqlite_reopen(
    tmp_path, kind, root, reply, route, predicate
):
    async def run():
        calls = []
        graph, options = scenario(kind, calls, predicate=predicate)

        def host():
            engine = r.LocalEngine(r.SQLiteStore(tmp_path / "conditions.sqlite"), **options)
            return r.Runtime(engine, owned=True)

        async with host() as runtime:
            handle = await runtime.create_agent(graph).submit(root, command_id="submit")
            ref = handle.ref
            (question,) = (await handle.wait_for_control(wait_timeout=10)).controls
            assert question["kind"] == "input"
            assert calls == (["planner"] if kind == "dynamic" else [])
        async with host() as runtime:
            await reply_and_follow(runtime, ref, question, reply, route, calls, kind, 10)

    asyncio.run(asyncio.wait_for(run(), 35))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("kind", ["static", "dynamic"])
@pytest.mark.parametrize("predicate", ["equals", "numeric", "membership"])
def test_temporal_reuses_compound_conditions_after_worker_change(tmp_path, kind, predicate):
    async def run():
        from temporalio.client import Client

        calls = []
        graph, options = scenario(kind, calls, predicate=predicate)
        input, reply = {
            "equals": (ROOT_INPUT, POSITIVE_REPLY),
            "numeric": ({"approved": True, "minimum": 10}, {"quantity": 10.0}),
            "membership": ({"approved": True, "region": "west"}, {"allowed": ["west"]}),
        }[predicate]
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "compound-conditions-" + uuid.uuid4().hex

        def worker():
            return r.TemporalRuntime(**options)

        original = worker()
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("compound-condition", queue),
            release=original.orchestration_release,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=original):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(graph).submit(input, command_id="submit")
                    ref = handle.ref
                    (question,) = (await handle.wait_for_control(wait_timeout=15)).controls
                    assert calls == (["planner"] if kind == "dynamic" else [])
            replacement = worker()
            async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await reply_and_follow(
                        host, ref, question, reply, "ship", calls, kind, 20
                    )
                    workflow = (await handle.diagnostics()).workflow
                histories = [ref.run_id, *(child["run_id"] for child in workflow["children"])]
                assert len(histories) == (3 if kind == "static" else 4)
                mapping = {}
                for index, run_id in enumerate(histories):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    filename = f"{kind}-{index}-compound-condition.json"
                    (tmp_path / filename).write_text(history.to_json(), encoding="utf-8")
                    mapping[filename] = run_id
                    await r.replay_temporal_history(history, namespace=client.namespace)
                (tmp_path / "history-index.json").write_text(
                    json.dumps({"namespace": client.namespace, "runs": mapping}), encoding="utf-8"
                )
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 70))


def test_bounded_loop_checks_adopted_results_with_the_same_predicate():
    from relf_agent.bounded_loop_factories import build
    from relf_agent.planning import PlanningRequest

    condition = {
        "kind": "all",
        "conditions": [
            {"value": {"kind": "ref", "path": ["validated"]}, "equals": True},
            {"value": {"kind": "ref", "path": ["published"]}, "equals": True},
        ],
    }
    (policy,) = build({"until": condition, "max_iterations": 2}, None).values()
    first = {"id": "first", "member": "worker", "result": {"validated": False}}
    second = {"id": "second", "member": "worker", "result": {"validated": True, "published": True}}
    assert policy.verify(PlanningRequest({}, ("worker",), [first], 0)).status == "replan"
    assert (
        policy.verify(PlanningRequest({}, ("worker",), [first, second], 1)).result
        == second["result"]
    )
    condition["conditions"][1]["value"]["source"] = "undeclared"
    with pytest.raises(ValidationError, match="required input reference"):
        build({"until": condition}, None)


def test_bounded_loop_stops_when_adopted_result_reaches_numeric_target():
    from relf_agent.bounded_loop_factories import build
    from relf_agent.planning import PlanningRequest

    condition = {
        "kind": "compare",
        "value": {"kind": "ref", "path": ["completed"]},
        "operator": "gte",
        "operand": {"kind": "ref", "path": ["target"]},
    }
    (policy,) = build({"until": condition, "max_iterations": 2}, None).values()
    first = {"id": "first", "member": "worker", "result": {"completed": 7, "target": 8}}
    second = {"id": "second", "member": "worker", "result": {"completed": 8, "target": 8}}
    assert policy.verify(PlanningRequest({}, ("worker",), [first], 0)).status == "replan"
    result = policy.verify(PlanningRequest({}, ("worker",), [first, second], 1))
    assert result.status == "succeeded" and result.result == second["result"]
    condition["operand"]["source"] = "foreign-node"
    with pytest.raises(ValidationError, match="required input reference"):
        build({"until": condition}, None)


def test_bounded_loop_stops_when_adopted_status_matches_allowed_values():
    from relf_agent.bounded_loop_factories import build
    from relf_agent.planning import PlanningRequest

    condition = {
        "kind": "membership",
        "value": {"kind": "ref", "path": ["status"]},
        "collection": ["done", "already_done"],
    }
    (policy,) = build({"until": condition, "max_iterations": 2}, None).values()
    first = {"id": "first", "member": "worker", "result": {"status": "pending"}}
    second = {"id": "second", "member": "worker", "result": {"status": "already_done"}}
    assert policy.verify(PlanningRequest({}, ("worker",), [first], 0)).status == "replan"
    result = policy.verify(PlanningRequest({}, ("worker",), [first, second], 1))
    assert result.status == "succeeded" and result.result == second["result"]
    condition["collection"] = {"kind": "ref", "source": "foreign", "path": ["allowed"]}
    with pytest.raises(ValidationError, match="required input reference"):
        build({"until": condition}, None)
