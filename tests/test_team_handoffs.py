import asyncio
import json

import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, ValidationError
from relf_agent.orchestration_types import TeamRequest

ROUTES = {"entry": "intake", "routes": {"intake": ["billing"]}}
TASK = {"case": "A", "intake_only": "private source note"}
CARRY = {"case": "A"}
RETURN = {"case": "A", "settled": True}
BILLING_INPUT = {
    "type": "object",
    "properties": {"case": {"$ref": "#/$defs/caseId"}},
    "required": ["case"],
    "additionalProperties": False,
    "$defs": {"caseId": {"type": "string", "minLength": 1}},
}
TYPED_ROUTES = {**ROUTES, "input_schemas": {"billing": BILLING_INPUT}}


def instruction(target, input):
    return {"kind": "handoff", "target": target, "input": input}


def finish(result):
    return {"kind": "finish", "result": result}


def select(results, *, config=ROUTES, **history):
    return r.HandoffTeam().select(
        TeamRequest(TASK, ["intake", "billing", "other"], results, config, **history)
    )


def test_handoff_is_one_stable_proposal_at_a_time():
    first = select({})
    assert first.calls == [{"id": "intake", "member": "intake", "input": TASK}]
    second = select({"intake": instruction("billing", CARRY)})
    assert second.calls == [{"id": "billing", "member": "billing", "input": CARRY}]
    completed = select({"billing": finish({"receipt": 9}), "intake": instruction("billing", CARRY)})
    assert completed.done and completed.result == {"receipt": 9}


@pytest.mark.parametrize("target", ["other", "outside"])
def test_handoff_rejects_targets_outside_the_active_members_routes(target):
    with pytest.raises(AuthorizationDenied, match="route"):
        select({"intake": instruction(target, CARRY)})


def test_handoff_validates_the_recipient_payload_using_its_own_schema():
    handoff = {"intake": instruction("billing", CARRY)}
    assert select(handoff, config=TYPED_ROUTES).calls == [
        {"id": "billing", "member": "billing", "input": CARRY}
    ]
    with pytest.raises(ValidationError, match="input does not match"):
        select({"intake": instruction("billing", TASK)}, config=TYPED_ROUTES)
    with pytest.raises(AuthorizationDenied, match="route"):
        select({"intake": instruction("other", TASK)}, config=TYPED_ROUTES)


def test_handoff_validates_entry_before_proposing_its_first_child():
    config = {**ROUTES, "input_schemas": {"intake": BILLING_INPUT}}
    with pytest.raises(ValidationError, match="input does not match"):
        select({}, config=config)


@pytest.mark.parametrize("schema", [None, {"type": "unsupported"}, {"required": "case"}])
def test_handoff_rejects_invalid_schema_declarations_even_for_later_members(schema):
    with pytest.raises(ValidationError, match="input Schema"):
        select({}, config={**ROUTES, "input_schemas": {"billing": schema}})


def test_handoff_rejects_input_schemas_for_unknown_members():
    with pytest.raises(ValidationError, match="registered Team members"):
        select({}, config={**ROUTES, "input_schemas": {"unknown": BILLING_INPUT}})


def test_handoff_schema_cannot_resolve_resources_outside_its_declaration():
    with pytest.raises(ValidationError, match="reference cannot be resolved"):
        select(
            {"intake": instruction("billing", CARRY)},
            config={**ROUTES, "input_schemas": {"billing": {"$ref": "https://example.invalid/id"}}},
        )


def test_loop_and_non_directive_are_refused():
    with pytest.raises(ValidationError, match="already completed"):
        select(
            {"intake": instruction("billing", CARRY), "billing": instruction("intake", None)},
            config={"entry": "intake", "routes": {"intake": ["billing"], "billing": ["intake"]}},
        )
    with pytest.raises(ValidationError, match="directive"):
        select({"intake": "success"})
    with pytest.raises(ValidationError, match="config"):
        select({}, config={"entry": "intake", "routes": {"intake": ["outside"]}})


def test_explicit_bounded_team_proposes_distinct_calls_when_a_member_returns():
    config = {**TYPED_ROUTES, "routes": {"intake": ["billing"], "billing": ["intake"]}}
    completed = [{"id": "visit-1", "member": "intake"}, {"id": "visit-2", "member": "billing"}]
    next_call = select(
        {"intake": instruction("billing", CARRY), "billing": instruction("intake", RETURN)},
        config=config,
        completed_calls=completed,
    )
    assert next_call.calls == [{"id": "visit-3", "member": "intake", "input": RETURN}]
    completed.append({"id": "visit-3", "member": "intake"})
    done = select(
        {"intake": finish("settled"), "billing": instruction("intake", RETURN)},
        config=config,
        completed_calls=completed,
    )
    assert done.done and done.result == "settled"


def test_team_limit_is_serialized_and_rejects_invalid_declarations():
    definition = team(max_steps=3).to_dict()
    assert r.TeamSpec.from_dict(definition).to_dict() == definition
    assert "max_steps" not in team().to_dict()
    for limit in (0, True, 257):
        with pytest.raises(ValidationError, match="step limit"):
            team(max_steps=limit)
    definition["completion_policy"] = "checked"
    assert r.TeamSpec.from_dict(definition).to_dict() == definition


@pytest.mark.parametrize(
    "output,target_ok",
    [
        (instruction("billing", {"case": "A"}), True),
        (finish(None), True),
        (instruction("other", {}), False),
        ({"kind": "finish"}, False),
    ],
)
def test_declared_output_schema_matches_the_directive(output, target_ok):
    from jsonschema import Draft202012Validator

    schema = r.HandoffTeam.output_schema("billing")
    Draft202012Validator.check_schema(schema)
    assert Draft202012Validator(schema).is_valid(output) is target_ok


class Provider:
    def __init__(self, member, calls, handoff_input=CARRY, *, cycle=False):
        self.member = member
        self.calls = calls
        self.handoff_input = handoff_input
        self.cycle = cycle
        self.identity = {"kind": "handoff-fixture", "version": "1", "member": member}

    async def complete(self, messages, tools):
        body = next(m["content"] for m in messages if m["role"] == "user")
        incoming = json.loads(body)
        self.calls.append((self.member, incoming))
        if self.member == "intake":
            if incoming == RETURN:
                return r.ModelResponse(finish({"paid": True}))
            return r.ModelResponse(instruction("billing", self.handoff_input))
        if not any(m["role"] == "tool" for m in messages):
            return r.ModelResponse(tool_calls=[r.ToolCall("settle", {}, "settle-A")])
        return r.ModelResponse(
            instruction("intake", RETURN) if self.cycle else finish({"paid": True})
        )


def providers(calls, *, cycle=False):
    return {name: Provider(name, calls, cycle=cycle) for name in ("intake", "billing")}


def team(config=TYPED_ROUTES, *, max_steps=None):
    cycle = max_steps is not None
    if cycle:
        config = {**config, "routes": {**config["routes"], "billing": ["intake"]}}
    return r.TeamSpec(
        "account",
        {
            "intake": r.AgentSpec(
                "intake",
                "Direct intake",
                provider="intake",
                output_schema=r.HandoffTeam.output_schema("billing"),
            ),
            "billing": r.AgentSpec(
                "billing",
                "Handle billing",
                ("settle",),
                provider="billing",
                output_schema=r.HandoffTeam.output_schema(*(["intake"] if cycle else [])),
            ),
        },
        strategy="handoff",
        strategy_config=config,
        child_budget=8,
        **({"max_steps": max_steps} if cycle else {}),
    )


def make_tools(effects, *, write=False):
    registry = r.ToolRegistry()

    @registry.tool(
        effect="idempotent_write" if write else "read_only",
        requires_approval=True,
        context_parameter="context",
    )
    async def settle(*, context):
        effects.append(context.effect_key)
        return {"paid": True}

    return registry


def profile_parts(calls, tools, *, handoff_input=CARRY, cycle=False):
    registry = r.ComponentRegistry()
    registry.register(
        "provider",
        "fixture-handoff",
        lambda config, _: Provider(config["member"], calls, handoff_input, cycle=cycle),
    )
    registry.register("tools", "fixture-handoff", lambda config, _: tools)
    providers = {
        name: {"adapter": "fixture-handoff", "config": {"member": name}}
        for name in ("intake", "billing")
    }
    components = {
        "tools": {"adapter": "fixture-handoff"},
        "team_strategies": {"adapter": "handoff"},
    }
    return registry, providers, components


def handoff_session_fixture(calls=None, effects=None, **options):
    runtime = r.TemporalRuntime(
        providers=providers([] if calls is None else calls),
        tools=make_tools([] if effects is None else effects),
        team_strategies={"handoff": r.HandoffTeam()},
        enable_sessions=True,
        **options,
    )
    broken = team({**ROUTES, "input_schemas": {"billing": {"$ref": "#/$defs/missing"}}})
    return runtime, team(), broken


@pytest.mark.parametrize(
    "schema",
    [
        {"properties": {"case": {"$ref": "https://example.invalid/schema"}}},
        {"$defs": {"case": {"$ref": "#/$defs/missing"}}, "$ref": "#/$defs/case"},
        {"title": "Unusable as a Schema", "$ref": "#/title"},
    ],
    ids=["external", "missing-local", "not-a-schema"],
)
@pytest.mark.parametrize("nested", [False, True])
def test_local_refuses_unresolvable_handoff_schema_at_acceptance(tmp_path, schema, nested):
    calls, effects = [], []
    definition = team({**ROUTES, "input_schemas": {"billing": schema}})
    if nested:
        definition = r.TeamSpec("parent", {"nested": definition})
    engine = r.LocalEngine(
        r.SQLiteStore(tmp_path / "preflight.sqlite"),
        providers=providers(calls),
        tools=make_tools(effects),
        team_strategies={"handoff": r.HandoffTeam()},
    )
    try:
        with pytest.raises(ValidationError, match="Handoff input Schema.*billing.*reference"):
            engine.submit(definition, TASK, command_id="fresh")
        fixed = r.TeamSpec("parent", {"nested": team()}) if nested else team()
        receipt = engine.submit(fixed, TASK, command_id="fresh")
        assert engine.status(receipt.run_id).state == "queued"
        assert not calls and not effects
    finally:
        engine.close()


def test_temporal_fresh_submission_refuses_unresolvable_handoff_schema():
    from relf_agent.temporal_deployment_submissions import _fresh
    from relf_agent.temporal_state import validate_request
    from relf_agent.types import submission_request

    calls = []
    scope = {"workspace": "team", "principal": "fixture"}
    runtime = r.TemporalRuntime(
        providers=providers(calls),
        tools=make_tools([]),
        team_strategies={"handoff": r.HandoffTeam()},
    )
    definition = team({**ROUTES, "input_schemas": {"billing": {"$ref": "#/$defs/missing"}}})
    original = submission_request(definition, TASK, budget=32)
    # Original History validation must still accept the historical declaration.
    release = runtime.orchestration_release
    validate_request(original, release)
    with pytest.raises(ValidationError, match="Handoff input Schema.*billing.*reference"):
        _fresh(original, release, scope)
    _fresh(submission_request(team(), TASK, budget=32), release, scope)
    assert not calls


def test_fresh_validation_resolves_bundled_resources():
    from relf_agent.team_handoff import validate_handoff_schemas

    schema = {
        "$id": "https://example.invalid/root",
        "$defs": {"child": {"$id": "child", "$anchor": "case", "type": "string"}},
        "properties": {"case": {"$ref": "child#case"}},
    }
    definition = team({**ROUTES, "input_schemas": {"billing": schema}})
    validate_handoff_schemas(definition.to_dict())
    assert select({"intake": instruction("billing", CARRY)}, config=definition.strategy_config)


def test_local_handoff_invalid_input_ends_run_before_receiver_starts(tmp_path):
    async def run():
        calls, effects = [], []
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "invalid.sqlite"),
            providers={
                "intake": Provider("intake", calls, TASK),
                "billing": Provider("billing", calls),
            },
            tools=make_tools(effects, write=True),
            team_strategies={"handoff": r.HandoffTeam()},
        )
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(team()).submit(TASK, command_id="invalid")
            result = await handle.wait(wait_timeout=5, terminal_only=True)
            assert result.snapshot.state == "failed"
            assert calls == [("intake", TASK)] and effects == []
            details = await handle.diagnostics()
            assert [child["member"] for child in details.workflow["children"]] == ["intake"]
            assert details.budget["held"] == 0

    asyncio.run(run())


def test_failure_trace_locates_a_denied_nested_action_after_reconnect(tmp_path):
    async def run():
        path = tmp_path / "trace.sqlite"
        calls, effects = [], []
        tools = make_tools(effects, write=True)

        def runtime(scope=None):
            return r.Runtime(
                r.LocalEngine(
                    r.SQLiteStore(path),
                    providers=providers(calls),
                    tools=tools,
                    team_strategies={"handoff": r.HandoffTeam()},
                    **({"scope": scope} if scope else {}),
                ),
                owned=True,
            )

        root = r.TeamSpec("parent", {"nested": team()}, child_budget=20)
        async with runtime() as host:
            handle = await host.create_agent(root).submit(TASK, command_id="start")
            assert (await handle.wait(wait_timeout=5)).snapshot.state == "waiting_approval"
            assert not await handle.failure_trace()
            (approval,) = await handle.pending()
            owner_ref = r.RunRef.from_dict(approval["ref"])
            owner = await host.aattach(owner_ref)
            decision = await owner.approve(
                approval["action_id"], approval["digest"], command_id="deny", approved=False
            )
            assert (
                await handle.wait(wait_timeout=5, terminal_only=True)
            ).snapshot.state == "failed"
            ref = handle.ref
        async with runtime() as host:
            handle = await host.aattach(ref)
            trace = await handle.failure_trace()
            assert [item.code for item in trace] == [
                "child_run_failed",
                "child_run_failed",
                "approval_rejected",
            ]
            assert trace[0].ref == ref and trace[-1].ref == owner_ref
            assert trace[-1].path == tuple(item.ref.run_id for item in trace)
            assert [item.call_id for item in trace] == [None, "nested", "billing"]
            assert trace[-1].rejected_action_ids == (approval["action_id"],)
            assert not trace[0].rejected_action_ids
            owner = await host.aattach(trace[-1].ref)
            assert (
                await owner.approve(
                    approval["action_id"], approval["digest"], command_id="deny", approved=False
                )
                == decision
            )
            assert (
                calls
                == [
                    ("intake", {"task": TASK, "results": {}}),
                    ("billing", CARRY),
                ]
                and not effects
            )
        async with runtime(r.Scope("foreign", "other")) as host:
            with pytest.raises(AuthorizationDenied):
                await host.aattach(ref)

    asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.parametrize("configured", [False, True])
@pytest.mark.parametrize("max_steps", [None, 3, 2])
def test_local_handoff_then_reopens_at_the_original_approval(tmp_path, configured, max_steps):
    async def run():
        calls, effects = [], []
        path = tmp_path / "handoff.sqlite"
        registry = make_tools(effects, write=True)
        cycle = max_steps is not None

        def open_runtime():
            if configured:
                factories, declared, components = profile_parts(calls, registry, cycle=cycle)
                profile = r.RuntimeProfile("handoff", "1", declared, components)
                return r.Runtime.from_profile(profile, path, builder=r.RuntimeBuilder(factories))
            return r.Runtime(
                r.LocalEngine(
                    r.SQLiteStore(path),
                    providers=providers(calls, cycle=cycle),
                    tools=registry,
                    team_strategies={"handoff": r.HandoffTeam()},
                ),
                owned=True,
            )

        async with open_runtime() as host:
            handle = await host.create_agent(team(max_steps=max_steps)).submit(
                TASK, command_id="one"
            )
            waiting = await handle.wait(wait_timeout=5)
            assert waiting.snapshot.state == "waiting_approval", waiting
            (item,) = await handle.pending()
            ref = handle.ref
            assert calls == [("intake", TASK), ("billing", CARRY)] and effects == []
        async with open_runtime() as host:
            handle = await host.aattach(ref)
            assert await handle.pending() == [item]
            owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
            first = await owner.approve(item["action_id"], item["digest"], command_id="approve")
            assert first == await owner.approve(
                item["action_id"],
                item["digest"],
                command_id="approve",
            )
            done = await handle.wait(wait_timeout=5, terminal_only=True)
            assert done.snapshot.state == ("failed" if max_steps == 2 else "succeeded"), done
            if max_steps != 2:
                assert done.snapshot.result == {"paid": True}
            assert calls == [("intake", TASK), ("billing", CARRY), ("billing", CARRY)] + (
                [("intake", RETURN)] if max_steps == 3 else []
            )
            assert len(effects) == 1
            details = await handle.diagnostics()
            assert [child["member"] for child in details.workflow["children"]] == [
                "intake",
                "billing",
            ] + (["intake"] if max_steps == 3 else [])
            children = details.workflow["children"]
            assert len({child["run_id"] for child in children}) == len(children)
            assert details.budget["held"] == 0

    asyncio.run(run())
