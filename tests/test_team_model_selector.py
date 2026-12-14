import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, ValidationError
from relf_agent.orchestration_types import TeamRequest

CONFIG = {"selector": "chooser", "descriptions": {"critic": "Review the draft"}}


def test_default_selector_instructions_pass_chat_json_mode_preflight():
    provider = r.OpenAIChatProvider("fixture", api_key="fixture-only", json_mode=True)
    selector = r.ModelSelectorTeam.selector_agent()
    provider.validate_request(
        [{"role": "system", "content": selector.instructions}, {"role": "user", "content": "task"}],
        [],
    )


def select(completed, turns, *, decision=None, config=CONFIG, limit=6):
    return r.ModelSelectorTeam().select(
        TeamRequest(
            "task",
            ["draft", "critic", "chooser"],
            {"chooser": decision},
            config,
            completed_calls=completed,
            turns=turns,
            max_steps=limit,
        )
    )


def test_selector_proposes_only_a_registered_business_member_and_uses_original_result():
    decision = {"id": "select-1", "member": "chooser"}
    draft = {"id": "turn-1", "member": "draft"}
    first = select([], []).calls[0]
    assert first["id"] == "select-1" and first["member"] == "chooser"
    assert [row["member"] for row in first["input"]["candidates"]] == ["draft", "critic"]
    assert not first["input"]["may_finish"]
    for name in ("chooser", "unknown"):
        with pytest.raises(AuthorizationDenied, match="candidate"):
            select([decision], [], decision={"kind": "select", "member": name})
    with pytest.raises(ValidationError, match="business result"):
        select([decision], [], decision={"kind": "finish"})
    assert select([decision], [], decision={"kind": "select", "member": "draft"}).calls == [
        {"id": "turn-1", "member": "draft", "input": {"task": "task", "turns": []}}
    ]
    turns = [{**draft, "result": {"accepted": True}}]
    second = select([decision, draft], turns).calls[0]
    assert second["input"]["candidates"] == [
        {"member": "critic", "description": "Review the draft"}
    ]
    assert second["input"]["may_finish"] and second["input"]["turns"] == turns
    seen = [decision, draft, {"id": "select-2", "member": "chooser"}]
    with pytest.raises(AuthorizationDenied):
        select(seen, turns, decision={"kind": "select", "member": "draft"})
    repeated = select(
        seen,
        turns,
        config={**CONFIG, "allow_repeat": True},
        decision={"kind": "select", "member": "draft"},
    )
    assert repeated.calls[0]["member"] == "draft"
    for outcome in (
        select(seen, turns, decision={"kind": "finish"}),
        select([decision, draft], turns, limit=2),
    ):
        assert outcome.done and outcome.result == {"accepted": True}


def team(**overrides):
    options = {
        "strategy": "model-selector",
        "strategy_config": CONFIG,
        "max_steps": 6,
        "turn_history": 1,
        "child_budget": 4,
        **overrides,
    }
    return r.TeamSpec(
        "selected",
        {
            "draft": r.AgentSpec("draft", "Write", provider="draft"),
            "critic": r.AgentSpec("critic", "Review", ("proof",), provider="critic"),
            "chooser": r.ModelSelectorTeam.selector_agent(provider="chooser"),
        },
        **options,
    )


@pytest.mark.parametrize(
    "options",
    [
        {"turn_history": None},
        {"max_steps": 5},
        {"strategy_config": {"selector": "critic"}},
        {"strategy_config": {"selector": "missing"}},
    ],
)
def test_invalid_selector_declaration_is_refused_before_any_run(options):
    with pytest.raises(ValidationError, match="[Ss]elector"):
        team(**options)


class Provider:
    def __init__(self, member, journal, *, outside=False):
        self.member, self.journal = member, journal
        self.outside = outside
        self.identity = {"kind": "selector-fixture", "version": "1", "member": member}

    async def complete(self, messages, tools):
        request = json.loads(
            next(message["content"] for message in messages if message["role"] == "user")
        )
        results = [turn["result"] for turn in request["turns"]]
        self.journal.append((self.member, results))
        if self.member == "chooser":
            assert not tools
            candidates = [candidate["member"] for candidate in request["candidates"]]
            if not results:
                assert candidates == ["draft", "critic"]
                return r.ModelResponse(
                    output={"kind": "select", "member": "outside" if self.outside else "draft"}
                )
            if results == ["drafted"]:
                assert candidates == ["critic"]
                return r.ModelResponse(output={"kind": "select", "member": "critic"})
            assert results == ["checked"]
            return r.ModelResponse(output={"kind": "finish"})
        assert set(request) == {"task", "turns"}
        if self.member == "draft":
            return r.ModelResponse(output="drafted")
        assert results == ["drafted"]
        if any(m["role"] == "tool" for m in messages):
            return r.ModelResponse(output="checked")
        return r.ModelResponse(tool_calls=(r.ToolCall("proof", {}, "proof-id"),))


EXPECTED = [("chooser", []), ("draft", []), ("chooser", ["drafted"]), ("critic", ["drafted"])]


def fixtures(journal, effects, *, outside=False):
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True, context_parameter="context")
    async def proof(*, context):
        effects.append(context.effect_key)
        return "proof"

    registry = r.ComponentRegistry()
    registry.register(
        "provider",
        "selector-test",
        lambda config, _: Provider(config["member"], journal, outside=outside),
    )
    registry.register("tools", "selector-test", lambda config, _: tools)
    providers = {
        name: {"adapter": "selector-test", "config": {"member": name}}
        for name in ("draft", "critic", "chooser")
    }
    return (
        registry,
        providers,
        {"tools": {"adapter": "selector-test"}, "team_strategies": {"adapter": "model-selector"}},
    )


async def pending(runtime, journal, effects):
    handle = await runtime.create_agent(team()).submit("task", command_id="start", budget=24)
    wait = await handle.wait(wait_timeout=25)
    assert wait.snapshot.state == "waiting_approval", wait
    assert journal == EXPECTED and not effects
    [approval] = await handle.pending()
    return handle.ref, approval


async def resume(runtime, ref, approval, journal, effects):
    handle = await runtime.aattach(ref)
    assert await handle.pending() == [approval]
    owner = await runtime.aattach(r.RunRef.from_dict(approval["ref"]))
    args = (approval["action_id"], approval["digest"])
    receipt = await owner.approve(*args, command_id="approve")
    assert await owner.approve(*args, command_id="approve") == receipt
    done = await handle.wait(wait_timeout=25, terminal_only=True)
    assert (done.snapshot.state, done.snapshot.result) == ("succeeded", "checked"), done
    assert journal == EXPECTED + [("critic", ["drafted"]), ("chooser", ["checked"])]
    assert len(effects) == 1
    children = (await handle.diagnostics()).workflow["children"]
    assert [child["member"] for child in children] == [
        "chooser",
        "draft",
        "chooser",
        "critic",
        "chooser",
    ]
    assert len({child["run_id"] for child in children}) == 5
    return children


def test_local_selector_reopens_without_repeating_original_model_selection(tmp_path):
    async def run():
        journal, effects = [], []
        factories, providers, components = fixtures(journal, effects)
        builder = r.RuntimeBuilder(factories, base_dir=tmp_path)
        profile = r.RuntimeProfile("selector", "1", providers, components)
        db = tmp_path / "runs.sqlite"
        async with r.Runtime.from_profile(profile, db, builder=builder) as runtime:
            ref, approval = await pending(runtime, journal, effects)
        async with r.Runtime.from_profile(profile, db, builder=builder) as runtime:
            await resume(runtime, ref, approval, journal, effects)

    asyncio.run(asyncio.wait_for(run(), timeout=60))


def test_outside_model_choice_cannot_launch_a_business_child(tmp_path):
    async def run():
        journal, effects = [], []
        factories, providers, components = fixtures(journal, effects, outside=True)
        builder = r.RuntimeBuilder(factories, base_dir=tmp_path)
        profile = r.RuntimeProfile("invalid-selector-output", "1", providers, components)
        async with r.Runtime.from_profile(
            profile, tmp_path / "runs.sqlite", builder=builder
        ) as runtime:
            handle = await runtime.create_agent(team()).submit("task", command_id="invalid")
            done = await handle.wait(wait_timeout=20, terminal_only=True)
            assert done.snapshot.state == "failed", done
            assert journal == [("chooser", [])] and not effects
            children = (await handle.diagnostics()).workflow["children"]
            assert [child["member"] for child in children] == ["chooser"]

    asyncio.run(asyncio.wait_for(run(), timeout=30))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_selector_replaces_worker_and_replays_original_choices(tmp_path):
    from temporalio.client import Client

    from relf_agent.temporal import replay_temporal_history

    async def run():
        journal, effects = [], []
        factories, providers, components = fixtures(journal, effects)
        builder = r.TemporalRuntimeBuilder(factories, base_dir=tmp_path)
        profile = r.TemporalProfile("selector", "1", providers, components)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "selector-" + uuid.uuid4().hex
        scope = r.Scope("selection", queue)
        original = None
        for first in (True, False):
            assembly = await builder.abuild(profile, scope=scope)
            try:
                if first:
                    original = assembly.release
                else:
                    assert original == assembly.release
                await assembly.start_worker(client, task_queue=queue)
                engine = assembly.create_engine(client, task_queue=queue, activity_timeout=10)
                async with r.Runtime.from_temporal(engine) as runtime:
                    if first:
                        ref, approval = await pending(runtime, journal, effects)
                    else:
                        children = await resume(runtime, ref, approval, journal, effects)
                        for run_id in [ref.run_id, *(child["run_id"] for child in children)]:
                            history = await client.get_workflow_handle(run_id).fetch_history()
                            await replay_temporal_history(history, namespace=client.namespace)
            finally:
                await assembly.aclose()

    asyncio.run(asyncio.wait_for(run(), timeout=85))
