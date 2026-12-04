import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.orchestration_types import TeamRequest


def select(history, *, limit=4, finish_members=()):
    return r.RoundRobinTeam().select(
        TeamRequest(
            "task",
            ["writer", "reviewer"],
            {turn["member"]: turn["result"] for turn in history},
            {"finish_members": list(finish_members)},
            completed_calls=[{key: turn[key] for key in ("id", "member")} for turn in history],
            turns=history[-2:],
            max_steps=limit,
        )
    )


def test_turn_window_keeps_distinct_outputs_and_the_original_dispatch_order():
    history = []
    for ordinal, member, output in [
        (1, "writer", "draft"),
        (2, "reviewer", "notes"),
        (3, "writer", "revision"),
    ]:
        assert select(history).calls == [
            {
                "id": f"turn-{ordinal}",
                "member": member,
                "input": {"task": "task", "turns": history[-2:]},
            }
        ]
        history.append({"id": f"turn-{ordinal}", "member": member, "result": output})
    assert select(history).calls[0] == {
        "id": "turn-4",
        "member": "reviewer",
        "input": {"task": "task", "turns": history[-2:]},
    }
    history.append({"id": "turn-4", "member": "reviewer", "result": None})
    done = select(history)
    assert done.done and done.result is None


def test_only_configured_member_can_finish_and_its_envelope_is_not_shared():
    fake_finish = {"kind": "finish", "result": "not authorized to stop"}
    history = [{"id": "turn-1", "member": "writer", "result": fake_finish}]
    assert select(history, finish_members=["reviewer"]).calls[0]["member"] == "reviewer"
    history.append(
        {"id": "turn-2", "member": "reviewer", "result": {"kind": "continue", "result": "revise"}}
    )
    turns = select(history, finish_members=["reviewer"]).calls[0]["input"]["turns"]
    assert [turn["result"] for turn in turns] == [fake_finish, "revise"]
    history[-1]["result"] = {"kind": "finish", "result": "accepted"}
    done = select(history, finish_members=["reviewer"])
    assert done.done and done.result == "accepted"
    history[-1]["result"]["target"] = "outside"
    with pytest.raises(ValidationError, match="directive"):
        select(history, finish_members=["reviewer"])


def test_turn_history_is_opt_in_and_uses_a_bounded_business_result_view():
    from relf_agent.team_state import recent_turns

    members = {"writer": r.AgentSpec("write", "Write")}
    assert "turn_history" not in r.TeamSpec("plain", members).to_dict()
    with pytest.raises(ValidationError, match="max_steps"):
        r.TeamSpec("invalid", members, turn_history=2)
    configured = r.TeamSpec(
        "rounds",
        members,
        max_steps=3,
        turn_history=2,
        state=r.GraphState(initial={"private": []}, reducers={"private": "append"}),
        state_access={"writer": {"write": ["private"]}},
    ).to_dict()
    assert r.TeamSpec.from_dict(configured).to_dict() == configured
    calls = [
        ("turn-1", "writer", {"result": "x" * 32768, "state_update": {}}),
        ("turn-2", "writer", {"result": "short", "state_update": {"private": ["internal"]}}),
    ]
    assert recent_turns(configured, calls) == [
        {"id": "turn-2", "member": "writer", "result": "short"}
    ]
    with pytest.raises(ValidationError, match="bytes"):
        recent_turns(configured, calls[:1])


def team():
    return r.TeamSpec(
        "rounds",
        {
            "writer": r.AgentSpec("write", "Write", provider="writer"),
            "reviewer": r.AgentSpec(
                "review",
                "Review",
                tools=("review",),
                provider="reviewer",
                output_schema=r.RoundRobinTeam.output_schema(),
            ),
        },
        strategy="round-robin",
        strategy_config={"finish_members": ["reviewer"]},
        max_steps=5,
        turn_history=3,
        child_budget=4,
    )


def components(model_calls, effects):
    class Provider:
        def __init__(self, member):
            self.member = member
            self.identity = {"kind": "round-robin-fixture", "version": "1", "member": member}

        async def complete(self, messages, tools):
            incoming = json.loads(
                next(message["content"] for message in messages if message["role"] == "user")
            )
            turns = [turn["result"] for turn in incoming["turns"]]
            model_calls.append((self.member, turns))
            if self.member == "writer":
                return r.ModelResponse(output="revision" if turns else "draft")
            if turns == ["draft"]:
                if not any(message["role"] == "tool" for message in messages):
                    return r.ModelResponse(tool_calls=(r.ToolCall("review", {}, "initial-review"),))
                return r.ModelResponse(output={"kind": "continue", "result": "notes"})
            assert turns == ["draft", "notes", "revision"]
            return r.ModelResponse(output={"kind": "finish", "result": "accepted"})

    registry = r.ComponentRegistry()
    registry.register("provider", "round-fixture", lambda c, _: Provider(c["member"]))
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True, context_parameter="context")
    async def review(*, context):
        effects.append(context.effect_key)
        return {"checked": True}

    registry.register("tools", "round-fixture", lambda c, _: tools)
    providers = {
        name: {"adapter": "round-fixture", "config": {"member": name}}
        for name in ("writer", "reviewer")
    }
    declarations = {
        "tools": {"adapter": "round-fixture"},
        "team_strategies": {"adapter": "round-robin"},
    }
    return registry, providers, declarations


async def complete_review(handle, runtime, opening):
    assert await handle.pending() == [opening]
    owner = await runtime.aattach(r.RunRef.from_dict(opening["ref"]))
    control = (opening["action_id"], opening["digest"])
    receipt = await owner.approve(*control, command_id="approve")
    assert await owner.approve(*control, command_id="approve") == receipt
    done = await handle.wait(wait_timeout=20, terminal_only=True)
    assert (done.snapshot.state, done.snapshot.result) == ("succeeded", "accepted"), done
    record = await handle.diagnostics()
    children = record.workflow["children"]
    assert [child["member"] for child in children] == ["writer", "reviewer", "writer", "reviewer"]
    assert len({child["run_id"] for child in children}) == 4
    if "held" in record.budget:
        assert record.budget["held"] == 0
    else:
        assert record.budget["reserved"] == record.budget["unknown"] == 0
    return children


def check_observations(calls, effects):
    assert calls == [
        ("writer", []),
        ("reviewer", ["draft"]),
        ("reviewer", ["draft"]),
        ("writer", ["draft", "notes"]),
        ("reviewer", ["draft", "notes", "revision"]),
    ]
    assert len(effects) == 1


async def resume_review(handle, runtime, opening, calls, effects, *, cancel):
    if not cancel:
        children = await complete_review(handle, runtime, opening)
        check_observations(calls, effects)
        return children
    assert await handle.pending() == [opening]
    await handle.cancel(command_id="stop")
    done = await handle.wait(wait_timeout=20, terminal_only=True)
    assert done.snapshot.state == "cancelled", done
    assert calls == [("writer", []), ("reviewer", ["draft"])] and not effects
    children = (await handle.diagnostics()).workflow["children"]
    assert [child["member"] for child in children] == ["writer", "reviewer"]
    return children


@pytest.mark.parametrize("cancel", [False, True])
def test_local_round_robin_uses_original_approval_and_results_after_store_reopen(tmp_path, cancel):
    async def run():
        calls, effects = [], []
        registry, providers, declarations = components(calls, effects)
        profile = r.RuntimeProfile("round-robin", "1", providers, declarations)
        builder = r.RuntimeBuilder(registry, base_dir=tmp_path)
        database = tmp_path / "rounds.sqlite"
        async with r.Runtime.from_profile(profile, database, builder=builder) as runtime:
            handle = await runtime.create_agent(team()).submit("task", command_id="root", budget=25)
            wait = await handle.wait(wait_timeout=20)
            assert wait.snapshot.state == "waiting_approval" and not effects
            [opening] = await handle.pending()
            ref = handle.ref
        async with r.Runtime.from_profile(profile, database, builder=builder) as runtime:
            handle = await runtime.aattach(ref)
            await resume_review(handle, runtime, opening, calls, effects, cancel=cancel)

    asyncio.run(asyncio.wait_for(run(), timeout=60))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("cancel", [False, True])
def test_temporal_round_robin_preserves_order_and_approval_after_worker_replacement(
    tmp_path, cancel
):
    from temporalio.client import Client

    from relf_agent.temporal import replay_temporal_history

    async def run():
        calls, effects = [], []
        registry, providers, declarations = components(calls, effects)
        profile = r.TemporalProfile("round-robin", "1", providers, declarations)
        builder = r.TemporalRuntimeBuilder(registry, base_dir=tmp_path)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "round-robin-" + uuid.uuid4().hex
        scope = r.Scope("team-test", queue)
        first = await builder.abuild(profile, scope=scope)
        try:
            release = first.release
            await first.start_worker(client, task_queue=queue)
            engine = first.create_engine(client, task_queue=queue, activity_timeout=10)
            async with r.Runtime.from_temporal(engine) as runtime:
                handle = await runtime.create_agent(team()).submit(
                    "task", command_id="root", budget=25
                )
                wait = await handle.wait(wait_timeout=20)
                assert wait.snapshot.state == "waiting_approval" and not effects, wait
                [opening] = await handle.pending()
                ref = handle.ref
        finally:
            await first.aclose()

        second = await builder.abuild(profile, scope=scope)
        try:
            assert second.release == release
            await second.start_worker(client, task_queue=queue)
            engine = second.create_engine(client, task_queue=queue, activity_timeout=10)
            async with r.Runtime.from_temporal(engine) as runtime:
                handle = await runtime.aattach(ref)
                children = await resume_review(
                    handle, runtime, opening, calls, effects, cancel=cancel
                )
                for run_id in [ref.run_id, *(child["run_id"] for child in children)]:
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    await replay_temporal_history(history, namespace=client.namespace)
        finally:
            await second.aclose()

    asyncio.run(asyncio.wait_for(run(), timeout=75))
