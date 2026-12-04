import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_graph_shared_state import fixture, pause

TASK = {"case": "A"}
FORWARD = {"case": "A", "step": "billing"}
RETURN = {"case": "A", "step": "close"}


def state():
    return r.GraphState(
        initial={"notes": ["open"], "total": 0},
        reducers={"notes": "append", "total": "sum"},
        schema={"type": "object", "required": ["notes", "total"]},
    )


def spec(access=None):
    if access is None:
        access = {
            "intake": {"read": ["notes"], "write": ["notes"]},
            "billing": {"read": ["total"], "write": ["total"]},
        }
    return r.TeamSpec(
        "account-case",
        {
            "intake": r.AgentSpec(
                "intake",
                "Route the case.",
                provider="intake",
                output_schema=r.HandoffTeam.output_schema("billing", writes_state=True),
            ),
            "billing": r.AgentSpec(
                "billing",
                "Verify billing.",
                ("confirm",),
                provider="billing",
                output_schema=r.HandoffTeam.output_schema("intake", writes_state=True),
            ),
        },
        strategy="handoff",
        strategy_config={
            "entry": "intake",
            "routes": {"intake": ["billing"], "billing": ["intake"]},
        },
        max_steps=3,
        state=state(),
        state_access=access,
    )


class Member:
    def __init__(self, name, calls, *, invalid=False):
        self.name, self.calls, self.invalid = name, calls, invalid
        self.identity = {
            "kind": "team-state-member",
            "version": "1",
            "name": name,
            "invalid": invalid,
        }

    async def complete(self, messages, tools):
        incoming = json.loads(next(m["content"] for m in messages if m["role"] == "user"))
        self.calls.append((self.name, incoming))
        if self.name == "billing":
            if not any(m["role"] == "tool" for m in messages):
                return r.ModelResponse(tool_calls=[r.ToolCall("confirm", {}, "billing-state")])
            return r.ModelResponse(
                {
                    "result": {"kind": "handoff", "target": "intake", "input": RETURN},
                    "state_update": {"total": 5},
                }
            )
        if incoming["input"] == RETURN:
            return r.ModelResponse(
                {
                    "result": {"kind": "finish", "result": {"closed": True}},
                    "state_update": {"notes": ["closed"]},
                }
            )
        return r.ModelResponse(
            {
                "result": {"kind": "handoff", "target": "billing", "input": FORWARD},
                "state_update": {"total": 1} if self.invalid else {"notes": ["sent"]},
            }
        )


def components(calls, effects, *, invalid=False):
    _, tools = fixture([], effects)
    providers = {name: Member(name, calls, invalid=invalid) for name in ("intake", "billing")}
    return {"providers": providers, "tools": tools, "team_strategies": {"handoff": r.HandoffTeam()}}


async def finish(host, handle, item, seconds):
    assert await handle.pending() == [item]
    owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
    approval = await owner.approve(item["action_id"], item["digest"], command_id="approve-state")
    assert approval == await owner.approve(
        item["action_id"], item["digest"], command_id="approve-state"
    )
    done = (await handle.wait(wait_timeout=seconds, terminal_only=True)).snapshot
    assert done.state == "succeeded" and done.result == {
        "result": {"closed": True},
        "state": {"notes": ["open", "sent", "closed"], "total": 5},
    }, done


def check_inputs(calls, effects):
    assert calls == [
        ("intake", {"input": TASK, "state": {"notes": ["open"]}}),
        ("billing", {"input": FORWARD, "state": {"total": 0}}),
        ("billing", {"input": FORWARD, "state": {"total": 0}}),
        ("intake", {"input": RETURN, "state": {"notes": ["open", "sent"]}}),
    ]
    assert len(effects) == 1


def test_team_state_access_and_output_schema_round_trip():
    wire = spec().to_dict()
    assert r.TeamSpec.from_dict(wire).to_dict() == wire
    with pytest.raises(ValidationError, match="registered member"):
        spec({"unknown": {"read": ["notes"]}})
    with pytest.raises(ValidationError, match="state field"):
        spec({"intake": {"write": ["unknown"]}})


def test_local_team_state_resumes_original_handoff_with_scoped_views(tmp_path):
    async def run():
        calls, effects = [], []
        args = components(calls, effects)

        def host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "team.sqlite"), **args), owned=True
            )

        async with host() as runtime:
            handle = await runtime.create_agent(spec()).submit(TASK, command_id="first")
            item = await pause(handle, 10)
            ref = handle.ref
            assert effects == []
        async with host() as runtime:
            handle = await runtime.aattach(ref)
            await finish(runtime, handle, item, 10)
        check_inputs(calls, effects)

    asyncio.run(asyncio.wait_for(run(), 30))


def test_local_team_rejects_unauthorized_write_before_next_handoff(tmp_path):
    async def run():
        calls, effects = [], []
        args = components(calls, effects, invalid=True)
        engine = r.LocalEngine(r.SQLiteStore(tmp_path / "bad.sqlite"), **args)
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(spec()).submit(TASK, command_id="bad")
            result = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert result.state == "failed", result
            assert [name for name, _ in calls] == ["intake"] and not effects
            assert (await handle.diagnostics()).budget["held"] == 0

    asyncio.run(asyncio.wait_for(run(), 20))


def test_local_supervisor_reads_settled_parallel_updates(tmp_path):
    class Provider:
        def __init__(self, name, seen):
            self.name, self.seen = name, seen
            self.identity = {"kind": "parallel-team-fixture", "version": "1", "name": name}

        async def complete(self, messages, tools):
            value = json.loads(next(m["content"] for m in messages if m["role"] == "user"))
            self.seen.append((self.name, value))
            if self.name == "review":
                return r.ModelResponse(value["state"])
            if self.name == "left" and not any(m["role"] == "tool" for m in messages):
                return r.ModelResponse(tool_calls=[r.ToolCall("confirm", {}, "parallel-state")])
            return r.ModelResponse({"result": self.name, "state_update": {"notes": [self.name]}})

    async def run():
        seen, effects = [], []
        _, tools = fixture([], effects)
        members = ("left", "right", "review")
        team = r.TeamSpec(
            "parallel-team",
            {
                name: r.AgentSpec(
                    name, "Process case.", ("confirm",) if name == "left" else (), provider=name
                )
                for name in members
            },
            strategy="supervisor",
            strategy_config={"supervisor": "review"},
            max_concurrency=2,
            state=state(),
            state_access={
                "left": {"read": ["notes"], "write": ["notes"]},
                "right": {"read": ["notes"], "write": ["notes"]},
                "review": {"read": ["notes"]},
            },
        )
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "parallel.sqlite"),
            providers={name: Provider(name, seen) for name in members},
            tools=tools,
        )
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(team).submit(TASK, command_id="parallel")
            item = await pause(handle, 10)
            assert ("right", {"input": TASK, "state": {"notes": ["open"]}}) in seen
            assert all(name != "review" for name, _ in seen)
            owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
            await owner.approve(item["action_id"], item["digest"], command_id="parallel-approval")
            done = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
            merged = {"notes": ["open", "left", "right"]}
            assert done.state == "succeeded" and done.result == {
                "result": merged,
                "state": {**merged, "total": 0},
            }, done
            assert seen[-1] == (
                "review",
                {
                    "input": {"task": TASK, "results": {"left": "left", "right": "right"}},
                    "state": merged,
                },
            )
            assert len(effects) == 1

    asyncio.run(asyncio.wait_for(run(), 30))


def test_temporal_parent_projects_parallel_writes_in_dispatch_order():
    from .test_temporal_composites import observation
    from .test_temporal_composites import state as parent_state

    team = r.TeamSpec(
        "parallel-state",
        {name: r.AgentSpec(name, "Write notes.") for name in ("left", "right")},
        max_concurrency=2,
        state=state(),
        state_access={name: {"read": ["notes"], "write": ["notes"]} for name in ("left", "right")},
    )
    parent = parent_state(team)
    parent.accept_selection(
        r.TeamSelection(
            [
                r.ChildCall("left", "left", 1),
                r.ChildCall("right", "right", 2),
            ]
        ).to_dict()
    )
    left, right = parent.next_calls()
    assert left["input"] == {"input": 1, "state": {"notes": ["open"]}}
    assert right["input"] == {"input": 2, "state": {"notes": ["open"]}}
    for call in (right, left):
        parent.mark_started(call["run_id"])
        member = call["member"]
        parent.observe(
            call["run_id"],
            observation(
                parent,
                call,
                result={"result": member, "state_update": {"notes": [member]}},
            ),
        )
    original = {"notes": ["open", "left", "right"], "total": 0}
    assert parent.team_projection() == (original, {"left": "left", "right": "right"})
    parent.observe(
        left["run_id"],
        observation(
            parent,
            left,
            revision=2,
            result={"result": "late", "state_update": {"notes": ["late"]}},
        ),
    )
    assert parent.team_projection() == (original, {"left": "left", "right": "right"})


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("invalid", [False, True])
def test_actual_temporal_team_state_is_scoped_and_replayable(invalid):
    async def run():
        from temporalio.client import Client

        calls, effects = [], []
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        execution = r.TemporalRuntime(**components(calls, effects, invalid=invalid))
        queue = "team-state-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("team-state", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(spec()).submit(TASK, command_id="first")
                    if invalid:
                        result = (await handle.wait(wait_timeout=20, terminal_only=True)).snapshot
                        assert result.state == "failed", result
                        assert [name for name, _ in calls] == ["intake"] and not effects
                        info = await handle.diagnostics()
                        assert info.budget["reserved"] == info.budget["unknown"] == 0
                        history = await client.get_workflow_handle(
                            handle.ref.run_id
                        ).fetch_history()
                        await r.replay_temporal_history(history, namespace=client.namespace)
                        return
                    item = await pause(handle, 20)
                    ref = handle.ref
                    assert effects == []
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    await finish(host, handle, item, 20)
                    info = await handle.diagnostics()
                for run_id in [ref.run_id, *(c["run_id"] for c in info.workflow["children"])]:
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    await r.replay_temporal_history(history, namespace=client.namespace)
            check_inputs(calls, effects)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 70))
