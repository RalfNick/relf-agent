import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_dynamic_graph_state import definition, proposal
from .test_graph_shared_state import fixture, integration_graph, pause

START = {"messages": [{"id": "draft", "text": "open", "old": True}, {"id": "discard", "text": "x"}]}
LEFT = {"messages": [{"id": "draft", "text": "left"}, {"id": "note", "text": "note"}]}
RIGHT = {
    "messages": [
        {"id": "draft", "text": "final"},
        {"id": "discard", "$remove": True},
        {"id": "answer", "text": "answer"},
    ]
}
AFTER_LEFT = {"messages": [LEFT["messages"][0], START["messages"][1], LEFT["messages"][1]]}
FINAL = {"messages": [RIGHT["messages"][0], LEFT["messages"][1], RIGHT["messages"][2]]}


def keyed_state():
    return r.GraphState(
        initial=START,
        reducers={"messages": "merge_by_id"},
        schema={
            "type": "object",
            "required": ["messages"],
            "properties": {
                "messages": {
                    "type": "array",
                    "items": {"type": "object", "required": ["id", "text"]},
                }
            },
        },
    )


def test_keyed_projection_replaces_in_place_and_removes_explicitly():
    state = keyed_state()
    assert state.project([LEFT]) == AFTER_LEFT
    snapshot = state.project([LEFT, RIGHT, RIGHT])
    assert snapshot == FINAL
    snapshot["messages"][0]["text"] = "modified outside the projector"
    assert state.project([LEFT, RIGHT]) == FINAL
    assert state.project([]) == START
    assert state.project([LEFT, RIGHT, {"messages": [START["messages"][1]]}]) == {
        "messages": [*FINAL["messages"], START["messages"][1]]
    }
    assert r.GraphState(**state.to_dict()).project([RIGHT]) == {
        "messages": [RIGHT["messages"][0], RIGHT["messages"][2]]
    }


@pytest.mark.parametrize(
    "records",
    [
        {},
        ["entry"],
        [{"text": "missing ID"}],
        [{"id": 3}],
        [{"id": " "}],
        [{"id": "a" * 513}],
        [{"id": "duplicate"}, {"id": "duplicate", "$remove": True}],
        [{"id": "bad", "$remove": False}],
        [{"id": "bad", "$remove": 1}],
        [{"id": "bad", "$remove": True, "text": "extra field"}],
    ],
)
def test_keyed_projection_rejects_malformed_records(records):
    with pytest.raises(ValidationError, match="merge_by_id"):
        keyed_state().validate_patch({"messages": records})


def test_keyed_initial_state_cannot_contain_removals_and_schema_checks_surviving_records():
    with pytest.raises(ValidationError, match="merge_by_id"):
        r.GraphState(
            reducers={"messages": "merge_by_id"},
            initial={"messages": [{"id": "discard", "$remove": True}]},
        )
    with pytest.raises(ValidationError, match="Schema"):
        keyed_state().project([{"messages": [{"id": "draft"}]}])


class KeyedWriter:
    def __init__(self, name, mode, calls):
        self.name, self.mode, self.calls = name, mode, calls
        self.identity = {"kind": "keyed-state-fixture", "version": "1", "name": name, "mode": mode}

    async def complete(self, messages, tools):
        incoming = json.loads(next(m["content"] for m in messages if m["role"] == "user"))
        state = incoming["state"] if self.mode == "team" else incoming
        self.calls.append((self.name, state))
        if self.name == "join":
            return r.ModelResponse(state)
        approver = "right" if self.mode == "team" else "left"
        if self.name == approver and not any(m["role"] == "tool" for m in messages):
            return r.ModelResponse(tool_calls=[r.ToolCall("confirm", {}, "keyed-state")])
        patch = LEFT if self.name == "left" else RIGHT
        if self.mode == "team":
            return r.ModelResponse({"result": self.name, "state_update": patch})
        return r.ModelResponse(patch)


class KeyedPlanner:
    identity = {"kind": "keyed-state-planner", "version": "1"}

    async def plan(self, request, caller):
        assert request.constraints["graph_state"] == keyed_state().to_dict()
        return proposal(patched=True)


def scenario(mode, calls, effects):
    _, tools = fixture([], effects)
    if mode == "team":
        members = {
            name: r.AgentSpec(
                name,
                "Supply a keyed state update.",
                ("confirm",) if name == "right" else (),
                provider=name,
            )
            for name in ("left", "right")
        }
        workflow = r.TeamSpec(
            "keyed-state-team",
            members,
            strategy="sequential",
            state=keyed_state(),
            state_access={name: {"read": ["messages"], "write": ["messages"]} for name in members},
        )
        args = {"team_strategies": {"sequential": r.SequentialTeam()}}
    elif mode == "dynamic":
        workflow = definition()
        members = workflow.members
        args = {"planners": {"state-planner": KeyedPlanner()}}
    else:
        workflow = integration_graph()
        members = {node.id: node.agent for node in workflow.nodes}
        args = {}
    args.update(
        providers={name: KeyedWriter(name, mode, calls) for name in members},
        tools=tools,
    )
    return type(workflow).from_dict({**workflow.to_dict(), "state": keyed_state().to_dict()}), args


async def finish(host, handle, pending, mode, seconds):
    assert await handle.pending() == [pending]
    owner = await host.aattach(r.RunRef.from_dict(pending["ref"]))
    receipt = await owner.approve(pending["action_id"], pending["digest"], command_id="approve")
    assert receipt == await owner.approve(
        pending["action_id"], pending["digest"], command_id="approve"
    )
    expected = (
        {"result": "right", "state": FINAL}
        if mode == "team"
        else {"state": FINAL, "observed": FINAL}
    )
    snapshot = (await handle.wait(wait_timeout=seconds, terminal_only=True)).snapshot
    assert snapshot.state == "succeeded" and snapshot.result == expected, snapshot


def check_calls(mode, calls, effects):
    if mode == "team":
        assert calls == [("left", START), ("right", AFTER_LEFT), ("right", AFTER_LEFT)]
    else:
        assert calls.count(("right", START)) == calls.count(("join", FINAL)) == 1
    assert len(effects) == 1


@pytest.mark.parametrize("mode", ["static", "dynamic", "team"])
def test_local_keyed_state_resumes_after_store_reopen(tmp_path, mode):
    async def run():
        calls, effects = [], []
        workflow, args = scenario(mode, calls, effects)

        def host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "keyed.sqlite"), **args), owned=True
            )

        async with host() as runtime:
            handle = await runtime.create_agent(workflow).submit({}, command_id="start")
            pending = await pause(handle, 10)
            ref = handle.ref
            assert not effects
        async with host() as runtime:
            await finish(runtime, await runtime.aattach(ref), pending, mode, 10)
        check_calls(mode, calls, effects)

    asyncio.run(asyncio.wait_for(run(), 35))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("mode", ["static", "dynamic", "team"])
def test_temporal_keyed_state_resumes_after_worker_change(tmp_path, mode):
    async def run():
        from temporalio.client import Client

        calls, effects = [], []
        workflow, args = scenario(mode, calls, effects)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        execution = r.TemporalRuntime(**args)
        queue = "keyed-state-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("keyed-state", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(workflow).submit({}, command_id="start")
                    pending = await pause(handle, 20)
                    ref = handle.ref
                    if mode != "team":
                        async with asyncio.timeout(10):
                            while True:
                                info = await handle.diagnostics()
                                if any(
                                    c["member"] == "right" and c["settled"]
                                    for c in info.workflow["children"]
                                ):
                                    break
                                await asyncio.sleep(0.05)
                    assert not effects
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    await finish(host, handle, pending, mode, 20)
                    info = await handle.diagnostics()
                run_ids = [ref.run_id, *(c["run_id"] for c in info.workflow["children"])]
                assert len(run_ids) == (3 if mode == "team" else 4)
                for index, run_id in enumerate(run_ids):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{mode}-{index}-keyed-state.json").write_text(
                        history.to_json(), encoding="utf-8"
                    )
                    await r.replay_temporal_history(history, namespace=client.namespace)
            check_calls(mode, calls, effects)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 75))
