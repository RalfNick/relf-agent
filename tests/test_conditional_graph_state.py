"""Versioned conditional state reduction across both execution authorities."""

import asyncio
import json
import os

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_dynamic_graph_state import definition, proposal
from .test_graph_shared_state import fixture, integration_graph
from .workflow_state_recovery_fixture import local_recovery, temporal_recovery

START = {"best": {"score": 0, "source": "initial"}}
LEFT = {"best": {"score": 9, "source": "left"}}
RIGHT = {"best": {"score": 4, "source": "right"}}
TIE = {"best": {"score": 9, "source": "right"}}


def candidate_part(side, *path):
    return r.ValueRef(path=(side, *path))


def better_candidate():
    return r.ConditionalReducer(
        when=r.BranchComparison(
            candidate_part("incoming", "score"), "gt", candidate_part("current", "score")
        ),
        then=candidate_part("incoming"),
    )


def conditional_state():
    return r.GraphState(reducers={"best": better_candidate()}, initial=START)


def test_conditional_reducer_selects_best_and_preserves_ties_across_round_trip():
    state = conditional_state()
    wire = state.to_dict()
    assert wire["reducers"]["best"]["kind"] == "conditional"
    assert wire["reducers"]["best"]["version"] == 1
    restored = r.GraphState(**json.loads(json.dumps(wire)))
    assert restored.to_dict() == wire
    assert state.project([LEFT, RIGHT, TIE]) == LEFT
    assert state.project([RIGHT, LEFT]) == LEFT
    assert state.project([]) == START
    result = restored.project([LEFT, RIGHT])
    result["best"]["score"] = -1
    assert restored.project([LEFT, RIGHT]) == LEFT
    assert state.project([LEFT, RIGHT]) == LEFT


def test_conditional_reducer_accepts_compound_rules_and_both_explicit_branches():
    reducer = r.ConditionalReducer(
        when=r.BranchGroup(
            "all",
            [
                r.BranchCondition(candidate_part("incoming", "eligible"), True),
                r.BranchMembership(candidate_part("incoming", "region"), ["EU", "APAC"]),
            ],
        ),
        then=candidate_part("incoming", "choice"),
        otherwise=r.Literal("unavailable"),
    )
    state = r.GraphState({"selection": reducer}, {"selection": "pending"})
    assert state.project([{"selection": {"eligible": True, "region": "EU", "choice": "A"}}]) == {
        "selection": "A"
    }
    assert state.project([{"selection": {"eligible": False}}]) == {"selection": "unavailable"}


@pytest.mark.parametrize(
    "outside",
    [
        r.ValueRef("sibling"),
        r.ValueRef("$state", ("secret",)),
        r.ValueRef(),
        r.ValueRef(path=("secret",)),
    ],
)
def test_conditional_reducer_can_use_only_current_and_incoming(outside):
    eligible = r.BranchCondition(candidate_part("incoming"), True)
    with pytest.raises(ValidationError, match="current.*incoming"):
        r.ConditionalReducer(when=r.BranchCondition(outside, True), then=r.Literal(True))
    with pytest.raises(ValidationError, match="current.*incoming"):
        r.ConditionalReducer(when=eligible, then=outside)
    with pytest.raises(ValidationError, match="current.*incoming"):
        r.ConditionalReducer(when=eligible, then=r.Literal(True), otherwise=outside)


def test_conditional_reducer_rejects_missing_initial_and_unsupported_wire():
    rule = better_candidate()
    with pytest.raises(ValidationError, match="initial"):
        r.GraphState({"best": rule})
    for change in ({"version": 2}, {"version": True}, {"kind": "python"}, {"unexpected": 1}):
        with pytest.raises(ValidationError, match="[Rr]educer"):
            r.GraphState({"best": {**rule.to_dict(), **change}}, START)
    with pytest.raises(ValidationError, match="[Rr]educer"):
        r.GraphState({"best": lambda current, incoming: incoming}, START)


def test_conditional_reducer_validates_observed_state_and_input():
    bounded = r.GraphState(
        {"best": better_candidate()},
        START,
        schema={
            "type": "object",
            "properties": {
                "best": {"type": "object", "required": ["score", "source"]},
            },
        },
    )
    with pytest.raises(ValidationError, match="Schema"):
        bounded.project([{"best": {"score": 10}}])
    with pytest.raises(ValidationError, match="reference"):
        bounded.project([{"best": {"source": "no score"}}])
    with pytest.raises(ValidationError):
        bounded.project([{"best": {"score": float("nan")}}])
    with pytest.raises(ValidationError, match="1 MiB"):
        bounded.project([{"best": {"score": 3, "source": "é" * 524_288}}])
    with pytest.raises(ValidationError, match="UTF-8"):
        bounded.project([{"best": {"score": 3, "source": "\ud800"}}])
    with pytest.raises(ValidationError, match="UTF-8"):
        r.ConditionalReducer(
            when=r.BranchCondition(candidate_part("incoming"), True), then=r.Literal("\ud800")
        )


class CandidateProvider:
    def __init__(self, name, mode):
        self.name, self.mode = name, mode
        self.identity = {"kind": "conditional-state-provider", "version": "1", "name": name}

    async def complete(self, messages, tools):
        original = json.loads(next(msg["content"] for msg in messages if msg["role"] == "user"))
        if self.name == "join":
            return r.ModelResponse(original)
        approver = "right" if self.mode == "team" else "left"
        if self.name == approver and not any(msg["role"] == "tool" for msg in messages):
            return r.ModelResponse(tool_calls=[r.ToolCall("confirm", {}, "confirm-candidate")])
        patch = LEFT if self.name == "left" else TIE
        if self.mode == "team":
            assert original["state"] == (START if self.name == "left" else LEFT)
            return r.ModelResponse({"result": self.name, "state_update": patch})
        assert original == START
        return r.ModelResponse(patch)


class CandidatePlanner:
    identity = {"kind": "conditional-state-planner", "version": "1"}

    async def plan(self, request, caller):
        assert request.constraints["graph_state"] == conditional_state().to_dict()
        return proposal(patched=True)


def scenario(mode, effects):
    _, tools = fixture([], effects)
    graph = integration_graph()
    members = {node.id: node.agent for node in graph.nodes}
    state = conditional_state().to_dict()
    components = {"tools": tools}
    if mode == "dynamic":
        dynamic = definition().to_dict()
        spec = r.DynamicWorkflowSpec.from_dict({**dynamic, "state": state})
        components["planners"] = {"state-planner": CandidatePlanner()}
    elif mode == "team":
        members = {
            name: r.AgentSpec(
                name, "Provide a candidate.", ("confirm",) if name == "right" else (), provider=name
            )
            for name in ("left", "right")
        }
        spec = r.TeamSpec(
            "candidate-team",
            members,
            state=conditional_state(),
            state_access={name: {"read": ["best"], "write": ["best"]} for name in members},
        )
        components["team_strategies"] = {"sequential": r.SequentialTeam()}
    else:
        spec = r.GraphWorkflowSpec.from_dict({**graph.to_dict(), "state": state})
    components["providers"] = {name: CandidateProvider(name, mode) for name in members}
    return spec, components


async def finish(host, handle, pending, mode, *, seconds):
    assert await handle.pending() == [pending]
    owned = await host.aattach(r.RunRef.from_dict(pending["ref"]))
    args = pending["action_id"], pending["digest"]
    receipt = await owned.approve(*args, command_id="approve-original")
    assert await owned.approve(*args, command_id="approve-original") == receipt
    result = (await handle.wait(wait_timeout=seconds, terminal_only=True)).snapshot
    assert result.state == "succeeded", result
    if mode == "team":
        assert result.result == {"result": "right", "state": LEFT}
    else:
        assert result.result == {"state": LEFT, "observed": LEFT}
        point = (
            await handle.node_checkpoint("join", plan_revision=0)
            if mode == "dynamic"
            else await handle.node_checkpoint("join")
        )
        assert point.graph_state == LEFT


@pytest.mark.parametrize("mode", ["static", "dynamic", "team"])
def test_local_reducer_resumes_from_original_approval(tmp_path, mode):
    asyncio.run(asyncio.wait_for(local_recovery(tmp_path, mode, scenario, finish), 35))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("mode", ["static", "dynamic", "team"])
def test_temporal_reducer_survives_worker_replacement_and_replays(tmp_path, mode):
    asyncio.run(
        asyncio.wait_for(
            temporal_recovery(tmp_path, mode, scenario, finish, "conditional-state"), 75
        )
    )
