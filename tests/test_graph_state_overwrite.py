"""Explicit workflow state replacement preserves original permissions and ordering."""

import asyncio
import json
import os

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.team_state import project as project_team_state

from .test_dynamic_graph_state import definition, proposal
from .test_graph_shared_state import fixture, integration_graph
from .workflow_state_recovery_fixture import local_recovery, temporal_recovery

INITIAL = {"notes": ["initial"], "records": [{"id": "old"}]}
FIRST = {"notes": ["before-reset"], "records": [{"id": "added"}]}
CLEARED = {"notes": [], "records": []}


def declared_state():
    return r.GraphState(
        {"notes": "append", "records": "merge_by_id"},
        INITIAL,
        overwrite_fields=("records", "notes"),
    )


def test_overwrite_clears_accumulated_values_then_normal_updates_continue():
    state = declared_state()
    reset = {name: r.state_overwrite(value) for name, value in CLEARED.items()}
    after = {"notes": ["after-reset"], "records": [{"id": "fresh"}]}
    assert state.project([FIRST, CLEARED]) == {
        "notes": ["initial", "before-reset"],
        "records": [{"id": "old"}, {"id": "added"}],
    }
    assert state.project([FIRST, reset]) == CLEARED
    assert state.project([FIRST, reset, after]) == after
    assert reset == {"notes": {"$overwrite": []}, "records": {"$overwrite": []}}
    wire = json.loads(json.dumps(state.to_dict()))
    assert wire["overwrite_fields"] == ["notes", "records"]
    assert r.GraphState(**wire).project([FIRST, reset, after]) == after
    assert r.GraphState(**wire).project([reset, FIRST]) == FIRST


def test_overwrite_can_replace_sum_merge_and_conditional_values():
    conditional = r.ConditionalReducer(
        when=r.BranchComparison(r.ValueRef(path=("incoming",)), "gt", 2),
        then=r.ValueRef(path=("incoming",)),
    )
    state = r.GraphState(
        {"total": "sum", "meta": "merge", "threshold": conditional, "choice": "replace"},
        {"total": 1, "meta": {"old": True}, "threshold": 4, "choice": "start"},
        overwrite_fields=("total", "meta", "threshold", "choice"),
    )
    reset = {"total": 0, "meta": {}, "threshold": 0, "choice": None}
    assert (
        state.project([{name: r.state_overwrite(value) for name, value in reset.items()}]) == reset
    )
    assert (
        state.project([{"threshold": r.state_overwrite(0)}, {"threshold": 1}, {"threshold": 3}])[
            "threshold"
        ]
        == 3
    )


def test_legacy_objects_and_nested_values_are_plain_data():
    state = r.GraphState({"meta": "merge"}, {"meta": {"keep": True}})
    assert "overwrite_fields" not in state.to_dict()
    assert state.project([{"meta": {"$overwrite": {}, "ordinary": 1}}]) == {
        "meta": {"keep": True, "$overwrite": {}, "ordinary": 1}
    }
    enabled = r.GraphState(
        {"meta": "merge", "notes": "append"},
        {"meta": {"$overwrite": "initial"}},
        overwrite_fields=["meta"],
    )
    assert enabled.project([]) == {"meta": {"$overwrite": "initial"}}
    replacement = {"nested": {"$overwrite": "ordinary"}}
    directive = r.state_overwrite(replacement)
    replacement.clear()
    assert enabled.project([{"meta": directive}]) == {
        "meta": {"nested": {"$overwrite": "ordinary"}}
    }
    with pytest.raises(ValidationError, match="notes"):
        enabled.project([{"notes": r.state_overwrite([])}])


@pytest.mark.parametrize("fields", ["notes", ["unknown"], ["notes", "notes"], [None]])
def test_overwrite_fields_must_be_distinct_and_declared(fields):
    with pytest.raises(ValidationError, match="overwrite"):
        r.GraphState({"notes": "append"}, overwrite_fields=fields)


def test_overwrite_preserves_reducer_types_state_schema_and_json_bounds():
    state = declared_state()
    with pytest.raises(ValidationError, match="overwrite"):
        state.project([{"notes": {"$overwrite": [], "extra": True}}])
    with pytest.raises(ValidationError, match="notes"):
        state.project([{"notes": r.state_overwrite(None)}])
    with pytest.raises(ValidationError, match="merge_by_id"):
        state.project([{"records": r.state_overwrite([{"id": "old", "$remove": True}])}])
    with pytest.raises(ValidationError, match="UTF-8"):
        state.project([{"notes": {"$overwrite": ["\ud800"]}}])
    with pytest.raises(ValidationError, match="1 MiB"):
        r.state_overwrite(["é" * 524_288])
    checked = r.GraphState(
        {"notes": "append"},
        {"notes": ["keep"]},
        schema={"properties": {"notes": {"minItems": 1}}},
        overwrite_fields=["notes"],
    )
    with pytest.raises(ValidationError, match="Schema"):
        checked.project([{"notes": r.state_overwrite([])}])


def test_team_writer_cannot_overwrite_a_field_it_cannot_write():
    team = r.TeamSpec(
        "restricted",
        {"member": r.AgentSpec("member", "Work.")},
        state=declared_state(),
        state_access={"member": {"write": ["notes"]}},
    )
    with pytest.raises(ValidationError, match="undeclared state field"):
        project_team_state(
            team.to_dict(),
            [("member", {"result": "ok", "state_update": {"records": {"$overwrite": []}}})],
        )


class ResetProvider:
    def __init__(self, name, mode):
        self.name, self.mode = name, mode
        self.identity = {"kind": "overwrite-state-provider", "version": "1", "name": name}

    async def complete(self, messages, tools):
        original = json.loads(next(msg["content"] for msg in messages if msg["role"] == "user"))
        if self.name == "join":
            return r.ModelResponse(original)
        approver = "right" if self.mode == "team" else "left"
        if self.name == approver and not any(msg["role"] == "tool" for msg in messages):
            return r.ModelResponse(tool_calls=[r.ToolCall("confirm", {}, "confirm-reset")])
        patch = (
            FIRST
            if self.name == "left"
            else {name: r.state_overwrite(value) for name, value in CLEARED.items()}
        )
        if self.mode == "team":
            expected = INITIAL if self.name == "left" else declared_state().project([FIRST])
            assert original["state"] == expected
            return r.ModelResponse({"result": self.name, "state_update": patch})
        assert original == INITIAL
        return r.ModelResponse(patch)


class ResetPlanner:
    identity = {"kind": "overwrite-state-planner", "version": "1"}

    async def plan(self, request, caller):
        assert request.constraints["graph_state"] == declared_state().to_dict()
        return proposal(patched=True)


def scenario(mode, effects):
    _, tools = fixture([], effects)
    graph = integration_graph()
    members = {node.id: node.agent for node in graph.nodes}
    state = declared_state().to_dict()
    components = {"tools": tools}
    if mode == "dynamic":
        spec = r.DynamicWorkflowSpec.from_dict({**definition().to_dict(), "state": state})
        components["planners"] = {"state-planner": ResetPlanner()}
    elif mode == "team":
        members = {
            name: r.AgentSpec(
                name, "Process notes.", ("confirm",) if name == "right" else (), provider=name
            )
            for name in ("left", "right")
        }
        spec = r.TeamSpec(
            "overwrite-team",
            members,
            state=declared_state(),
            state_access={
                name: {"read": ["notes", "records"], "write": ["notes", "records"]}
                for name in members
            },
        )
        components["team_strategies"] = {"sequential": r.SequentialTeam()}
    else:
        spec = r.GraphWorkflowSpec.from_dict({**graph.to_dict(), "state": state})
    components["providers"] = {name: ResetProvider(name, mode) for name in members}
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
        assert result.result == {"result": "right", "state": CLEARED}
    else:
        assert result.result == {"state": CLEARED, "observed": CLEARED}
        point = (
            await handle.node_checkpoint("join", plan_revision=0)
            if mode == "dynamic"
            else await handle.node_checkpoint("join")
        )
        assert point.graph_state == CLEARED


@pytest.mark.parametrize("mode", ["static", "dynamic", "team"])
def test_local_state_overwrite_survives_reopen(tmp_path, mode):
    asyncio.run(asyncio.wait_for(local_recovery(tmp_path, mode, scenario, finish), 35))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("mode", ["static", "dynamic", "team"])
def test_temporal_state_overwrite_survives_worker_replacement(tmp_path, mode):
    asyncio.run(
        asyncio.wait_for(temporal_recovery(tmp_path, mode, scenario, finish, "overwrite-state"), 75)
    )
