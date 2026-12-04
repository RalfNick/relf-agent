"""Mixed node graphs preserve native Agent episodes across original Session Turns."""

import asyncio
import os

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.temporal_session_state import workflow_id
from relf_agent.temporal_state import validate_request
from relf_agent.types import canonical, submission_request
from relf_agent.workflow_executors import IdentityNodeExecutor

from .test_graph_shared_state import pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import SQLiteEffectEvidence
from .test_temporal_deployment_workflow_nodes import WriteNode, registry
from .test_temporal_session_model_history import SignedTools, one, two
from .test_temporal_workflow_node_external_sessions import external as external_sessions
from .test_temporal_workflow_node_sessions import host


def graph():
    return r.GraphWorkflowSpec(
        "review",
        [
            r.GraphNode("apply", executor="apply"),
            r.GraphNode(
                "answer",
                agent=r.AgentSpec("answer", "Answer", tools=("one", "two")),
                depends_on=("apply",),
                input=r.ValueRef("apply"),
            ),
        ],
        output=r.ValueRef("answer"),
    )


def native_options(provider, nodes):
    tools = r.ToolRegistry()
    tools.register_function(one, effect="read_only")
    tools.register_function(two, effect="read_only")
    return {
        "providers": {"default": provider},
        "tools": tools,
        "workflow_executors": nodes,
        "enable_sessions": True,
        "model_continuation": True,
        "model_history": r.CompleteModelHistory(scope="session"),
    }


def test_native_workflow_node_session_accepts_original_agent_history_protocol():
    nodes = r.NodeExecutorRegistry()
    nodes.register(r.NodeExecutorSpec("apply", "Echo", effect="read_only"), IdentityNodeExecutor())
    options = native_options(SignedTools(), nodes)
    request = {
        **submission_request(graph(), "later turn"),
        "session_history": [
            {"role": "user", "content": "old"},
            {"role": "assistant", "content": "old-result"},
        ],
    }
    with pytest.raises(ValidationError, match="stateless composition"):
        validate_request(request, r.TemporalRuntime(**options).orchestration_release)
    selected = r.TemporalRuntime(**options, enable_workflow_node_sessions=True)
    assert selected.capabilities["workflow_node_sessions"] is True
    validate_request(request, selected.orchestration_release)


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize(
    ("backend", "stored"),
    [
        ("ordinary", False),
        ("ordinary", True),
        ("deployment", False),
        ("deployment", True),
    ],
)
def test_native_agent_history_survives_mixed_node_session_restart(tmp_path, backend, stored):
    node = WriteNode(tmp_path / "business.sqlite")
    store = r.SQLiteMemory(tmp_path / "native.sqlite") if stored else None
    provider = SignedTools()
    options = {
        **native_options(provider, registry(node)),
        "enable_workflow_node_sessions": True,
        "journal": SQLiteEffectEvidence(tmp_path / "journal.sqlite"),
        **(external_sessions(store) if stored else {}),
    }

    async def run():
        async with host(tmp_path, backend, options) as (client, engine, worker, system):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.open_session(graph(), "native-review", command_id="open")
                ref = session.ref
                if system is not None:
                    system.targets.add(workflow_id(ref.key))
                first = await session.submit("turn-one", command_id="first")
                if system is not None:
                    system.targets.add(first.ref.run_id)
                pending = await pause(first, 35)
                assert not node.writes() and not provider.calls
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.aattach_session(ref)
                resumed = await session.submit("turn-one", command_id="first")
                assert resumed.receipt == first.receipt and await resumed.pending() == [pending]

                async def accept(turn, action, command):
                    owner = await runtime.aattach(r.RunRef.from_dict(action["ref"]))
                    args = action["action_id"], action["digest"]
                    receipt = await owner.approve(*args, command_id=command)
                    assert receipt == await owner.approve(*args, command_id=command)
                    done = (await turn.wait(wait_timeout=45, terminal_only=True)).snapshot
                    assert done.state == "succeeded", done
                    await _eventually(session.status, lambda state: not state.busy, seconds=45)
                    if system is not None:
                        await system.count(0)
                    root = await engine.diagnostics(turn.ref.run_id)
                    child = next(
                        item["run_id"]
                        for item in root.workflow["children"]
                        if item["member"] == "answer"
                    )
                    model_proof = await engine._view(child, "session_proof")
                    node_proof = await engine._view(owner.ref.run_id, "session_proof")
                    assert node_proof["native_history_episodes"] == []
                    assert "session_native_history" not in node_proof["request"]
                    assert node_proof["request"]["session_history"] == []
                    assert {"session_lineage", "session_root_snapshot"}.isdisjoint(
                        node_proof["request"]
                    )
                    if stored:
                        assert len(await engine.session_stages(child)) == 1
                        assert await engine.session_stages(owner.ref.run_id) == []
                    (episode,) = model_proof["native_history_episodes"]
                    return episode, child, owner.ref.run_id

                before, first_agent, first_node = await accept(resumed, pending, "approve-first")
                second = await session.submit("turn-two", command_id="second")
                if system is not None:
                    system.targets.add(second.ref.run_id)
                after, second_agent, _ = await accept(
                    second, await pause(second, 35), "approve-second"
                )
                assert before["stream"] == after["stream"]
                assert [item["source"]["turn_seq"] for item in (before, after)] == [1, 2]
                assert len(provider.calls) == 4
                assert all(
                    call[: len(before["history"])] == before["history"]
                    for call in provider.calls[2:]
                )
                aborted = await session.submit("turn-aborted", command_id="aborted")
                if system is not None:
                    system.targets.add(aborted.ref.run_id)
                await pause(aborted, 35)
                await aborted.cancel(command_id="cancel-root")
                await _eventually(session.status, lambda state: not state.busy, seconds=45)
                assert len(node.writes()) == 2 and len(provider.calls) == 4
                if stored:
                    assert store.read(engine.scope, ref.key.storage_key)[0] == 2
                abort_proof = await engine._view(aborted.ref.run_id, "session_proof")
                assert abort_proof["request"]["session_native_history"]["published"] == {
                    before["stream"]: [before, after]
                }
                for name, run_id in {
                    "session": workflow_id(ref.key),
                    "root": resumed.ref.run_id,
                    "node": first_node,
                    "agent": first_agent,
                    "next-agent": second_agent,
                    "cancelled": aborted.ref.run_id,
                }.items():
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json(), encoding="utf-8")

    try:
        asyncio.run(asyncio.wait_for(run(), 220))
    finally:
        if store is not None:
            store.store.close()


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_cancelled_executor_after_agent_save_excludes_that_episode_from_next_turn(tmp_path):
    node = WriteNode(tmp_path / "business.sqlite")
    store, provider = r.SQLiteMemory(tmp_path / "native.sqlite"), SignedTools()
    options = {
        **native_options(provider, registry(node)),
        "journal": SQLiteEffectEvidence(tmp_path / "journal.sqlite"),
        **external_sessions(store),
    }
    definition = r.GraphWorkflowSpec(
        "late-approval",
        [
            r.GraphNode("answer", agent=r.AgentSpec("answer", "Answer", tools=("one", "two"))),
            r.GraphNode(
                "apply", executor="apply", depends_on=("answer",), input=r.ValueRef("answer")
            ),
        ],
    )

    async def run():
        async with host(tmp_path, "ordinary", options) as (_, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.open_session(definition, "late", command_id="open")
                aborted = await session.submit("abort-marker", command_id="abort")
                await pause(aborted, 35)
                root = await engine.diagnostics(aborted.ref.run_id)
                agent = next(
                    item["run_id"]
                    for item in root.workflow["children"]
                    if item["member"] == "answer"
                )
                (stage,) = await engine.session_stages(agent)
                address = stage["intent"]["address"]
                assert store.read(engine.scope, address)[0] == 1
                await aborted.cancel(command_id="cancel-root")
                await _eventually(session.status, lambda state: not state.busy, seconds=45)
                assert not node.writes()
                assert store.read(engine.scope, session.ref.key.storage_key) == (0, [])
                following = await session.submit("accepted-marker", command_id="next")
                action = await pause(following, 35)
                proof = await engine._view(following.ref.run_id, "session_proof")
                assert proof["request"]["session_native_history"]["published"] == {}
                assert len(provider.calls) == 4
                assert all("abort-marker" not in canonical(call) for call in provider.calls[2:])
                owner = await runtime.aattach(r.RunRef.from_dict(action["ref"]))
                await owner.approve(
                    action["action_id"], action["digest"], command_id="approve-next"
                )
                done = (await following.wait(wait_timeout=45, terminal_only=True)).snapshot
                assert done.state == "succeeded", done
                await _eventually(session.status, lambda state: not state.busy, seconds=45)
                assert len(node.writes()) == 1
                assert store.read(engine.scope, address)[0] == 2
                assert store.read(engine.scope, session.ref.key.storage_key)[0] == 1

    try:
        asyncio.run(asyncio.wait_for(run(), 160))
    finally:
        store.store.close()
