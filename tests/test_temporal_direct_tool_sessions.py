"""Ordinary graph Tool Actions participate in the original Session publication."""

import asyncio
import os
import sqlite3
from contextlib import closing
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.temporal_session_state import workflow_id
from relf_agent.types import canonical

from .test_graph_shared_state import pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import SQLiteEffectEvidence, public_system
from .test_temporal_deployment_workflow_nodes import WriteNode
from .test_temporal_workflow_node_external_sessions import external
from .test_temporal_workflow_node_sessions import host

PUBLIC = {"count": 2}
RAW = {"count": 2, "internal": "synthetic-direct-tool-session-detail"}


def case(node):
    tools = r.ToolRegistry()

    @tools.tool(effect="unqueryable_write", requires_approval=True, context_parameter="context")
    async def apply(count: int = 2, *, context):
        return await node.execute({**RAW, "count": count}, {}, context)

    tools.project_output(
        "apply", r.ToolOutputPolicy(projection=r.InputMap({"count": r.ValueRef(path=("count",))}))
    )
    graph = r.GraphWorkflowSpec(
        "apply-change", [r.GraphNode("change", tool="apply")], output=r.ValueRef("change")
    )
    return graph, tools


@pytest.mark.parametrize("mode", ["history", "external", "deployment", "deployment-session"])
def test_direct_tool_release_uses_existing_session_and_deployment_gates(tmp_path, mode):
    _, tools = case(WriteNode(tmp_path / "business.sqlite"))
    options = {
        "providers": {},
        "tools": tools,
        "journal": SQLiteEffectEvidence(tmp_path / "journal.sqlite"),
        "enable_workflow_tools": True,
    }
    if mode in ("history", "deployment-session"):
        options.update(enable_sessions=True, enable_workflow_node_sessions=True)
    elif mode == "external":
        options.update(external(r.InMemoryMemory()))
    else:
        options.update(enable_deployment_workflow_nodes=True)
    if mode in ("deployment", "deployment-session"):
        options["admission_policy"] = r.DeploymentAdmissionPolicy("ordinary-tool-deployment")
    if mode == "deployment-session":
        options["deployment_sessions"] = True
    runtime = r.TemporalRuntime(**options)
    release = runtime.orchestration_release
    assert release["workflow_nodes"]["registrations"] == {}
    assert runtime.capabilities["workflow_direct_tools"]
    if mode == "deployment":
        assert runtime.capabilities["deployment_workflow_nodes"]
    else:
        assert runtime.capabilities["workflow_node_sessions"]


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize(
    ("backend", "storage"),
    [
        ("ordinary", "history"),
        ("ordinary", "external"),
        ("deployment", "history"),
        ("deployment", "external"),
    ],
)
def test_direct_tool_session_reopens_original_approval_and_publishes_only_projected_result(
    tmp_path, backend, storage
):
    node = WriteNode(tmp_path / "business.sqlite")
    graph, tools = case(node)
    store = r.SQLiteMemory(tmp_path / "session.sqlite") if storage == "external" else None
    options = {
        "providers": {},
        "tools": tools,
        "journal": SQLiteEffectEvidence(tmp_path / "journal.sqlite"),
        "enable_workflow_tools": True,
        "enable_sessions": True,
        "enable_workflow_node_sessions": True,
    }
    if store is not None:
        options.update(external(store))
        graph = r.GraphWorkflowSpec(
            "member-graph",
            [replace(graph.nodes[0], input=r.ValueRef(path=("task",)))],
            output=r.ValueRef("change"),
        )
        graph = r.TeamSpec("inventory", {"stock": graph}, child_budget=8)

    async def run():
        async with host(tmp_path, backend, options) as (client, engine, worker, system):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.open_session(graph, "stock", command_id="open")
                ref = session.ref
                original = await session.submit({}, command_id="change")
                if system:
                    system.targets.update({workflow_id(ref.key), original.ref.run_id})
                pending = await pause(original, 35)
                assert pending["arguments"] == PUBLIC and not node.writes()
                with pytest.raises(r.SessionBusy):
                    await session.submit({"count": 3}, command_id="busy")
                if system:
                    await system.count(1)
                if store is not None:
                    assert store.read(engine.scope, ref.key.storage_key) == (0, [])
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.aattach_session(ref)
                same = await session.submit({}, command_id="change")
                assert (same.ref, same.turn, same.receipt) == (
                    original.ref,
                    original.turn,
                    original.receipt,
                )
                assert await same.pending() == [pending]
                owner = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
                args = pending["action_id"], pending["digest"]
                decision = await owner.approve(*args, command_id="approve")
                assert await owner.approve(*args, command_id="approve") == decision
                done = (await same.wait(wait_timeout=45, terminal_only=True)).snapshot
                assert (done.state, done.result) == ("succeeded", PUBLIC), done
                await _eventually(session.status, lambda s: not s.busy, seconds=45)
                if system:
                    await system.count(0)
                (action,) = (await owner.status()).actions
                assert action["result"] == RAW and action["published_result"] == PUBLIC
                assert node.writes() == [(action["effect_key"],)]
                with closing(sqlite3.connect(tmp_path / "journal.sqlite")) as db:
                    assert db.execute("SELECT state,result FROM effects").fetchall() == [
                        ("adopted", canonical(RAW))
                    ]

                owner_proof = await engine._view(owner.ref.run_id, "session_proof")
                assert owner_proof["request"]["session_history"] == []
                assert owner_proof["request"]["session_observer"] == {
                    "coordinator_id": workflow_id(ref.key)
                }
                saved = None
                if store is not None:
                    saved = store.read(engine.scope, ref.key.storage_key)
                    assert saved == (1, [{"role": "assistant", "task": {}, "content": PUBLIC}])
                    assert await engine.session_stages(owner.ref.run_id) == []
                abort = await session.submit({"count": 3}, command_id="cancel")
                if system:
                    system.targets.add(abort.ref.run_id)
                await pause(abort, 35)
                if store is None:
                    proof = await engine._view(abort.ref.run_id, "session_proof")
                    assert proof["request"]["session_history"] == [
                        {"role": "user", "content": canonical({})},
                        {"role": "assistant", "content": canonical(PUBLIC)},
                    ]
                await abort.cancel(command_id="cancel-turn")
                await _eventually(session.status, lambda s: not s.busy, seconds=45)
                assert [turn.turn_seq for turn in await session.turns()] == [1, 2]
                assert node.writes() == [(action["effect_key"],)]
                if store is not None:
                    assert store.read(engine.scope, ref.key.storage_key) == saved
                if system:
                    await system.count(0)
                for title, identity in {
                    "session": workflow_id(ref.key),
                    "root": original.ref.run_id,
                    "tool": owner.ref.run_id,
                    "cancelled": abort.ref.run_id,
                }.items():
                    history = await client.get_workflow_handle(identity).fetch_history()
                    (tmp_path / f"direct-session-{title}.json").write_text(history.to_json())

    try:
        asyncio.run(asyncio.wait_for(run(), 220))
    finally:
        if store is not None:
            store.store.close()


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_direct_tool_stateless_deployment_retires_original_root(tmp_path):
    node = WriteNode(tmp_path / "business.sqlite")
    graph, tools = case(node)
    options = {
        "providers": {},
        "tools": tools,
        "journal": SQLiteEffectEvidence(tmp_path / "journal.sqlite"),
        "enable_workflow_tools": True,
        "enable_deployment_workflow_nodes": True,
    }

    async def run():
        async with public_system(tmp_path, options=options) as system:
            async with system.worker():
                accepted = await system.submit(graph, {})
                pending = await system.status(accepted.run_id, {"waiting_approval"})
                (item,) = pending.pending
                assert not node.writes() and item["arguments"] == PUBLIC
                await system.count(1)
            async with system.worker():
                assert await system.submit(graph, {}) == accepted
                await system.engine.approve(
                    item["run_id"], item["action_id"], item["digest"], command_id="approve"
                )
                done = await system.status(accepted.run_id, {"succeeded"})
                assert done.result == PUBLIC and len(node.writes()) == 1
                await system.count(0)
                assert await system.evidence(accepted.run_id) == 2

    asyncio.run(asyncio.wait_for(run(), 120))


def test_direct_tool_session_can_be_installed_from_a_model_free_profile(tmp_path):
    components = r.ComponentRegistry()

    def tools_factory(config, context):
        tools = r.ToolRegistry()

        @tools.tool(effect="read_only")
        async def inspect_stock():
            return PUBLIC

        return tools

    components.register("tools", "stock", tools_factory)
    profile = r.TemporalProfile(
        "stock",
        "1",
        {},
        {"tools": {"adapter": "stock"}},
        execution={
            "enable_workflow_tools": True,
            "enable_sessions": True,
            "enable_workflow_node_sessions": True,
        },
    )

    async def run():
        assembly = await r.TemporalRuntimeBuilder(components, base_dir=tmp_path).abuild(profile)
        try:
            assert assembly.release["providers"] == {}
            assert assembly.release["workflow_nodes"]["registrations"] == {}
            assert assembly.capabilities["workflow_direct_tools"] is True
            assert assembly.capabilities["workflow_node_sessions"] is True
        finally:
            await assembly.aclose()

    asyncio.run(run())
