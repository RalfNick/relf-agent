"""Executor nodes join external Session completion without selecting Session data."""

import asyncio
import os

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.temporal_session_state import workflow_id
from relf_agent.temporal_session_topology import CompositeSessionTopology
from relf_agent.types import canonical
from relf_agent.workflow_executors import IdentityNodeExecutor

from .test_graph_shared_state import pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import SQLiteEffectEvidence
from .test_temporal_deployment_workflow_nodes import WriteNode, registry
from .test_temporal_workflow_node_sessions import host


def external(store):
    return {
        "session_store": r.SessionBindingResource(
            store, namespaces=("chat",), default_namespace="chat"
        ),
        "session_writes": True,
        "session_topology": CompositeSessionTopology(),
        "enable_sessions": True,
        "enable_workflow_node_sessions": True,
    }


def test_external_session_nodes_bind_the_original_tree_contract():
    nodes = r.NodeExecutorRegistry()
    nodes.register(r.NodeExecutorSpec("apply", "Echo", effect="read_only"), IdentityNodeExecutor())
    options = external(r.InMemoryMemory())
    runtime = r.TemporalRuntime(
        providers={}, tools=r.ToolRegistry(), workflow_executors=nodes, **options
    )
    manifest = runtime.orchestration_release
    assert runtime.capabilities["workflow_node_sessions"]
    assert manifest["session_tree_protocol"]["version"] == 1
    assert manifest["session_save_protocol"]["version"] == 2
    with pytest.raises(ValidationError):
        r.TemporalRuntime(
            providers={},
            tools=r.ToolRegistry(),
            workflow_executors=nodes,
            **{**options, "session_topology": None},
        )


class Provider:
    identity = {"kind": "external-node-session-provider", "version": "1"}

    def __init__(self):
        self.calls = []

    async def complete(self, messages, tools):
        assert not tools
        self.calls.append(canonical(messages))
        return r.ModelResponse("verified-" + str(len(self.calls)))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize(
    ("backend", "nested"), [("ordinary", False), ("ordinary", True), ("deployment", False)]
)
def test_executor_nodes_keep_external_root_and_member_session_receipts(tmp_path, backend, nested):
    node = WriteNode(tmp_path / "business.sqlite")
    store, provider = r.SQLiteMemory(tmp_path / "session.sqlite"), Provider()
    options = {
        "providers": {"default": provider},
        "tools": r.ToolRegistry(),
        "workflow_executors": registry(node),
        "journal": SQLiteEffectEvidence(tmp_path / "journal.sqlite"),
        **external(store),
    }
    graph = r.GraphWorkflowSpec(
        "review",
        [
            r.GraphNode("apply", executor="apply"),
            r.GraphNode(
                "report",
                agent=r.AgentSpec("report", "Report the result."),
                depends_on=("apply",),
                input=r.ValueRef("apply"),
            ),
        ],
        output=r.ValueRef("report"),
    )
    definition = r.TeamSpec("team", {"review": graph}, child_budget=16) if nested else graph

    async def run():
        async with host(tmp_path, backend, options) as (client, engine, worker, system):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.open_session(definition, "changes", command_id="open")
                ref = session.ref
                if system is not None:
                    system.targets.add(workflow_id(ref.key))
                first = await session.submit("first-marker", command_id="first")
                if system is not None:
                    system.targets.add(first.ref.run_id)
                    await system.count(1)
                pending = await pause(first, 35)
                assert store.read(engine.scope, ref.key.storage_key) == (0, [])
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.aattach_session(ref)
                resumed = await session.submit("first-marker", command_id="first")
                assert resumed.receipt == first.receipt and await resumed.pending() == [pending]

                async def accept(turn, action, command):
                    owner = await runtime.aattach(r.RunRef.from_dict(action["ref"]))
                    args = action["action_id"], action["digest"]
                    approved = await owner.approve(*args, command_id=command)
                    assert approved == await owner.approve(*args, command_id=command)
                    result = (await turn.wait(wait_timeout=45, terminal_only=True)).snapshot
                    assert result.state == "succeeded", result
                    await _eventually(session.status, lambda view: not view.busy, seconds=45)
                    if system is not None:
                        await system.count(0)
                    proof = await engine._view(owner.ref.run_id, "session_proof")
                    assert proof["request"]["session_history"] == []
                    assert {
                        "session_lineage",
                        "session_root_snapshot",
                        "session_data_binding",
                    }.isdisjoint(proof["request"])
                    assert await engine.session_stages(owner.ref.run_id) == []
                    return owner.ref.run_id

                async def member_address(run_id):
                    for _ in range(3):
                        proof = await engine.diagnostics(run_id)
                        for child in proof.workflow["children"]:
                            stages = await engine.session_stages(child["run_id"])
                            if stages:
                                return child["run_id"], stages[0]["intent"]["address"]
                        run_id = proof.workflow["children"][0]["run_id"]
                    raise AssertionError("original member Session stage not found")

                owner_id = await accept(resumed, pending, "approve-first")
                agent_id, address = await member_address(resumed.ref.run_id)
                assert address != ref.key.storage_key
                assert store.read(engine.scope, address)[0] == 1
                assert store.read(engine.scope, ref.key.storage_key)[0] == 1
                second = await session.submit("second-marker", command_id="second")
                if system is not None:
                    system.targets.add(second.ref.run_id)
                await accept(second, await pause(second, 35), "approve-second")
                assert (await member_address(second.ref.run_id))[1] == address
                assert "first-marker" in provider.calls[1]
                root = store.read(engine.scope, ref.key.storage_key)
                member = store.read(engine.scope, address)
                assert root[0] == member[0] == 2
                assert all(
                    x in canonical(root[1]) for x in ("first-marker", "second-marker", "verified-2")
                )
                abort = await session.submit("cancel-marker", command_id="abort")
                if system is not None:
                    system.targets.add(abort.ref.run_id)
                await pause(abort, 35)
                await abort.cancel(command_id="cancel-root")
                await _eventually(session.status, lambda view: not view.busy, seconds=45)
                assert store.read(engine.scope, ref.key.storage_key) == root
                assert store.read(engine.scope, address) == member
                assert len(provider.calls) == len(node.writes()) == 2
                for name, run_id in {
                    "session": workflow_id(ref.key),
                    "root": resumed.ref.run_id,
                    "node": owner_id,
                    "agent": agent_id,
                    "cancelled": abort.ref.run_id,
                }.items():
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json(), encoding="utf-8")

    try:
        asyncio.run(asyncio.wait_for(run(), 220))
    finally:
        store.store.close()
