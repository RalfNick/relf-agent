"""A managed node keeps its original approval and effect identity under root admission."""

import asyncio
import os
import sqlite3
from contextlib import closing

import pytest

import relf_agent as r
from relf_agent.errors import CapacityExceeded, DefinitionMismatch, ValidationError
from relf_agent.temporal_state import validate_manifest, validate_request
from relf_agent.types import submission_request

from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import SQLiteEffectEvidence, public_system


class WriteNode:
    identity = {"kind": "deployment-test-node", "version": "1"}

    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path, isolation_level=None)) as connection:
            connection.execute("CREATE TABLE IF NOT EXISTS effects (key TEXT PRIMARY KEY)")

    async def execute(self, input, config, context):
        with closing(sqlite3.connect(self.path, isolation_level=None)) as connection:
            connection.execute("INSERT INTO effects VALUES (?)", (context.effect_key,))
        return input

    async def reconcile(self, input, config, context):
        with closing(sqlite3.connect(self.path, isolation_level=None)) as connection:
            row = connection.execute(
                "SELECT key FROM effects WHERE key = ?", (context.effect_key,)
            ).fetchone()
        return r.EffectObservation(input, "node business ledger") if row else None

    def writes(self):
        with closing(sqlite3.connect(self.path, isolation_level=None)) as connection:
            return connection.execute("SELECT key FROM effects").fetchall()


def registry(component):
    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec(
            "apply", "Apply an operation", effect="queryable_write", requires_approval=True
        ),
        component,
    )
    return nodes


def definition():
    return r.GraphWorkflowSpec(
        "operation", [r.GraphNode("apply", executor="apply")], output=r.ValueRef("apply")
    )


def test_deployment_workflow_nodes_are_opt_in_and_stateless(tmp_path):
    options = {
        "providers": {},
        "tools": r.ToolRegistry(),
        "workflow_executors": registry(WriteNode(tmp_path / "business.sqlite")),
        "journal": SQLiteEffectEvidence(tmp_path / "evidence.sqlite"),
        "admission_policy": r.DeploymentAdmissionPolicy("node-admission"),
    }
    request = submission_request(definition(), {"change": 1}, budget=2)
    original = r.TemporalRuntime(**options).orchestration_release
    with pytest.raises(ValidationError, match="stateless composition"):
        validate_request(request, original)
    release = r.TemporalRuntime(
        **options, enable_deployment_workflow_nodes=True
    ).orchestration_release
    validate_request(request, release)
    with pytest.raises(DefinitionMismatch, match="deployment node protocol"):
        validate_manifest({**release, "deployment_workflow_node_protocol": True})
    with pytest.raises(DefinitionMismatch, match="Session History"):
        validate_request(
            {**request, "session_history": [{"role": "user", "content": "old"}]}, release
        )


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("shape", ["graph", "team", "dynamic"])
def test_actual_deployment_node_resumes_original_effect_and_retires(tmp_path, shape):
    node = WriteNode(tmp_path / "business.sqlite")
    journal = SQLiteEffectEvidence(tmp_path / "evidence.sqlite")
    options = {
        "providers": {},
        "tools": r.ToolRegistry(),
        "workflow_executors": registry(node),
        "journal": journal,
        "enable_deployment_workflow_nodes": True,
    }

    async def test():
        async with public_system(tmp_path, options=options) as system:
            graph, value = definition(), {"change": 1}
            expected = value
            if shape == "team":
                graph = r.TeamSpec("team", {"change": graph}, child_budget=8)
                expected = {"task": value, "results": {}}
            elif shape == "dynamic":
                graph = r.DynamicWorkflowSpec("plan", {"change": graph}, child_budget=8)
                expected = {"task": value, "prior": []}
            async with system.worker():
                receipt = await system.submit(graph, value)
                pending = await system.status(receipt.run_id, {"waiting_approval"})
                (action,) = pending.pending
                assert not node.writes()
                await system.count(1)
                with pytest.raises(CapacityExceeded):
                    await system.submit(graph, value, command_id="full")
            async with system.worker():
                assert await system.submit(graph, value) == receipt
                owner = action["run_id"]
                system.targets.add(owner)
                args = owner, action["action_id"], action["digest"]
                journal.block_ack = True
                try:
                    approved = await system.engine.approve(*args, command_id="approve")
                    await asyncio.wait_for(journal.ack_attempted.wait(), 30)
                    await _eventually(
                        lambda: system.engine.events(owner),
                        lambda events: any(e.kind == "effect_journal_ack_deferred" for e in events),
                    )
                    assert len(node.writes()) == 1
                    await system.count(1)
                finally:
                    journal.block_ack = False
                await system.engine.drive(owner, wait_seconds=0)
                assert approved == await system.engine.approve(*args, command_id="approve")
                done = await system.status(receipt.run_id, {"succeeded", "failed"})
                assert (done.state, done.result) == ("succeeded", expected), done
                await system.count(0)
                assert len(node.writes()) == 1
                next_run = await system.submit(graph, value, command_id="next")
                next_pending = await system.status(next_run.run_id, {"waiting_approval"})
                system.targets.add(next_pending.pending[0]["run_id"])
                await system.engine.cancel(next_run.run_id, command_id="cancel-before-write")
                await system.count(0)
                assert len(node.writes()) == 1
                assert await system.evidence(receipt.run_id) == (2 if shape == "graph" else 3)
                for name, run_id in (("root", receipt.run_id), ("node", owner)):
                    history = await system.client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json(), encoding="utf-8")

    asyncio.run(asyncio.wait_for(test(), 120))
