"""Parent completion checks the original managed node receipt across authorities."""

import asyncio
import os
from dataclasses import asdict

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.temporal_parent_completion_state import source
from relf_agent.temporal_parent_state import TemporalParentState
from relf_agent.temporal_state import TemporalRunState
from relf_agent.types import digest, submission_request

from .test_graph_shared_state import pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import SQLiteEffectEvidence
from .test_temporal_deployment_workflow_nodes import WriteNode
from .test_temporal_workflow_node_external_sessions import external
from .test_temporal_workflow_node_sessions import host
from .test_temporal_workflow_nodes_state import acknowledge, admit

TASK = {"quantity": 3}


class Quote:
    identity = {"kind": "node-completion-test-quote", "version": "1"}

    async def execute(self, input, config, context):
        return {"total": input["quantity"] * config["unit_price"]}


class DurableQuote(WriteNode):
    identity = {"kind": "node-completion-durable-quote", "version": "1"}

    async def execute(self, input, config, context):
        return await super().execute(await Quote().execute(input, config, context), config, context)

    async def reconcile(self, input, config, context):
        return await super().reconcile(
            await Quote().execute(input, config, context), config, context
        )


def recipe(kind, *, expected_field="/total", require_consumed=False, component=None):
    executors = r.NodeExecutorRegistry()
    executors.register(
        r.NodeExecutorSpec(
            "quote",
            "Calculate a quote",
            "read_only" if component is None else "queryable_write",
            cost=1,
            requires_approval=component is not None,
        ),
        Quote() if component is None else component,
    )
    graph = r.GraphWorkflowSpec(
        "calculation",
        [
            r.GraphNode(
                "compute",
                executor="quote",
                input=r.ValueRef(path=("task",)),
                config={"unit_price": 2},
            )
        ],
        output=r.ValueRef("compute"),
    )
    rule = {
        "id": "original-quote",
        "member_path": ["calculation", "compute"],
        "tool": "__relf_node__:quote",
        "argument_bindings": {"input": {"source": "task", "pointer": ""}},
        "output_bindings": {"/total": {"source": "candidate", "pointer": expected_field}},
        "require_consumed": require_consumed,
    }
    policy = r.ParentCompletionPolicy(
        r.ReceiptParentCompletionGate([rule], required_members=[["calculation"]])
    )
    cls = r.TeamSpec if kind == "team" else r.DynamicWorkflowSpec
    return cls("checked", {"calculation": graph}, completion_policy="quote"), {
        "providers": {},
        "tools": r.ToolRegistry(),
        "workflow_executors": executors,
        "parent_completion_policies": {"quote": policy},
    }


async def recorded_quote(*, require_consumed=False):
    spec, options = recipe("team", require_consumed=require_consumed)
    runtime = r.TemporalRuntime(**options)
    parent = TemporalParentState(
        "parent",
        asdict(r.Scope()),
        "submit",
        submission_request(spec, TASK, budget=20),
        runtime.orchestration_release,
    )
    parent.accept_selection(
        {
            "calls": [{"id": "calculation", "member": "calculation", "input": {"task": TASK}}],
            "done": False,
            "result": None,
        }
    )
    (nested,) = parent.next_calls()
    graph = TemporalParentState(
        nested["run_id"], parent.scope, nested["command_id"], nested["request"], parent.manifest
    )
    (call,) = graph.next_calls()
    leaf = TemporalRunState(
        call["run_id"], graph.scope, call["command_id"], call["request"], graph.manifest
    )
    action, envelope = leaf.next_operation()
    end = admit(leaf, envelope)
    leaf.accept_tool(action["id"], {"ok": True, "result": {"total": 6}, "source": "quote"})
    leaf.tool_execution_ended(end)
    acknowledge(leaf)
    assert leaf.next_operation() is None and leaf.state == "succeeded"
    graph.observe(leaf.run_id, {"scope": graph.scope, **leaf.diagnostics()})
    assert graph.next_calls() == [] and graph.state == "succeeded"
    parent.observe(graph.run_id, {"scope": parent.scope, **graph.diagnostics()})
    return runtime, parent, graph.result, leaf


@pytest.mark.parametrize("require_consumed", [False, True])
def test_one_rule_uses_original_executor_receipt_across_local_and_temporal(require_consumed):
    async def run():
        runtime, parent, result, leaf = await recorded_quote(require_consumed=require_consumed)
        parent.accept_selection({"calls": [], "done": True, "result": result})
        verify, request = parent.next_parent_completion_operation()
        parent.accept_parent_completion(
            verify["id"], await runtime.verify_parent_completion(request)
        )
        stage = parent.parent_completion_stages["r0"]
        (receipt,) = stage["source"]["receipts"]
        (action,) = leaf.actions
        assert receipt["member_path"] == ["calculation", "compute"]
        assert receipt["run_id"] == leaf.run_id and receipt["action_id"] == action["id"]
        assert receipt["effect_key"] == action["effect_key"] and receipt["consumed_by"] == []
        assert stage["source_digest"] == digest(stage["source"])
        expected = "failed" if require_consumed else "succeeded"
        assert parent.state == expected

        spec, options = recipe("team", require_consumed=require_consumed)
        with r.LocalEngine(r.SQLiteStore(":memory:"), **options) as local:
            run = local.submit(spec, TASK, budget=20, command_id="same-rule")
            assert (await local.drive(run.run_id)).state == expected

    asyncio.run(run())


@pytest.mark.parametrize("fault", ["action", "effect", "arguments", "result", "owner", "blocked"])
def test_executor_parent_gate_refuses_foreign_or_unsettled_node_evidence(fault):
    async def run():
        _, parent, result, _ = await recorded_quote()
        nested = parent.children[0]["observed_flow"]["children"][0]
        (action,) = nested["snapshot"]["actions"]
        if fault == "action":
            action["id"] += ":foreign"
        elif fault == "effect":
            action["effect_key"] = "foreign"
        elif fault == "arguments":
            action["arguments"]["input"] = {"quantity": 4}
        elif fault == "result":
            action["result"] = {"total": 99}
        elif fault == "owner":
            from relf_agent.temporal_bindings import request_release_digest

            nested["request"]["workflow_node"]["parent_release_digest"] = "0" * 64
            nested["observed_release_digest"] = request_release_digest(
                nested["request"], parent.manifest
            )
        else:
            nested["observed_flow"]["evidence_ack_pending"] = True
        with pytest.raises((DefinitionMismatch, ValidationError)):
            source(parent, result)

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize(
    "kind,mode,accept",
    [
        ("team", "plain", True),
        ("dynamic", "plain", False),
        ("team", "history", True),
        ("dynamic", "sqlite", False),
        ("team", "deployment", True),
    ],
)
def test_executor_parent_gate_after_worker_restart(tmp_path, kind, mode, accept):
    from relf_agent.temporal_session_state import workflow_id

    node = DurableQuote(tmp_path / "business.sqlite")
    spec, options = recipe(
        kind, component=node, expected_field="/total" if accept else "/unavailable"
    )
    store = r.SQLiteMemory(tmp_path / "session.sqlite") if mode == "sqlite" else None
    options["journal"] = SQLiteEffectEvidence(tmp_path / "journal.sqlite")
    if mode != "plain":
        options.update(enable_sessions=True, enable_workflow_node_sessions=True)
    if store is not None:
        options.update(external(store))

    async def run():
        backend = "deployment" if mode == "deployment" else "ordinary"
        async with host(tmp_path, backend, options) as (client, engine, worker, system):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session_ref = None
                if mode == "plain":
                    task = await runtime.submit(spec, TASK, command_id="initial", budget=20)
                else:
                    session = await runtime.open_session(spec, "quote", command_id="session")
                    session_ref = session.ref
                    if system is not None:
                        system.targets.add(workflow_id(session_ref.key))
                    task = await session.submit(TASK, command_id="initial", budget=20)
                if system is not None:
                    system.targets.add(task.ref.run_id)
                first = await pause(task, 35)
                assert not node.writes()
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                if mode == "plain":
                    same = await runtime.submit(spec, TASK, command_id="initial", budget=20)
                else:
                    session = await runtime.aattach_session(session_ref)
                    same = await session.submit(TASK, command_id="initial", budget=20)
                assert same.receipt == task.receipt and await same.pending() == [first]
                leaf = await runtime.aattach(r.RunRef.from_dict(first["ref"]))
                arguments = (first["action_id"], first["digest"])
                receipt = await leaf.approve(*arguments, command_id="approve")
                assert await leaf.approve(*arguments, command_id="approve") == receipt
                final = (await same.wait(wait_timeout=45, terminal_only=True)).snapshot
                assert final.state == ("succeeded" if accept else "failed"), final
                if accept:
                    assert final.result == {"total": 6}
                if session_ref is not None:
                    await _eventually(session.status, lambda state: not state.busy, seconds=45)
                if store is not None:
                    assert store.read(engine.scope, session_ref.key.storage_key) == (0, [])
                if system is not None:
                    await system.count(0)
                assert len(node.writes()) == 1
                proof = await engine._view(same.ref.run_id, "diagnostics")
                stage = proof["parent_completion_stages"]["r0"]
                (witness,) = stage["source"]["receipts"]
                assert witness["member_path"] == ["calculation", "compute"]
                assert (witness["run_id"], witness["action_id"], witness["effect_key"]) == (
                    leaf.ref.run_id,
                    first["action_id"],
                    node.writes()[0][0],
                )
                assert witness["result"] == {"total": 6}
                assert stage["gate_verdict"]["status"] == ("accept" if accept else "reject")
                histories = {
                    "parent": same.ref.run_id,
                    "graph": proof["workflow"]["children"][0]["run_id"],
                    "executor": leaf.ref.run_id,
                }
                if session_ref is not None:
                    histories["session"] = workflow_id(session_ref.key)
                for name, run_id in histories.items():
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json(), encoding="utf-8")

    try:
        asyncio.run(asyncio.wait_for(run(), 150))
    finally:
        if store is not None:
            store.store.close()
