"""Read-only async parent verification runs under the original child authority."""

import asyncio
import os

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_graph_shared_state import pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import SQLiteEffectEvidence
from .test_temporal_node_parent_completion import TASK, recipe
from .test_temporal_workflow_node_external_sessions import external
from .test_temporal_workflow_node_sessions import host


class Audit:
    identity = {"kind": "receipt-audit-fixture", "version": "1"}

    def __init__(self):
        self.calls = []

    async def execute(self, input, config, context):
        self.calls.append((input, config, context.action_id))
        (receipt,) = input["receipts"]
        assert receipt["result"] == input["candidate"]
        if input["candidate"]["total"] > config["max_total"]:
            return {
                "status": "reject",
                "feedback": "Limit exceeded",
                "evidence_ids": [receipt["id"]],
            }
        return {"status": "accept", "feedback": None, "evidence_ids": [receipt["id"]]}


def selected(
    kind="team", *, effect="read_only", limit=6, required_approval=False, budget=2, component=None
):
    spec, options = recipe(kind)
    audit = Audit() if component is None else component
    options["workflow_executors"].register(
        r.NodeExecutorSpec(
            "audit",
            "Check the frozen quote",
            effect,
            requires_approval=required_approval,
            cost=2,
        ),
        audit,
    )
    original = options["parent_completion_policies"]["quote"]
    options["parent_completion_policies"]["quote"] = r.ParentCompletionPolicy(
        original.gate,
        executor_stage=r.ExecutorParentVerificationStage("audit", config={"max_total": limit}),
        verifier_budget=budget,
    )
    return spec, options, audit


@pytest.mark.parametrize("kind", ["team", "dynamic"])
@pytest.mark.parametrize("limit,final", [(6, "succeeded"), (5, "failed")])
def test_local_executor_verification_runs_once_with_its_own_action(kind, limit, final):
    async def run():
        spec, options, audit = selected(kind, limit=limit)
        with r.LocalEngine(r.SQLiteStore(":memory:"), **options) as engine:
            task = engine.submit(spec, TASK, budget=20, command_id="one")
            assert (await engine.drive(task.run_id)).state == final
            record = engine._authorized(task.run_id)
            stage = record["parent_completion_stages"]["r0"]
            assert len(audit.calls) == 1
            original, config, action = audit.calls[0]
            assert original == stage["source"] and config == {"max_total": limit}
            child = engine._authorized(stage["child_run_id"])
            assert child["parent_id"] == task.run_id
            assert [(a["kind"], a["id"]) for a in child["actions"]] == [("tool", action)]
            assert engine.store.budget(child["id"])["spent"] == 2
            assert len(original["receipts"]) == 1

    asyncio.run(run())


@pytest.mark.parametrize("effect,budget", [("idempotent_write", 2), ("read_only", 1)])
def test_executor_verifier_requires_registered_read_only_node_under_its_budget(
    effect, budget, tmp_path
):
    spec, options, audit = selected(effect=effect, budget=budget)
    with r.LocalEngine(r.SQLiteStore(":memory:"), **options) as engine:
        with pytest.raises(ValidationError, match="read.only|budget"):
            engine.submit(spec, TASK, budget=20, command_id="one")
    with pytest.raises(ValidationError, match="read.only|budget"):
        r.TemporalRuntime(**options, journal=SQLiteEffectEvidence(tmp_path / "journal.sqlite"))
    assert audit.calls == []


def test_profile_builds_the_same_executor_policy():
    from relf_agent.parent_completion_factories import configured_parent_completion

    configured = configured_parent_completion(
        {
            "policies": {
                "quoted": {
                    "gate": {
                        "adapter": "receipt-rules",
                        "config": {
                            "rules": [{"id": "evidence", "member_path": ["n"], "tool": "quote"}]
                        },
                    },
                    "executor_stage": {
                        "adapter": "executor",
                        "config": {"executor": "audit", "config": {"max_total": 6}},
                    },
                    "verifier_budget": 2,
                }
            }
        }
    )
    assert (
        configured["quoted"].executor_stage.identity
        == r.ExecutorParentVerificationStage("audit", config={"max_total": 6}).identity
    )


def test_local_pending_executor_verifier_keeps_approval_on_reopen(tmp_path):
    async def run():
        spec, options, earlier = selected(required_approval=True)
        path = tmp_path / "execution.sqlite"
        with r.LocalEngine(r.SQLiteStore(path), **options) as engine:
            run_id = engine.submit(spec, TASK, budget=20, command_id="original").run_id
            paused = await engine.drive(run_id)
            assert paused.state == "waiting_approval"
            assert earlier.calls == []
            verifier = engine._authorized(run_id)["parent_completion_stages"]["r0"]["child_run_id"]
            (pending,) = engine._authorized(verifier)["actions"]
        spec, options, recovered = selected(required_approval=True)
        with r.LocalEngine(r.SQLiteStore(path), **options) as engine:
            assert engine.submit(spec, TASK, budget=20, command_id="original").run_id == run_id
            assert engine._authorized(verifier)["actions"] == [pending]
            grant = (verifier, pending["id"], pending["digest"])
            first = engine.approve(*grant, command_id="approved")
            assert engine.approve(*grant, command_id="approved") == first
            assert (await engine.drive(run_id)).state == "succeeded"
            assert len(recovered.calls) == 1
            assert recovered.calls[0][2] == pending["id"]

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize(
    "kind,mode,outcome",
    [
        ("team", "plain", "succeeded"),
        ("dynamic", "plain", "failed"),
        ("team", "sqlite", "succeeded"),
        ("team", "deployment", "succeeded"),
        ("team", "plain", "cancelled"),
    ],
)
def test_temporal_executor_verifier_recovers_its_original_approval(tmp_path, kind, mode, outcome):
    from relf_agent.temporal_session_state import workflow_id

    opt = {"limit": 5 if outcome == "failed" else 6, "required_approval": True}
    spec, options, audit = selected(kind, **opt)
    store = r.SQLiteMemory(tmp_path / "session.sqlite") if mode == "sqlite" else None
    if mode != "plain":
        options.update(enable_sessions=True, enable_workflow_node_sessions=True)
    if store is not None:
        options.update(external(store))

    async def run():
        backend = "deployment" if mode == "deployment" else "ordinary"
        async with host(tmp_path, backend, options) as (client, engine, worker, system):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                ref = None
                if mode == "plain":
                    task = await runtime.submit(spec, TASK, budget=20, command_id="one")
                else:
                    session = await runtime.open_session(spec, "audit", command_id="open")
                    ref = session.ref
                    if system is not None:
                        system.targets.add(workflow_id(ref.key))
                    task = await session.submit(TASK, budget=20, command_id="one")
                if system is not None:
                    system.targets.add(task.ref.run_id)
                first = await pause(task, 35)
                assert first["tool"] == "__relf_node__:audit"
                assert audit.calls == []
                inspection = await task.parent_completion()
                assert inspection.run_id == task.ref.run_id and inspection.policy == "quote"
                (pending_stage,) = inspection.revisions
                assert pending_stage.phase == "child_pending"
                assert pending_stage.gate_decision == "accept" and pending_stage.decision is None
                assert pending_stage.verifier_kind == "executor"
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                if ref is None:
                    same = await runtime.submit(spec, TASK, budget=20, command_id="one")
                else:
                    session = await runtime.aattach_session(ref)
                    same = await session.submit(TASK, budget=20, command_id="one")
                assert same.receipt == task.receipt
                assert await same.pending() == [first]
                assert (await same.parent_completion()).revisions == inspection.revisions
                verifier = await runtime.areference(pending_stage.verifier_run_id)
                assert verifier.release_digest == pending_stage.verifier_release_digest
                node = await runtime.aattach(r.RunRef.from_dict(first["ref"]))
                assert await node.parent_completion() is None
                if outcome == "cancelled":
                    await same.cancel(command_id="cancel")
                else:
                    args = (first["action_id"], first["digest"])
                    approval = await node.approve(*args, command_id="approve")
                    assert await node.approve(*args, command_id="approve") == approval
                final = (await same.wait(wait_timeout=45, terminal_only=True)).snapshot
                assert final.state == outcome, final
                if ref is not None:
                    await _eventually(session.status, lambda state: not state.busy, seconds=45)
                if system is not None:
                    await system.count(0)
                view = await engine._view(same.ref.run_id, "diagnostics")
                stage = view["parent_completion_stages"]["r0"]
                (completed_stage,) = (await same.parent_completion()).revisions
                verifier_id = stage["child_run_id"]
                assert completed_stage.verifier_run_id == verifier_id
                assert completed_stage.source_digest == pending_stage.source_digest
                assert len(stage["source"]["receipts"]) == 1
                if outcome == "cancelled":
                    assert stage["adopted_verdict"] is None and audit.calls == []
                    assert completed_stage.decision is None
                else:
                    assert len(audit.calls) == 1 and audit.calls[0][0] == stage["source"]
                    assert audit.calls[0][2] == first["action_id"]
                    assert stage["adopted_verdict"]["status"] == (
                        "accept" if outcome == "succeeded" else "reject"
                    )
                    assert completed_stage.decision == stage["adopted_verdict"]["status"]
                    assert (
                        list(completed_stage.evidence_ids)
                        == stage["adopted_verdict"]["evidence_ids"]
                    )
                if store is not None:
                    assert store.read(engine.scope, ref.key.storage_key)[0] == 1
                if outcome == "succeeded":
                    assert final.result == {"total": 6}
                if mode == "plain" and kind == "team" and outcome == "succeeded":
                    import httpx

                    from relf_agent.a2a import A2AApplication, A2AClient

                    async def authenticate(_headers):
                        return engine.scope

                    inbox = r.SQLiteInbox(tmp_path / "inspection-inbox.sqlite")
                    try:
                        app = A2AApplication(
                            engine_for_scope=lambda scope: engine,
                            spec=spec,
                            inbox=inbox,
                            authenticate=authenticate,
                            url="http://test/rpc",
                            enable_parent_completion=True,
                        )
                        async with httpx.AsyncClient(
                            transport=httpx.ASGITransport(app=app)
                        ) as transport:
                            remote = A2AClient("http://test/rpc", client=transport)
                            try:
                                read = await remote.get_parent_completion(same.ref.run_id)
                                assert read.revisions == (completed_stage,)
                            finally:
                                await remote.aclose()
                    finally:
                        inbox.close()
                histories = {
                    "parent": same.ref.run_id,
                    "verifier": verifier_id,
                    "node": node.ref.run_id,
                }
                if ref is not None:
                    histories["session"] = workflow_id(ref.key)
                for name, run_id in histories.items():
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json(), encoding="utf-8")

    try:
        asyncio.run(asyncio.wait_for(run(), 150))
    finally:
        if store is not None:
            store.store.close()
