"""Recovery nodes bind original, settled write evidence and use fresh approvals."""

import asyncio
import os
import sqlite3
import uuid
from contextlib import closing
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_graph_failure_routes import Provider


def graph():
    return r.GraphWorkflowSpec(
        "reservation-compensation",
        [
            r.GraphNode("reserve", executor="reserve"),
            r.GraphNode(
                "verify",
                agent=r.AgentSpec("primary", "Verify", provider="primary"),
                depends_on=("reserve",),
                input=r.ValueRef("reserve"),
            ),
            r.GraphNode(
                "release",
                executor="release",
                depends_on=("verify", "reserve"),
                on_failure_of="verify",
                compensates="reserve",
                input=r.InputMap({"original": r.ValueRef("$effect")}),
            ),
        ],
    )


def test_compensation_declaration_is_pinned_in_graph_plan():
    definition = graph()
    assert r.GraphWorkflowSpec.from_dict(definition.to_dict()).to_dict() == definition.to_dict()
    plan = r.StaticWorkflowCompiler().compile(definition).to_dict()
    assert plan["schema_version"] == 6 and plan["nodes"][2]["compensates"] == "reserve"
    with pytest.raises(ValidationError):
        r.GraphNode("bad", executor="release", depends_on=("reserve",), compensates="reserve")
    original, verify, release = definition.nodes
    incomplete = replace(release, input=r.ValueRef("$effect", ("effect_key",)))
    with pytest.raises(ValidationError, match="complete confirmed effect"):
        r.GraphWorkflowSpec("incomplete-evidence", [original, verify, incomplete])


class LedgerNode:
    def __init__(self, path, operation, *, lose_response=False):
        self.path, self.operation, self.lose_response = path, operation, lose_response
        self.identity = {
            "kind": "reservation-compensation-fixture",
            "operation": operation,
            "lose_response": lose_response,
        }

    async def execute(self, input, config, context):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("CREATE TABLE IF NOT EXISTS events (effect TEXT PRIMARY KEY, kind TEXT)")
            if self.operation == "release":
                source = input["original"]
                assert source["node_id"] == "reserve"
                assert source["result"] == {"reservation": "order-71"}
                assert context.effect_key != source["effect_key"]
                assert conn.execute(
                    "SELECT kind FROM events WHERE effect = ?", (source["effect_key"],)
                ).fetchone() == ("reserve",)
            conn.execute(
                "INSERT OR IGNORE INTO events VALUES (?, ?)", (context.effect_key, self.operation)
            )
        if self.lose_response:
            raise RuntimeError("test lost write result")
        return (
            {"reservation": "order-71"}
            if self.operation == "reserve"
            else {"status": "compensated"}
        )


def effects(path):
    if not path.exists():
        return []
    with closing(sqlite3.connect(path)) as conn:
        return [kind for (kind,) in conn.execute("SELECT kind FROM events ORDER BY rowid")]


def components(path, *, approval=True, lose_response=False):
    nodes = r.NodeExecutorRegistry()
    for name in ("reserve", "release"):
        nodes.register(
            r.NodeExecutorSpec(
                name,
                name,
                effect="idempotent_write",
                requires_approval=approval and name == "release",
            ),
            LedgerNode(path, name, lose_response=lose_response and name == "reserve"),
        )
    return {
        "providers": {"primary": Provider("primary", [], "failure")},
        "tools": r.ToolRegistry(),
        "workflow_executors": nodes,
    }


@pytest.mark.parametrize(
    ("lose_response", "approve"), [(False, True), (False, False), (True, True)]
)
def test_local_compensation_waits_for_effect_then_keeps_approval_on_reopen(
    tmp_path, lose_response, approve
):
    async def run():
        path, db = tmp_path / "business.sqlite", tmp_path / "execution.sqlite"
        options = components(path, lose_response=lose_response)
        with r.LocalEngine(r.SQLiteStore(db), **options) as original:
            handle = original.submit(graph(), {}, command_id="submit")
            paused = await original.drive(handle.run_id)
            assert effects(path) == ["reserve"]
            if lose_response:
                assert paused.state == "waiting_reconciliation", paused.error
                assert not paused.pending and len(paused.actions) == 1
                return
            assert paused.state == "waiting_approval", paused.error
            (target,) = paused.pending
            reserve = next(action for action in paused.actions if action.get("node") == 0)
            effect = target["arguments"]["input"]["original"]
            assert effect["action_id"] == reserve["id"]
            assert effect["effect_key"] == reserve["effect_key"]
            assert effect["result"] == reserve["result"]
        with r.LocalEngine(r.SQLiteStore(db), **options) as restored:
            args = (handle.run_id, target["action_id"], target["digest"])
            receipt = restored.approve(*args, command_id="decision", approved=approve)
            assert restored.approve(*args, command_id="decision", approved=approve) == receipt
            result = await restored.drive(handle.run_id)
            if not approve:
                assert result.state == "failed" and result.error == {"code": "approval_rejected"}
                assert effects(path) == ["reserve"]
                return
            assert result.state == "succeeded" and result.result["release"] == {
                "status": "compensated"
            }, result.error
            assert effects(path) == ["reserve", "release"]

    asyncio.run(asyncio.wait_for(run(), timeout=20))


def test_local_compensation_requires_original_approval_gate(tmp_path):
    path = tmp_path / "business.sqlite"
    with r.LocalEngine(
        r.SQLiteStore(tmp_path / "executor.sqlite"), **components(path, approval=False)
    ) as engine:
        with pytest.raises(ValidationError, match="approval"):
            engine.submit(graph(), {}, command_id="submit")
    assert not effects(path)


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS") or not os.getenv("RALF_TEST_POSTGRES_DSN"),
    reason="requires actual Temporal Service and PostgreSQL EffectJournal",
)
@pytest.mark.parametrize("lose_response", [False, True])
def test_temporal_compensation_pins_confirmed_write_through_worker_switch(tmp_path, lose_response):
    async def run():
        from temporalio.client import Client

        from relf_agent.temporal_journal import PostgresEffectJournal

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "compensation-" + uuid.uuid4().hex
        scope = r.Scope("workflow-compensation", queue)
        path = tmp_path / "business.sqlite"
        journal = await PostgresEffectJournal.connect(
            os.environ["RALF_TEST_POSTGRES_DSN"], backend_id=queue
        )
        try:
            await journal.initialize()
            execution = r.TemporalRuntime(
                **components(path, lose_response=lose_response),
                journal=journal,
                tool_execution=r.ToolExecutionOwner(version="compensation-1", max_calls=4),
            )
            engine = r.TemporalEngine(
                client,
                task_queue=queue,
                scope=scope,
                release=execution.orchestration_release,
                activity_timeout=10,
            )
            try:
                async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as host:
                        root = await host.create_agent(graph()).submit({}, command_id="submit")
                        ref = root.ref
                        paused = (await root.wait(wait_timeout=25)).snapshot
                        assert effects(path) == ["reserve"], (paused.state, paused.error)
                        (target,) = await root.pending()
                        if lose_response:
                            assert paused.state in {"waiting_reconciliation", "outcome_unknown"}, (
                                paused.error
                            )
                            assert target["kind"] == "reconciliation"
                            report = await root.diagnostics()
                            assert [c["member"] for c in report.workflow["children"]] == ["reserve"]
                        else:
                            assert paused.state == "waiting_approval", paused.error
                async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as host:
                        root = await host.aattach(ref)
                        assert await root.pending() == [target]
                        if lose_response:
                            source = await host.aattach(r.RunRef.from_dict(target["ref"]))
                            (uncertain,) = (await source.status()).actions
                            with closing(sqlite3.connect(path)) as conn:
                                assert conn.execute(
                                    "SELECT kind FROM events WHERE effect = ?",
                                    (uncertain["effect_key"],),
                                ).fetchone() == ("reserve",)
                            await source.reconcile(
                                uncertain["id"],
                                {"reservation": "order-71"},
                                command_id="confirm-original",
                            )
                            async with asyncio.timeout(22):
                                while (await root.status()).state != "waiting_approval":  # noqa: ASYNC110 -- observe durable parent adoption
                                    await asyncio.sleep(0.05)
                            (target,) = await root.pending()
                        original = target["arguments"]["input"]["original"]
                        (write,) = (await engine.status(original["run_id"])).actions
                        assert original["action_id"] == write["id"]
                        assert original["effect_key"] == write["effect_key"]
                        assert original["result"] == write["result"]
                        owner = await host.aattach(r.RunRef.from_dict(target["ref"]))
                        args = (target["action_id"], target["digest"])
                        receipt = await owner.approve(*args, command_id="approve")
                        assert await owner.approve(*args, command_id="approve") == receipt
                        done = (await root.wait(wait_timeout=25, terminal_only=True)).snapshot
                        assert done.state == "succeeded" and done.result["release"] == {
                            "status": "compensated"
                        }, done.error
                        assert effects(path) == ["reserve", "release"]
                        report = await root.diagnostics()
                    for run_id in [
                        ref.run_id,
                        *(item["run_id"] for item in report.workflow["children"]),
                    ]:
                        history = await client.get_workflow_handle(run_id).fetch_history()
                        (tmp_path / f"{run_id}.json").write_text(history.to_json())
                        await r.replay_temporal_history(history, namespace=client.namespace)
            finally:
                await engine.aclose()
        finally:
            await journal.aclose()

    asyncio.run(asyncio.wait_for(run(), timeout=80))
