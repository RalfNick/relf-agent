"""A dynamic DAG compensates a settled managed write under the original approvals."""

import asyncio
import os
import sqlite3
import uuid
from contextlib import closing

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_workflow_compensation import components, effects


def proposal(*, patched=False, replacement=False):
    return r.DAGProposal(
        [
            r.DAGNode("reserve", "reserve"),
            r.DAGNode("verify", "verify", depends_on=("reserve",), input=r.ValueRef("reserve")),
            r.DAGNode(
                "release",
                "release",
                depends_on=("reserve", "verify"),
                on_failure_of="verify",
                compensates="reserve",
                input=r.InputMap(
                    {"original": r.ValueRef("$effect") if not replacement else r.ValueRef()}
                ),
            ),
        ],
        output=r.InputMap({"undo": r.ValueRef("release")}) if patched else r.ValueRef("release"),
    )


def test_dynamic_compensation_wire_and_model_opt_in():
    selected = proposal()
    assert r.DAGProposal.from_dict(selected.to_dict()).to_dict() == selected.to_dict()
    assert r.StaticWorkflowCompiler().compile(selected.graph()).identity["schema_version"] == 6
    default = r.ModelDAGPlanner().agent.output_schema["oneOf"][0]["properties"]["nodes"]["items"]
    enabled = r.ModelDAGPlanner(compensation=True).agent.output_schema["oneOf"][0]["properties"][
        "nodes"
    ]["items"]
    assert "compensates" not in default["properties"]
    assert {"on_failure_of", "compensates"} <= enabled["properties"].keys()
    r.ComponentRegistry().prepare(
        "planners", {"adapter": "dag-model", "config": {"compensation": True}}
    )
    with pytest.raises(ValidationError, match="complete confirmed effect"):
        proposal(replacement=True)


def test_compensation_patch_keeps_dispatched_write_sources():
    original = proposal().to_dict()
    updated = proposal().to_dict()
    updated["nodes"].insert(1, r.DAGNode("replacement-write", "reserve").to_dict())
    release = updated["nodes"][-1]
    release.update(compensates="replacement-write", depends_on=["replacement-write", "verify"])
    candidate = r.DAGProposal.from_dict(updated)
    with pytest.raises(ValidationError, match="dispatched write sources"):
        candidate.validate_compensation_patch(original, {"reserve"})
    candidate.validate_compensation_patch(original, set())


class PlanningProvider:
    identity = {"kind": "dynamic-compensation-fixture", "version": "1"}

    async def complete(self, messages, tools):
        assert not tools
        return r.ModelResponse(output=proposal().to_dict())


def member(name):
    return r.GraphWorkflowSpec(name, [r.GraphNode(name, executor=name)], output=r.ValueRef(name))


def definition(*, reserve=None):
    return r.DynamicWorkflowSpec(
        "dynamic-reservation",
        {
            "reserve": member("reserve") if reserve is None else reserve,
            "verify": r.AgentSpec("verify", "Verify the reservation", provider="primary"),
            "release": member("release"),
        },
        planner="compensation",
        plan_mode="dag",
        max_steps=8,
    )


def options(path, **kwargs):
    configured = components(path, **kwargs)
    configured["providers"]["planner"] = PlanningProvider()
    configured["planners"] = {
        "compensation": r.ModelDAGPlanner(provider="planner", compensation=True)
    }
    return configured


async def patch(engine, ref, *, remote):
    receipt = engine.patch_plan(
        ref.run_id, proposal(patched=True), expected_plan_revision=0, command_id="preserve"
    )
    if remote:
        receipt = await receipt
    assert receipt.outcome["plan_revision"] == 1
    return receipt


def test_local_dynamic_compensation_survives_patch_and_restart(tmp_path):
    async def run():
        path, db = tmp_path / "business.sqlite", tmp_path / "engine.sqlite"

        def engine():
            return r.LocalEngine(r.SQLiteStore(db), **options(path))

        original = engine()
        async with r.Runtime(original, owned=True) as host:
            root = await host.create_agent(definition()).submit({}, command_id="submit")
            paused = (await root.wait(wait_timeout=5)).snapshot
            assert paused.state == "waiting_approval", paused.error
            (approval,) = await root.pending()
            ref = root.ref
            receipt = await patch(original, ref, remote=False)
            assert effects(path) == ["reserve"]
        resumed = engine()
        async with r.Runtime(resumed, owned=True) as host:
            assert await patch(resumed, ref, remote=False) == receipt
            root = await host.aattach(ref)
            assert await root.pending() == [approval]
            owner = await host.aattach(r.RunRef.from_dict(approval["ref"]))
            args = (approval["action_id"], approval["digest"])
            accepted = await owner.approve(*args, command_id="approve")
            assert await owner.approve(*args, command_id="approve") == accepted
            done = (await root.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert done.state == "succeeded" and done.result == {
                "undo": {"status": "compensated"}
            }, done.error
            assert effects(path) == ["reserve", "release"]

    asyncio.run(asyncio.wait_for(run(), timeout=20))


def test_dynamic_compensation_refuses_an_agent_as_the_original_write_member(tmp_path):
    async def run():
        path = tmp_path / "business.sqlite"
        with r.LocalEngine(r.SQLiteStore(tmp_path / "engine.sqlite"), **options(path)) as engine:
            root = engine.submit(
                definition(reserve=r.AgentSpec("reserve", "Pretend to write", provider="primary")),
                {},
                command_id="submit",
            )
            state = await engine.drive(root.run_id)
            assert state.state == "failed" and state.error == {"code": "validation_error"}
            assert not effects(path)

    asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS") or not os.getenv("RALF_TEST_POSTGRES_DSN"),
    reason="requires actual Temporal Service and PostgreSQL EffectJournal",
)
@pytest.mark.parametrize("lose_response", [False, True])
def test_temporal_dynamic_compensation_keeps_nested_write_identity_after_patch(
    tmp_path, lose_response
):
    async def run():
        from temporalio.client import Client

        from relf_agent.temporal_journal import PostgresEffectJournal

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "dynamic-compensation-" + uuid.uuid4().hex
        path = tmp_path / "business.sqlite"
        journal = await PostgresEffectJournal.connect(
            os.environ["RALF_TEST_POSTGRES_DSN"], backend_id=queue
        )
        try:
            await journal.initialize()
            execution = r.TemporalRuntime(
                **options(path, lose_response=lose_response),
                journal=journal,
                tool_execution=r.ToolExecutionOwner(version="dynamic-compensation-1", max_calls=4),
            )
            engine = r.TemporalEngine(
                client,
                task_queue=queue,
                scope=r.Scope("dynamic-compensation", queue),
                release=execution.orchestration_release,
                activity_timeout=10,
            )
            try:
                async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as host:
                        root = await host.create_agent(definition()).submit({}, command_id="submit")
                        ref = root.ref
                        paused = (await root.wait(wait_timeout=25)).snapshot
                        assert effects(path) == ["reserve"], paused.error
                        (target,) = await root.pending()
                        if lose_response:
                            assert target["kind"] == "reconciliation"
                            assert paused.state in {"waiting_reconciliation", "outcome_unknown"}
                        else:
                            assert paused.state == "waiting_approval", paused.error
                        receipt = await patch(engine, ref, remote=True)
                async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as host:
                        root = await host.aattach(ref)
                        assert await patch(engine, ref, remote=True) == receipt
                        assert await root.pending() == [target]
                        if lose_response:
                            source = await host.aattach(r.RunRef.from_dict(target["ref"]))
                            (action,) = (await source.status()).actions
                            with closing(sqlite3.connect(path)) as conn:
                                assert conn.execute(
                                    "SELECT kind FROM events WHERE effect = ?",
                                    (action["effect_key"],),
                                ).fetchone() == ("reserve",)
                            await source.reconcile(
                                action["id"],
                                {"reservation": "order-71"},
                                command_id="confirm-original",
                            )
                            async with asyncio.timeout(22):
                                while (await root.status()).state != "waiting_approval":  # noqa: ASYNC110 -- durable observation
                                    await asyncio.sleep(0.05)
                            (target,) = await root.pending()
                        original = target["arguments"]["input"]["original"]
                        (write,) = (await engine.status(original["run_id"])).actions
                        assert original["action_id"] == write["id"]
                        assert original["effect_key"] == write["effect_key"]
                        assert original["result"] == write["result"]
                        owner = await host.aattach(r.RunRef.from_dict(target["ref"]))
                        args = (target["action_id"], target["digest"])
                        approved = await owner.approve(*args, command_id="approve")
                        assert await owner.approve(*args, command_id="approve") == approved
                        done = (await root.wait(wait_timeout=25, terminal_only=True)).snapshot
                        assert done.state == "succeeded" and done.result == {
                            "undo": {"status": "compensated"}
                        }, done.error
                        assert effects(path) == ["reserve", "release"]
                        report = await root.diagnostics()
                        assert (
                            report.workflow["dag"]["nodes"]["reserve"]["confirmed_effect"]
                            == original
                        )
                    descendants = []
                    for child in report.workflow["children"]:
                        descendants.append(child["run_id"])
                        descendants.extend(
                            c["run_id"] for c in child["observed_flow"].get("children", ())
                        )
                    for run_id in [ref.run_id, *descendants]:
                        history = await client.get_workflow_handle(run_id).fetch_history()
                        (tmp_path / f"{run_id}.json").write_text(history.to_json())
                        await r.replay_temporal_history(history, namespace=client.namespace)
            finally:
                await engine.aclose()
        finally:
            await journal.aclose()

    asyncio.run(asyncio.wait_for(run(), timeout=95))
