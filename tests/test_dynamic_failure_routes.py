"""Dynamic plans pin failure alternatives to the original executed revision."""

import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_graph_failure_routes import NOTICE, Provider, source_and_fallback


def proposal(*, patched=False, new_source=False, schema_failure=False):
    nodes = [
        r.DAGNode(
            "primary",
            "primary",
            output_schema={"type": "integer"} if schema_failure else None,
        ),
        r.DAGNode(
            "fallback",
            "fallback",
            depends_on=("primary",),
            on_failure_of="primary",
            input=r.ValueRef("$failure"),
        ),
    ]
    if new_source:
        nodes.append(
            r.DAGNode(
                "second-fallback",
                "fallback",
                depends_on=("fallback",),
                on_failure_of="fallback",
                input=r.ValueRef("$failure"),
            )
        )
    result = r.ValueRef("fallback")
    return r.DAGProposal(nodes, output=r.InputMap({"review": result}) if patched else result)


def test_failure_routes_are_explicit_in_the_proposal_and_model_schema():
    item = proposal()
    assert r.DAGProposal.from_dict(item.to_dict()).to_dict() == item.to_dict()
    plan = r.StaticWorkflowCompiler().compile(item.graph())
    assert plan.identity["schema_version"] == 6
    default = r.ModelDAGPlanner().agent.output_schema["oneOf"][0]
    selected = r.ModelDAGPlanner(failure_routes=True).agent.output_schema["oneOf"][0]
    assert "on_failure_of" not in default["properties"]["nodes"]["items"]["properties"]
    assert selected["properties"]["nodes"]["items"]["properties"]["on_failure_of"] == {
        "type": "string"
    }
    r.ComponentRegistry().prepare(
        "planners", {"adapter": "dag-model", "config": {"failure_routes": True}}
    )
    with pytest.raises(ValidationError, match="boolean"):
        r.ModelDAGPlanner(failure_routes="true")


def test_patch_protects_a_dispatched_failure_source_and_retains_plan_mode():
    original = proposal().to_dict()
    rewritten = proposal(new_source=True)
    with pytest.raises(ValidationError, match="dispatched failure"):
        rewritten.validate_failure_patch(original, {"primary", "fallback"})
    rewritten.validate_failure_patch(original, {"primary"})
    with pytest.raises(ValidationError, match="failure route mode"):
        r.DAGProposal([r.DAGNode("primary", "primary")]).validate_failure_patch(original, set())


class PlanningProvider:
    def __init__(self, requested, *, schema_failure=False):
        self.requested = requested
        self.schema_failure = schema_failure
        self.identity = {
            "kind": "failure-route-planner-fixture",
            "version": "1",
            "schema_failure": schema_failure,
        }

    async def complete(self, messages, tools):
        assert not tools
        self.requested.append("planned")
        return r.ModelResponse(output=proposal(schema_failure=self.schema_failure).to_dict())


def definition(*, primary_tools=(), concurrency=1):
    return r.DynamicWorkflowSpec(
        "fallback-dag",
        {
            "primary": r.AgentSpec("primary", "Read", primary_tools, provider="primary"),
            "fallback": r.AgentSpec("fallback", "Fallback", ("approve_read",)),
        },
        planner="dag-model",
        plan_mode="dag",
        max_steps=7,
        max_concurrency=concurrency,
    )


async def patch(engine, handle, *, remote, schema_failure=False):
    async def apply(selected, command_id):
        receipt = engine.patch_plan(
            handle.ref.run_id, selected, expected_plan_revision=0, command_id=command_id
        )
        return await receipt if remote else receipt

    with pytest.raises(ValidationError):
        await apply(proposal(new_source=True, schema_failure=schema_failure), "reclassify")
    receipt = await apply(proposal(patched=True, schema_failure=schema_failure), "patch")
    assert receipt.outcome["plan_revision"] == 1
    assert await apply(proposal(patched=True, schema_failure=schema_failure), "patch") == receipt
    return receipt


def runtime_options(visits, effects, requested, *, enabled=True, schema_failure=False):
    options = source_and_fallback(visits, effects)
    options["providers"]["planner"] = PlanningProvider(requested, schema_failure=schema_failure)
    if schema_failure:
        options["providers"]["primary"] = Provider("primary", visits, "success")
    options["planners"] = {
        "dag-model": r.ModelDAGPlanner(provider="planner", failure_routes=enabled)
    }
    return options


@pytest.mark.parametrize(
    ("cancel", "schema_failure"), [(False, False), (True, False), (False, True)]
)
def test_local_model_failure_route_restores_original_fallback_after_patch(
    tmp_path, cancel, schema_failure
):
    async def run():
        visits, effects, requested = [], [], []
        options = runtime_options(visits, effects, requested, schema_failure=schema_failure)
        db = tmp_path / "run.sqlite"
        engine = r.LocalEngine(r.SQLiteStore(db), **options)
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(definition()).submit({}, command_id="submit")
            waiting = (await handle.wait(wait_timeout=5)).snapshot
            assert waiting.state == "waiting_approval", waiting.error
            ref = handle.ref
            (pending,) = await handle.pending()
            await patch(engine, handle, remote=False, schema_failure=schema_failure)
            assert requested == ["planned"] and not effects
        async with r.Runtime(r.LocalEngine(r.SQLiteStore(db), **options), owned=True) as host:
            handle = await host.aattach(ref)
            assert await handle.pending() == [pending]
            if cancel:
                await handle.cancel(command_id="cancel")
            else:
                owner = await host.aattach(r.RunRef.from_dict(pending["ref"]))
                args = (pending["action_id"], pending["digest"])
                receipt = await owner.approve(*args, command_id="decision")
                assert await owner.approve(*args, command_id="decision") == receipt
            done = (await handle.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert (done.state, done.result) == (
                ("cancelled", None) if cancel else ("succeeded", {"review": NOTICE})
            )
            assert [name for name, _ in visits] == (
                ["primary", "default"] if cancel else ["primary", "default", "default"]
            )
            assert len(effects) == int(not cancel) and requested == ["planned"]
            report = await handle.diagnostics()
            source = next(c for c in report.workflow["children"] if c["member"] == "primary")
            assert source["state"] == ("succeeded" if schema_failure else "failed")
            assert report.workflow["dag"]["nodes"]["primary"]["failure"] == NOTICE

    asyncio.run(asyncio.wait_for(run(), 20))


def test_local_failure_route_leaves_unknown_model_outcome_with_original_child(tmp_path):
    async def run():
        visits, effects, requested = [], [], []
        options = runtime_options(visits, effects, requested)
        options["providers"]["primary"] = Provider("primary", visits, "unknown")
        with r.LocalEngine(r.SQLiteStore(tmp_path / "unknown.sqlite"), **options) as engine:
            handle = engine.submit(definition(), {}, command_id="submit")
            snapshot = await engine.drive(handle.run_id)
            assert snapshot.state == "waiting_reconciliation", snapshot.error
            assert [name for name, _ in visits] == ["primary"] and not effects
            assert requested == ["planned"]

    asyncio.run(asyncio.wait_for(run(), 20))


def test_local_model_cannot_declare_route_without_opt_in(tmp_path):
    async def run():
        visits, effects, requested = [], [], []
        options = runtime_options(visits, effects, requested, enabled=False)
        with r.LocalEngine(r.SQLiteStore(tmp_path / "disabled.sqlite"), **options) as engine:
            handle = engine.submit(definition(), {}, command_id="submit")
            snapshot = await engine.drive(handle.run_id)
            assert snapshot.state == "failed" and not visits and not effects
            assert requested == ["planned"]

    asyncio.run(asyncio.wait_for(run(), 20))


def test_local_dynamic_failure_route_rejects_write_source_before_dispatch(tmp_path):
    async def run():
        visits, effects, requested = [], [], []
        options = runtime_options(visits, effects, requested)

        @options["tools"].tool(effect="idempotent_write", requires_approval=True)
        async def write() -> str:
            raise AssertionError("A failure source cannot dispatch a write")

        with r.LocalEngine(r.SQLiteStore(tmp_path / "write.sqlite"), **options) as engine:
            handle = engine.submit(definition(primary_tools=("write",)), {}, command_id="submit")
            snapshot = await engine.drive(handle.run_id)
            assert snapshot.state == "failed" and snapshot.error == {"code": "validation_error"}
            assert requested == ["planned"] and not visits and not effects

    asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)
@pytest.mark.parametrize(
    ("cancel", "schema_failure"), [(False, False), (True, False), (False, True)]
)
def test_temporal_dag_failure_route_pins_original_model_plan_and_replays(
    tmp_path, cancel, schema_failure
):
    async def run():
        from temporalio.client import Client

        visits, effects, requested = [], [], []
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "dynamic-fallback-" + uuid.uuid4().hex
        execution = r.TemporalRuntime(
            **runtime_options(visits, effects, requested, schema_failure=schema_failure)
        )
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("dynamic-fallback", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    root = await host.create_agent(definition(concurrency=2)).submit(
                        {}, command_id="submit"
                    )
                    result = (await root.wait(wait_timeout=20)).snapshot
                    assert result.state == "waiting_approval", result.error
                    (pending,) = await root.pending()
                    ref = root.ref
                    patch_receipt = await patch(
                        engine, root, remote=True, schema_failure=schema_failure
                    )
                    assert requested == ["planned"] and not effects
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    root = await host.aattach(ref)
                    assert (
                        await engine.patch_plan(
                            ref.run_id,
                            proposal(patched=True, schema_failure=schema_failure),
                            expected_plan_revision=0,
                            command_id="patch",
                        )
                        == patch_receipt
                    )
                    assert await root.pending() == [pending]
                    if cancel:
                        await root.cancel(command_id="cancel")
                    else:
                        owner = await host.aattach(r.RunRef.from_dict(pending["ref"]))
                        args = (pending["action_id"], pending["digest"])
                        receipt = await owner.approve(*args, command_id="approve")
                        assert await owner.approve(*args, command_id="approve") == receipt
                    terminal = (await root.wait(wait_timeout=25, terminal_only=True)).snapshot
                    assert (terminal.state, terminal.result) == (
                        ("cancelled", None) if cancel else ("succeeded", {"review": NOTICE})
                    ), terminal.error
                    info = await root.diagnostics()
                    assert info.workflow["dag"]["nodes"]["primary"]["failure"] == NOTICE
                    source = next(c for c in info.workflow["children"] if c["member"] == "primary")
                    assert source["state"] == ("succeeded" if schema_failure else "failed")
                    assert len(effects) == int(not cancel) and requested == ["planned"]
                    assert [name for name, _ in visits] == (
                        ["primary", "default"] if cancel else ["primary", "default", "default"]
                    )
                for run_id in [ref.run_id, *(c["run_id"] for c in info.workflow["children"])]:
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{run_id}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), timeout=80))
