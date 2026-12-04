"""The default verifier consumes the original DAG result across both authorities."""

import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires real Temporal"
)

NODES = (
    r.DAGNode("inspect", "inspect"),
    r.DAGNode("summarize", "summarize", depends_on=("inspect",)),
)
OBJECT = r.InputMap(
    {"detail": r.ValueRef("inspect"), "summary": r.ValueRef("summarize"), "flag": r.Literal(False)}
)


class Planner:
    def __init__(self, output):
        self.output = output
        self.identity = {
            "kind": "dag-binding-fixture",
            "version": "1",
            "output": r.DAGProposal(NODES, output=output).to_dict()["output"],
        }

    async def plan(self, request, caller):
        return r.DAGProposal(NODES, output=self.output)


class Provider:
    def __init__(self, value, calls):
        self.value, self.calls = value, calls
        self.identity = {"kind": "dag-binding-fixture-provider", "version": "1", "value": value}

    async def complete(self, messages, tools):
        assert not tools
        self.calls.append(self.value)
        return r.ModelResponse(self.value)


def scenario(output, calls):
    members = {
        name: r.AgentSpec(name, "Return the original node result.", provider=name)
        for name in ("inspect", "summarize")
    }
    definition = r.DynamicWorkflowSpec(
        "result-binding",
        members,
        planner="result",
        plan_mode="dag",
        max_steps=2,
    )
    return definition, {
        "providers": {name: Provider(name, calls) for name in members},
        "tools": r.ToolRegistry(),
        "planners": {"result": Planner(output)},
    }


async def save_history(client, ref, output):
    history = await client.get_workflow_handle(ref.run_id).fetch_history()
    output.write_text(history.to_json(), encoding="utf-8")
    await r.replay_temporal_history(history, namespace=client.namespace)


@pytest.mark.parametrize(
    ("label", "output", "expected"),
    [
        ("object", OBJECT, {"detail": "inspect", "summary": "summarize", "flag": False}),
        ("ref", r.ValueRef("inspect"), "inspect"),
        ("null", r.Literal(None), None),
        ("array", r.InputList([r.ValueRef("inspect"), r.Literal(0)]), ["inspect", 0]),
        ("implicit", None, {"inspect": "inspect", "summarize": "summarize"}),
    ],
)
def test_real_dag_result_matches_the_local_binding(tmp_path, label, output, expected):
    async def run():
        from temporalio.client import Client

        local_calls, temporal_calls = [], []
        definition, options = scenario(output, local_calls)
        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **options), owned=True
        ) as host:
            root = await host.create_agent(definition).submit("run", command_id="start")
            local = (await root.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert local.state == "succeeded" and local.result == expected, local

        _, options = scenario(output, temporal_calls)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "dag-binding-" + uuid.uuid4().hex
        worker = r.TemporalRuntime(**options)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("dag-binding", queue),
            release=worker.orchestration_release,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                async with r.Runtime.from_temporal(engine) as host:
                    parent = await host.create_agent(definition).submit("run", command_id="start")
                    settled = (await parent.wait(wait_timeout=20, terminal_only=True)).snapshot
                    assert settled.state == "succeeded", settled
                    await save_history(client, parent.ref, tmp_path / f"{label}-dag-binding.json")
                    assert settled.result == expected == local.result, settled
                    assert temporal_calls == local_calls == ["inspect", "summarize"]
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 55))


def test_original_dag_result_is_frozen_while_verify_activity_is_waiting(tmp_path):
    async def run():
        from temporalio import activity
        from temporalio.client import Client
        from temporalio.worker import ActivityInboundInterceptor, Interceptor

        waiting, release = asyncio.Event(), asyncio.Event()

        class VerifyGate(ActivityInboundInterceptor):
            async def execute_activity(self, input):
                if (
                    activity.info().activity_type == "ralf.temporal.selection.v1"
                    and input.args[0]["kind"] == "verify"
                ):
                    waiting.set()
                    await release.wait()
                return await super().execute_activity(input)

        class Gate(Interceptor):
            def intercept_activity(self, next):
                return VerifyGate(next)

        calls = []
        definition, options = scenario(OBJECT, calls)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "dag-binding-freeze-" + uuid.uuid4().hex
        worker = r.TemporalRuntime(**options)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("dag-binding", queue),
            release=worker.orchestration_release,
        )
        try:
            async with r.build_temporal_worker(
                client, task_queue=queue, runtime=worker, interceptors=[Gate()]
            ):
                async with r.Runtime.from_temporal(engine) as host:
                    parent = await host.create_agent(definition).submit("run", command_id="start")
                    await asyncio.wait_for(waiting.wait(), 15)
                    try:
                        info = await parent.diagnostics()
                        assert info.workflow["stage"] == "verify"
                        patch = r.DAGProposal(NODES, output=r.Literal("changed aloud"))
                        for _ in range(2):
                            with pytest.raises(ValidationError):
                                await engine.patch_plan(
                                    parent.ref.run_id,
                                    patch,
                                    expected_plan_revision=0,
                                    command_id="late-edit",
                                )
                        now = await parent.diagnostics()
                        assert now.workflow["plan_revision"] == info.workflow["plan_revision"]
                    finally:
                        release.set()
                    settled = (await parent.wait(wait_timeout=20, terminal_only=True)).snapshot
                    assert settled.state == "succeeded" and settled.result == {
                        "detail": "inspect",
                        "summary": "summarize",
                        "flag": False,
                    }
                    assert calls == ["inspect", "summarize"]
                    await save_history(client, parent.ref, tmp_path / "frozen-dag-binding.json")
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 55))
