"""Actual original Temporal Worker/History with selected persistent Artifact targets."""

import asyncio
import json
import os
import traceback
import uuid
from contextlib import AsyncExitStack

import pytest

import relf_agent as r
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_activities import TemporalRuntime

from .temporal_failure_evidence import preserve_failure
from .test_artifact_binding_execution import Reader, definition

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)


@pytest.mark.parametrize("backend_kind", ["sqlite", "file"])
@pytest.mark.parametrize("kind", ["agent", "sequence", "graph", "team", "dynamic", "nested"])
def test_actual_artifact_member_targets_approval_restart_replay(
    tmp_path, monkeypatch, kind, backend_kind
):
    verify_artifact_restart(tmp_path, monkeypatch, kind, backend_kind)


def test_actual_artifact_plan_timeout_waits_for_end_then_retries(tmp_path, monkeypatch):
    verify_artifact_restart(tmp_path, monkeypatch, "team", "sqlite", lose_plan_reply=True)


def verify_artifact_restart(tmp_path, monkeypatch, kind, backend_kind, *, lose_plan_reply=False):
    from temporalio import activity

    from relf_agent import temporal_activities

    queue = "artifact-bindings-" + uuid.uuid4().hex
    scope = r.Scope("artifact-tests", queue)
    observed, puts = [], []
    activity_errors = {}
    timed_out_plans = []
    original_code = temporal_activities._code

    def record_error(exc, default):
        if activity.in_activity():
            info = activity.info()
            if info.task_queue == queue:
                activity_errors.setdefault(info.workflow_id, []).append(
                    {
                        "activity_id": info.activity_id,
                        "activity_type": info.activity_type,
                        "attempt": info.attempt,
                        "traceback": "".join(traceback.format_exception(exc)),
                    }
                )
        return original_code(exc, default)

    monkeypatch.setattr(temporal_activities, "_code", record_error)

    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])

        async def require_state(engine, snapshot, expected):
            if snapshot.state != expected:
                await preserve_failure(
                    client,
                    engine,
                    tmp_path / "temporal-failure",
                    snapshot.run_id,
                    child_id=(snapshot.error or {}).get("run_id"),
                    activity_errors=activity_errors,
                )
            assert snapshot.state == expected, snapshot

        handle = None
        for _stage in range(3):
            base_cls = r.SQLiteArtifactStore if backend_kind == "sqlite" else r.FileArtifactStore

            class Recorded(base_cls):
                def put(self, *args, **kwargs):
                    receipt = super().put(*args, **kwargs)
                    puts.append(receipt.artifact_id)
                    # Lose the return only after the physical content is committed.
                    raise RuntimeError("test receipt lost after original durable write")

            stores = {
                name: Recorded(tmp_path / (name + ".artifacts"), backend_id=name)
                for name in ("alpha", "beta")
            }
            original = r.InMemoryArtifactStore(backend_id="original")
            catalog = r.BindingCatalog(scope=scope)
            for name, store in stores.items():
                catalog.register(
                    "artifacts",
                    name,
                    "1",
                    r.ArtifactBindingResource(
                        store, version="1", namespaces=[name], default_namespace=name
                    ),
                )
            tools = r.ToolRegistry()

            def lookup(args, ctx):
                observed.append(ctx.run_id)
                return "EVIDENCE" * 1600

            tools.register(
                r.ToolSpec(
                    "lookup",
                    "Read",
                    {"type": "object"},
                    effect="read_only",
                    requires_approval=True,
                    cost=0,
                ),
                lookup,
            )
            execution = TemporalRuntime(
                providers={"default": Reader()},
                tools=tools,
                context_builder=r.ManagedDataContext(
                    original, scope=scope, tool_result_chars=1024, preview_chars=64
                ),
                binding_catalog=catalog,
                context_reads=True,
            )
            engine = TemporalEngine(
                client,
                task_queue=queue,
                release=execution.orchestration_release,
                scope=scope,
                activity_timeout=5,
                drive_timeout=30,
            )
            if lose_plan_reply and _stage == 1:
                original_manage_context = TemporalRuntime.manage_context

                async def delay_beta_plan_reply(
                    runtime,
                    request,
                    *,
                    dispatch_guard=None,
                    on_end=None,
                    manage_context=original_manage_context,
                ):
                    if (
                        not getattr(runtime, "_selected_host", None)
                        or timed_out_plans
                        or request["phase"] != "plan"
                        or request["step"]["name"] != "beta"
                    ):
                        return await manage_context(
                            runtime, request, dispatch_guard=dispatch_guard, on_end=on_end
                        )
                    run_id, action_id = request["run_id"], request["action_id"]
                    timed_out_plans.append((run_id, action_id))
                    end_reported = asyncio.Event()

                    async def report_end_after_timeout(proof):
                        workflow = client.get_workflow_handle(run_id)
                        try:
                            async with asyncio.timeout(15):
                                while True:
                                    history = await workflow.fetch_history()
                                    scheduled = {
                                        event.event_id
                                        for event in history.events
                                        if event.HasField(
                                            "activity_task_scheduled_event_attributes"
                                        )
                                        and event.activity_task_scheduled_event_attributes.activity_id
                                        == action_id
                                    }
                                    if any(
                                        event.HasField("activity_task_timed_out_event_attributes")
                                        and event.activity_task_timed_out_event_attributes.scheduled_event_id
                                        in scheduled
                                        for event in history.events
                                    ):
                                        break
                                    await asyncio.sleep(0.1)
                            await on_end(proof)
                        finally:
                            end_reported.set()

                    response = await manage_context(
                        runtime,
                        request,
                        dispatch_guard=dispatch_guard,
                        on_end=report_end_after_timeout,
                    )
                    await end_reported.wait()
                    return response

                monkeypatch.setattr(TemporalRuntime, "manage_context", delay_beta_plan_reply)
            context_drained = True

            async def drain_context(runtime):
                nonlocal context_drained
                await runtime.close_context_execution()
                context_drained = True

            try:
                async with AsyncExitStack() as worker:
                    await worker.enter_async_context(
                        build_temporal_worker(client, task_queue=queue, runtime=execution)
                    )
                    context_drained = False
                    worker.push_async_callback(drain_context, execution)
                    current = await engine.submit(
                        definition(kind), "read", command_id="s", budget=64
                    )
                    if handle is None:
                        handle = current
                        # A parallel graph can surface one approval while its sibling
                        # still awaits model dispatch admission on this Worker.
                        async with asyncio.timeout(20):
                            done = await engine.drive(handle.run_id, wait_seconds=20)
                            if kind == "graph":
                                while done.state == "waiting_approval" and len(done.pending) < 2:
                                    await asyncio.sleep(0.05)
                                    done = await engine.status(handle.run_id)
                        await require_state(engine, done, "waiting_approval")
                        if kind == "graph":
                            assert len(done.pending) == 2
                            assert len({item["run_id"] for item in done.pending}) == 2
                        assert not observed, done
                    else:
                        assert current == handle
                        deadline = asyncio.get_running_loop().time() + 30
                        while True:
                            done = await engine.drive(handle.run_id, wait_seconds=20)
                            if done.state in {"succeeded", "failed", "cancelled"}:
                                break
                            for item in done.pending:
                                target = item.get("run_id", handle.run_id)
                                receipt = await engine.approve(
                                    target,
                                    item["action_id"],
                                    item["digest"],
                                    command_id="approve-" + item["action_id"],
                                )
                                assert (
                                    await engine.approve(
                                        target,
                                        item["action_id"],
                                        item["digest"],
                                        command_id="approve-" + item["action_id"],
                                    )
                                    == receipt
                                )
                            assert asyncio.get_running_loop().time() < deadline, (
                                "Parent approval observation did not converge",
                                done,
                                await engine.diagnostics(handle.run_id),
                            )
                            await asyncio.sleep(0.05)
                        await require_state(engine, done, "succeeded")
                        runs = [handle.run_id]
                        verified = []
                        for identifier in runs:
                            diagnostics = await engine.diagnostics(identifier)
                            workflow = diagnostics.workflow or {}
                            runs.extend(child["run_id"] for child in workflow.get("children", []))
                            verified.extend(await engine.context_artifacts(identifier))
                            await replay_temporal_history(
                                await client.get_workflow_handle(identifier).fetch_history(),
                                namespace=client.namespace,
                            )
                        expected = ["alpha"] if kind == "agent" else ["alpha", "beta"]
                        assert (
                            sorted(item["intent"]["reference"]["backend_id"] for item in verified)
                            == expected
                        )
                        for item in verified:
                            raw = item["intent"]["reference"]
                            assert (
                                item["status"] == "verified"
                                and raw["namespace"] == raw["backend_id"]
                            )
                            assert (
                                json.loads(
                                    stores[raw["backend_id"]].get(
                                        scope, r.ArtifactReference.from_dict(raw)
                                    )
                                )
                                == "EVIDENCE" * 1600
                            )
            finally:
                if context_drained:
                    await engine.aclose()
                    for store in stores.values():
                        store.close()
                    original.close()
        assert len(observed) == len(puts) == (1 if kind == "agent" else 2)

    asyncio.run(asyncio.wait_for(run(), timeout=180))


def test_actual_explicit_disabled_only_without_unused_artifact_resource(tmp_path):
    queue = "artifact-disabled-" + uuid.uuid4().hex
    scope = r.Scope("artifact-tests", queue)

    class NoIO(r.InMemoryArtifactStore):
        def put(self, *args, **kwargs):
            raise AssertionError("Disabled offload must not write its original store")

        def get(self, *args, **kwargs):
            raise AssertionError("Disabled offload must not read its original store")

    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        original = NoIO(backend_id="disabled-origin")
        tools = r.ToolRegistry()
        calls = []

        def lookup(args, context):
            calls.append(context.run_id)
            return "EVIDENCE" * 1600

        tools.register(
            r.ToolSpec("lookup", "Read", {"type": "object"}, effect="read_only", cost=0),
            lookup,
        )
        runtime = TemporalRuntime(
            providers={"default": Reader()},
            tools=tools,
            context_builder=r.ManagedDataContext(
                original, scope=scope, tool_result_chars=1024, preview_chars=64
            ),
            binding_catalog=r.BindingCatalog(scope=scope),
            artifact_bindings=True,
            context_reads=True,
        )
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.manifest,
            scope=scope,
            activity_timeout=5,
            drive_timeout=30,
        )
        spec = r.AgentDefinition(
            r.AgentSpec("disabled", "Read", tools=["lookup"], max_context_chars=40000),
            r.AgentBindingDescriptor(artifacts=r.BindingSelection.disabled()),
        )
        async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
            try:
                handle = await engine.submit(spec, "read", command_id="s", budget=32)
                done = await engine.drive(handle.run_id)
                assert done.state == "succeeded", done
                assert calls == [handle.run_id] and not original._records
                assert await engine.context_artifacts(handle.run_id) == []
                assert (await engine.diagnostics(handle.run_id)).workflow["quiescent"]
                await replay_temporal_history(
                    await client.get_workflow_handle(handle.run_id).fetch_history(),
                    namespace=client.namespace,
                )
            finally:
                await runtime.close_context_execution()
                await engine.aclose()
                original.close()

    asyncio.run(asyncio.wait_for(run(), 90))
