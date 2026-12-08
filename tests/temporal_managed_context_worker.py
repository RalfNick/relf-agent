"""Real Worker process fixture; no credentials or model network access."""

import asyncio
import os
import sqlite3
from contextvars import ContextVar
from pathlib import Path

from relf_agent import FileArtifactStore, Scope, SQLiteArtifactStore
from relf_agent.temporal import build_temporal_worker
from relf_agent.temporal_activities import TemporalRuntime
from tests.test_composite_data_context import Provider, registry
from tests.test_managed_data_context import context

_held_summary = ContextVar("held_summary", default=None)


def runtime(root, queue, *, artifact_backend="sqlite"):
    root = Path(root)
    with sqlite3.connect(root / "business.sqlite") as db:
        db.execute("CREATE TABLE IF NOT EXISTS calls (kind TEXT)")

    class Artifacts(FileArtifactStore if artifact_backend == "file" else SQLiteArtifactStore):
        block = False

        async def put(self, *args, **kwargs):
            return super().put(*args, **kwargs)

        async def get(self, *args, **kwargs):
            result = super().get(*args, **kwargs)
            if self.block:
                self.block = False
                (root / "model-artifact-read-ready").write_text("ready")
                for _ in range(400):
                    if (root / "release-model-read").exists():
                        break
                    await asyncio.sleep(0.05)
                else:
                    raise TimeoutError("Test controller did not release the artifact read")
            return result

    artifacts = Artifacts(
        root / ("file-artifacts" if artifact_backend == "file" else "artifacts.sqlite")
    )

    class RecordedProvider(Provider):
        async def complete(self, messages, tools):
            kind = (
                "summary" if messages[0]["content"].startswith("context-summary:") else "business"
            )
            with sqlite3.connect(root / "business.sqlite") as db:
                db.execute("INSERT INTO calls VALUES (?)", (kind,))
            if kind == "summary" and (action_id := _held_summary.get()) is not None:
                marker = root / "summary-in-flight.tmp"
                marker.write_text(action_id, encoding="utf-8")
                marker.replace(root / "summary-in-flight")
                await asyncio.Event().wait()
            return await super().complete(messages, tools)

    writes = []
    tools = registry(writes)
    target = tools.get("lookup")
    original = target.handler

    def record(arguments, invocation):
        with sqlite3.connect(root / "business.sqlite") as db:
            db.execute("INSERT INTO calls VALUES ('tool')")
        return original(arguments, invocation)

    # Use the same handler implementation on every Worker registration.
    tools = type(tools)()
    tools.register(target.spec, record)
    value = TemporalRuntime(
        providers={"default": RecordedProvider()},
        tools=tools,
        context_builder=context(
            artifacts, scope=Scope("h3-temporal", queue), mode="model", summary_max_chars=256
        ),
    )
    return value, artifacts


async def run():
    from temporalio.client import Client

    root, queue = Path(os.environ["RALF_H3_ROOT"]), os.environ["RALF_TEST_TEMPORAL_QUEUE"]
    value, artifacts = runtime(
        root, queue, artifact_backend=os.environ.get("RALF_H3_ARTIFACT_BACKEND", "sqlite")
    )
    original = value.manage_context
    mode = os.environ["RALF_H3_MODE"]
    expected_receipts = int(os.environ["RALF_H3_CRASH_RECEIPTS"])
    ready_runs = set()

    async def gated(request, *, dispatch_guard=None):
        if (
            mode in {"crash", "crash-overlap"}
            and request["phase"] == "finalize"
            and request.get("summary_response", {}).get("received_response")
        ):
            # Finalization can be retried after a crash. Only park Runs whose
            # original summary response is already recorded in History.
            ready_runs.add(request["run_id"])
            if len(ready_runs) == expected_receipts:
                (root / "summary-finalize-ready").touch()
            await asyncio.Event().wait()
        try:
            value.validate_release(request["runtime_manifest"])
        except Exception as exc:
            print("H3_RELEASE_FAILURE", type(exc).__name__, str(exc), flush=True)
        held = (
            request["action_id"]
            if mode == "crash-overlap"
            and request["phase"] == "summary"
            and request["step"]["name"] == "b"
            else None
        )
        token = _held_summary.set(held)
        try:
            response = await original(request, dispatch_guard=dispatch_guard)
        finally:
            _held_summary.reset(token)
        if not response.get("ok"):
            print("H3_PHASE_FAILURE", request["phase"], response, flush=True)
        return response

    value.manage_context = gated
    original_model = value.complete_model

    async def gated_model(request, *, dispatch_guard=None):
        if mode == "cancel-read" and request.get("context", {}).get("context_identity", {}).get(
            "artifact_projection"
        ):
            artifacts.block = True
        return await original_model(request, dispatch_guard=dispatch_guard)

    value.complete_model = gated_model
    client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
    try:
        async with build_temporal_worker(
            client, task_queue=queue, runtime=value, release=value.orchestration_release
        ):
            print("H3_TEMPORAL_READY", flush=True)
            await asyncio.Event().wait()
    finally:
        artifacts.close()


if __name__ == "__main__":
    asyncio.run(run())
