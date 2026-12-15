import asyncio
import os
import uuid
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, IdempotencyConflict, NotFound, ValidationError

from .test_graph_shared_state import FINAL, MERGED, START, fixture, integration_graph, pause


def test_local_checkpoint_fork_recovers_fresh_approval_without_repeating_prefix(tmp_path):
    async def run():
        writes = []
        tools = r.ToolRegistry()

        @tools.tool(effect="idempotent_write", requires_approval=True, context_parameter="context")
        async def prepare(*, context):
            writes.append(("prepare", context.effect_key))
            return "prepared"

        @tools.tool(effect="idempotent_write", requires_approval=True, context_parameter="context")
        async def finish(prefix: str, variant: str, *, context):
            writes.append((variant, context.effect_key))
            return [prefix, variant]

        graph = r.GraphWorkflowSpec(
            "forkable",
            [
                r.GraphNode("prepare", tool="prepare", input=r.Literal({})),
                r.GraphNode(
                    "finish",
                    tool="finish",
                    depends_on=("prepare",),
                    input=r.InputMap(
                        {"prefix": r.ValueRef("prepare"), "variant": r.ValueRef(path=("variant",))}
                    ),
                ),
            ],
            output=r.ValueRef("finish"),
            input_schema={
                "type": "object",
                "properties": {"variant": {"type": "string"}},
                "required": ["variant"],
            },
        )

        def host():
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"), providers={}, tools=tools
            )
            return r.Runtime(engine, owned=True)

        async def pending(handle):
            result = await handle.wait(wait_timeout=5)
            assert result.snapshot.state == "waiting_approval", result
            (item,) = await handle.pending()
            return item

        async def approve(handle, item, command_id):
            return await handle.approve(item["action_id"], item["digest"], command_id=command_id)

        async def finished(handle, variant):
            result = await handle.wait(wait_timeout=5, terminal_only=True)
            assert result.snapshot.state == "succeeded", result
            assert result.snapshot.result == ["prepared", variant]

        async with host() as runtime:
            source = await runtime.create_agent(graph).submit({"variant": "old"}, command_id="src")
            await approve(source, await pending(source), "source-prepare")
            second = await pending(source)
            with pytest.raises(ValidationError, match="settled"):
                await source.fork_from_checkpoint("prepare", command_id="too-early")
            await approve(source, second, "source-finish")
            await finished(source, "old")
            point = await source.node_checkpoint("prepare")
            with pytest.raises(ValidationError, match="input"):
                await source.fork_from_checkpoint("prepare", command_id="bad-input", input=None)
            wrong_release = r.AgentRun(runtime, replace(source.ref, release_digest="0" * 64))
            with pytest.raises(DefinitionMismatch, match="release"):
                await wrong_release.fork_from_checkpoint("prepare", command_id="bad-release")
            fork = await source.fork_from_checkpoint(
                "prepare", command_id="fork", input={"variant": "new"}, budget=5
            )
            assert fork.ref.run_id != source.ref.run_id
            assert fork.ref.release_digest != source.ref.release_digest
            next_item = await pending(fork)
            assert next_item["action_id"] != second["action_id"]
            with pytest.raises(ValidationError, match="pending operation"):
                await approve(fork, second, "wrong-approval-target")
            view = await fork.diagnostics()
            assert view.workflow["fork"]["source_run_id"] == source.ref.run_id
            assert view.workflow["fork"]["based_on_revision"] == point.based_on_revision
            assert view.budget["limit"] == 5
            assert len(writes) == 2
            store = runtime.engine.store
            original = store.run(source.ref.run_id)
            original["definition"]["input_schema"]["required"] = []
            store.save_run(original)
            with pytest.raises(DefinitionMismatch, match="original release"):
                await source.fork_from_checkpoint("prepare", command_id="changed-source-definition")
            original["definition"]["input_schema"]["required"] = ["variant"]
            original["workflow"]["nodes"]["prepare"]["result"] = "unexpected"
            store.save_run(original)
            with pytest.raises(DefinitionMismatch, match="adopted"):
                await source.fork_from_checkpoint("prepare", command_id="unexpected-source")
            original["workflow"]["nodes"]["prepare"]["result"] = "prepared"
            original.pop("node_checkpoints")
            store.save_run(original)

        async with host() as runtime:
            source = await runtime.aattach(source.ref)
            retry = await source.fork_from_checkpoint(
                "prepare", command_id="fork", input={"variant": "new"}, budget=5
            )
            assert retry.ref == fork.ref and retry.receipt == fork.receipt
            with pytest.raises(NotFound):
                await source.fork_from_checkpoint("prepare", command_id="expired-checkpoint")
            with pytest.raises(IdempotencyConflict):
                await source.fork_from_checkpoint(
                    "prepare", command_id="fork", input={"variant": "other"}, budget=5
                )
            receipt = await approve(retry, next_item, "fork-finish")
            assert receipt == await approve(retry, next_item, "fork-finish")
            await finished(retry, "new")
            await finished(source, "old")
        assert [label for label, _ in writes] == ["prepare", "old", "new"]
        assert len({key for _, key in writes}) == 3

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("owned", [False, True], ids=["direct", "owned"])
def test_temporal_checkpoint_fork_reconnects_with_original_seed_and_fresh_controls(tmp_path, owned):
    async def run():
        from temporalio.client import Client

        from relf_agent.temporal_assembly_lifecycle import WorkerExecutionOwner

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        calls, effects = [], []
        providers, tools = fixture(calls, effects)
        execution = r.TemporalRuntime(providers=providers, tools=tools, enable_sessions=owned)
        queue = "graph-fork-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("graph-fork", queue),
            activity_timeout=10,
        )
        worker_owner = (
            WorkerExecutionOwner(scope=engine.scope, release=execution.orchestration_release)
            if owned
            else None
        )

        async def approve(runtime, run, item, command_id):
            owner = await runtime.aattach(r.RunRef.from_dict(item["ref"]))
            receipt = await owner.approve(item["action_id"], item["digest"], command_id=command_id)
            assert receipt == await owner.approve(
                item["action_id"], item["digest"], command_id=command_id
            )
            result = await run.wait(wait_timeout=20, terminal_only=True)
            assert result.snapshot.state == "succeeded" and result.snapshot.result == FINAL, result

        try:
            async with r.build_temporal_worker(
                client, task_queue=queue, runtime=execution, activity_owner=worker_owner
            ):
                async with r.Runtime.from_temporal(engine) as runtime:
                    source = await runtime.create_agent(integration_graph()).submit(
                        {}, command_id="source"
                    )
                    original = await pause(source, 20)
                    with pytest.raises(ValidationError):
                        await source.fork_from_checkpoint("right", command_id="early")
                    async with asyncio.timeout(10):
                        while True:
                            try:
                                checkpoint = await source.node_checkpoint("right")
                                break
                            except NotFound:
                                await asyncio.sleep(0.05)
                    assert set(checkpoint.result_digests) == {"right"}
                    await approve(runtime, source, original, "source-approve")
                    assert await source.node_checkpoint("right") == checkpoint
                    branch = await source.fork_from_checkpoint("right", command_id="fork")
                    item = await pause(branch, 20)
                    assert item["action_id"] != original["action_id"]
                    assert calls.count(("right", START)) == 1
                    assert len(effects) == 1
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as runtime:
                    source = await runtime.aattach(source.ref)
                    retry = await source.fork_from_checkpoint("right", command_id="fork")
                    assert retry.ref == branch.ref and retry.receipt == branch.receipt
                    assert await retry.pending() == [item]
                    with pytest.raises(IdempotencyConflict):
                        await source.fork_from_checkpoint("right", command_id="fork", budget=8)
                    await approve(runtime, retry, item, "branch-approve")
                    info = await retry.diagnostics()
                    assert info.workflow["fork"]["source_run_id"] == source.ref.run_id
                    assert (
                        info.workflow["fork"]["based_on_revision"] == checkpoint.based_on_revision
                    )
                    assert (await retry.node_checkpoint("left")).graph_state == MERGED
                    assert calls.count(("right", START)) == 1 and len(effects) == 2
                    cancelled = await source.fork_from_checkpoint("right", command_id="cancelled")
                    await pause(cancelled, 20)
                    await cancelled.cancel(command_id="branch-cancel")
                    outcome = await cancelled.wait(wait_timeout=20, terminal_only=True)
                    assert outcome.snapshot.state == "cancelled"
                    assert (await source.status()).state == "succeeded"
                    assert len(effects) == 2
                for name, ref in (
                    ("source", source.ref),
                    ("fork", branch.ref),
                    ("cancelled", cancelled.ref),
                ):
                    history = await client.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            try:
                if worker_owner is not None:
                    await worker_owner.aclose()
            finally:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 115))


def test_local_checkpoint_fork_preserves_parallel_state_and_rejects_changed_seed(tmp_path):
    async def run():
        calls, effects = [], []
        providers, tools = fixture(calls, effects)
        path = tmp_path / "parallel.sqlite"

        def engine():
            return r.LocalEngine(r.SQLiteStore(path), providers=providers, tools=tools)

        async def complete(handle, item, command_id):
            await handle.approve(item["action_id"], item["digest"], command_id=command_id)
            outcome = await handle.wait(wait_timeout=5, terminal_only=True)
            assert outcome.snapshot.state == "succeeded", outcome
            assert outcome.snapshot.result == FINAL

        async with r.Runtime(engine(), owned=True) as runtime:
            source = await runtime.create_agent(integration_graph()).submit({}, command_id="source")
            await complete(source, await pause(source, 5), "approve-source")
            branch = await source.fork_from_checkpoint("right", command_id="branch")
            assert (await branch.diagnostics()).workflow["nodes"]["right"] == {
                "state": "completed",
                "result": {"notes": ["right"], "total": 3},
            }
            await complete(branch, await pause(branch, 5), "approve-branch")
            assert (await branch.node_checkpoint("left")).graph_state == MERGED
            next_branch = await branch.fork_from_checkpoint("left", command_id="next-branch")
            outcome = await next_branch.wait(wait_timeout=5, terminal_only=True)
            assert outcome.snapshot.state == "succeeded" and outcome.snapshot.result == FINAL
            assert calls.count(("right", START)) == 1
            assert calls.count(("join", MERGED)) == 3
            changed = await source.fork_from_checkpoint("right", command_id="changed")
            await pause(changed, 5)

        recovered = engine()
        try:
            stored = recovered.store.run(changed.ref.run_id)
            stored["workflow"]["nodes"]["right"]["result"]["total"] = 30
            recovered.store.save_run(stored)
            with pytest.raises(DefinitionMismatch, match="pinned checkpoint"):
                await recovered.drive(changed.ref.run_id)
            assert len(effects) == 2
        finally:
            recovered.close()

    asyncio.run(run())
