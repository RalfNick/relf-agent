"""Actual Temporal parent and child History observations with one checkpoint."""

import asyncio
import os
import uuid
from contextlib import aclosing

import pytest

import relf_agent as r
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from relf_agent.temporal_activities import TemporalRuntime

from .test_run_tree_stream import Provider, collect, definition, key

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)


def test_actual_temporal_run_tree_reconnects_and_replays_original_histories():
    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "run-tree-stream-" + uuid.uuid4().hex
        release = asyncio.Event()
        execution = TemporalRuntime(
            providers={"default": r.StreamedModelProvider(Provider(release), chunk_chars=1)},
            tools=r.ToolRegistry(),
            stream_updates=r.StreamUpdatePolicy(),
        )
        engine = TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("run-tree", queue),
            release=execution.orchestration_release,
            activity_timeout=10,
        )
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                try:
                    host = r.Runtime.from_temporal(engine)
                    async with host:
                        handle = await host.create_agent(definition()).submit("q", command_id="one")
                        prefix = []
                        async with aclosing(handle.stream_tree_updates(poll_interval=0.01)) as view:
                            async with asyncio.timeout(15):
                                async for row in view:
                                    prefix.append(row)
                                    if row.event.kind == "model_delta":
                                        break
                            cursor = r.RunTreeCursor.from_dict(view.cursor.to_dict())
                            assert len(prefix[-1].path) == 3
                        ref = handle.ref
                    async with r.Runtime.from_temporal(engine) as replacement:
                        handle = await replacement.aattach(ref)
                        release.set()
                        async with asyncio.timeout(25):
                            rest = await collect(handle.stream_tree_updates(after=cursor))
                        full = await collect(handle.stream_tree_updates(follow=False))
                        assert set(map(key, prefix + rest)) == set(map(key, full))
                        assert len(prefix + rest) == len(full)
                        assert any(row.event.kind == "model_end" for row in rest)
                        assert (await handle.status()).state == "succeeded"
                    for run_id in {row.event.cursor.run_id for row in full}:
                        history = await client.get_workflow_handle(run_id).fetch_history()
                        await replay_temporal_history(history, namespace=client.namespace)
                finally:
                    release.set()
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 60))


def test_remote_temporal_tree_keeps_progress_and_resumes_after_worker_replacement(tmp_path):
    import httpx

    from relf_agent.handoff import SQLiteInbox

    from .test_a2a_tree_events import app_for, client_for

    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "remote-run-tree-" + uuid.uuid4().hex
        release = asyncio.Event()
        execution = TemporalRuntime(
            providers={"default": r.StreamedModelProvider(Provider(release), chunk_chars=1)},
            tools=r.ToolRegistry(),
            stream_updates=r.StreamUpdatePolicy(),
        )
        engine = TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("run-tree", queue),
            release=execution.orchestration_release,
            activity_timeout=10,
        )
        inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(definition()).submit("q", command_id="one")
                    run_id = handle.ref.run_id
                    try:
                        async with httpx.AsyncClient(
                            transport=httpx.ASGITransport(app=app_for(engine, inbox))
                        ) as http:
                            view = client_for(http).stream_tree_updates(
                                run_id, scope=engine.scope, page_size=2, poll_interval=0.01
                            )
                            prefix = []
                            async with aclosing(view):
                                async with asyncio.timeout(20):
                                    async for row in view:
                                        prefix.append(row)
                                        if row.event.kind == "model_delta":
                                            break
                            checkpoint = prefix[-1].cursor.to_dict()
                            assert len(prefix[-1].path) == 3
                    finally:
                        release.set()
                    assert (
                        await handle.wait(wait_timeout=20, terminal_only=True)
                    ).snapshot.state == "succeeded"
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                await asyncio.sleep(
                    0
                )  # Enter the replacement Worker before querying closed History.
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app_for(engine, inbox))
                ) as http:
                    remote = client_for(http)
                    async with asyncio.timeout(25):
                        rest = await collect(
                            remote.stream_tree_updates(
                                run_id,
                                scope=engine.scope,
                                after=r.RunTreeCursor.from_dict(checkpoint),
                            )
                        )
                    async with r.Runtime.from_temporal(engine) as host:
                        handle = await host.aattach(await host.areference(run_id))
                        full = await collect(handle.stream_tree_updates(follow=False))
                    assert len(prefix + rest) == len(full)
                    assert set(map(key, prefix + rest)) == set(map(key, full))
                    assert any(row.event.kind == "model_end" for row in rest)
                    for original_id in {row.event.cursor.run_id for row in full}:
                        history = await client.get_workflow_handle(original_id).fetch_history()
                        await replay_temporal_history(history, namespace=client.namespace)
        finally:
            inbox.close()
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 80))
