"""Shared approvals and real Worker replacement for state projection cases."""

import asyncio
import os
from uuid import uuid4

import relf_agent as r

from .test_graph_shared_state import pause


async def local_recovery(tmp_path, mode, scenario, finish):
    effects = []
    spec, components = scenario(mode, effects)

    def open_host():
        engine = r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **components)
        return r.Runtime(engine, owned=True)

    async with open_host() as host:
        original = await host.create_agent(spec).submit({}, command_id="start")
        target = await pause(original, 10)
        ref = original.ref
        assert not effects
    async with open_host() as host:
        await finish(host, await host.aattach(ref), target, mode, seconds=10)
    assert len(effects) == 1


async def temporal_recovery(tmp_path, mode, scenario, finish, scope_name):
    from temporalio.client import Client

    effects = []
    spec, components = scenario(mode, effects)
    client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
    queue = f"{scope_name}-{uuid4().hex}"
    runtime = r.TemporalRuntime(**components)
    engine = r.TemporalEngine(
        client,
        task_queue=queue,
        release=runtime.orchestration_release,
        scope=r.Scope(scope_name, queue),
        activity_timeout=10,
    )
    try:
        async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
            async with r.Runtime.from_temporal(engine) as host:
                handle = await host.create_agent(spec).submit({}, command_id="start")
                target = await pause(handle, 20)
                ref = handle.ref
                if mode != "team":
                    async with asyncio.timeout(10):
                        while True:
                            info = await handle.diagnostics()
                            if any(
                                child["member"] == "right" and child["settled"]
                                for child in info.workflow["children"]
                            ):
                                break
                            await asyncio.sleep(0.05)
                assert not effects
        replacement = r.TemporalRuntime(**components)
        async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
            async with r.Runtime.from_temporal(engine) as host:
                handle = await host.aattach(ref)
                await finish(host, handle, target, mode, seconds=20)
                info = await handle.diagnostics()
            run_ids = [ref.run_id, *(child["run_id"] for child in info.workflow["children"])]
            assert len(run_ids) == (3 if mode == "team" else 4)
            for index, run_id in enumerate(run_ids):
                history = await client.get_workflow_handle(run_id).fetch_history()
                (tmp_path / f"history-{mode}-{index}.json").write_text(
                    history.to_json(), encoding="utf-8"
                )
                await r.replay_temporal_history(history, namespace=client.namespace)
        assert len(effects) == 1
    finally:
        await engine.aclose()
