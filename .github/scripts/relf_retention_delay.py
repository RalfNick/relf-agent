"""Observe the Registry receipt at a controlled boundary in the native fixture."""

import asyncio

from relf_agent import TemporalEngine, temporal_deployment_retirement_transport
from tests.test_temporal_deployment_dispatch_service import _eventually


def pytest_configure(config):
    del config
    execute = temporal_deployment_retirement_transport.execute
    events = TemporalEngine.events
    compact = TemporalEngine.compact_effect_evidence
    held = {}

    async def delay(*args, **kwargs):
        receipt = await execute(*args, **kwargs)
        assert receipt["released"] is True
        run_id = receipt["root"]["run_id"]
        latch = held.setdefault(run_id, asyncio.Event())
        print("RETIREMENT_RECEIPT_DELAY", flush=True)
        async with asyncio.timeout(6):
            await latch.wait()
        return receipt

    async def observe(self, run_id, **kwargs):
        if run_id in held:
            held[run_id].set()
        return await events(self, run_id, **kwargs)

    async def shortly_before_compaction(self, run_id, **kwargs):
        if kwargs.get("limit") == 1:
            held.setdefault(run_id, asyncio.Event()).set()
            await _eventually(
                lambda: events(self, run_id),
                lambda rows: any(row.kind == "deployment_retired" for row in rows),
                seconds=4,
            )
        return await compact(self, run_id, **kwargs)

    temporal_deployment_retirement_transport.execute = delay
    TemporalEngine.events = observe
    TemporalEngine.compact_effect_evidence = shortly_before_compaction
