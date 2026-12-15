"""A separate test scheduler paused after submission and before its Inbox receipt."""

import asyncio
import json
import os
import sys

import relf_agent as r
from tests.test_record_stream import fixture


class DelayedBatchReceipt:
    def __init__(self, inbox):
        self.inbox = inbox

    def __getattr__(self, name):
        return getattr(self.inbox, name)

    async def complete(self, scope, message, result):
        if message.message_id.startswith("record-stream-batch:"):
            print(json.dumps({"message_id": message.message_id, "ref": result["ref"]}), flush=True)
            await asyncio.Event().wait()
        await self.inbox.complete(scope, message, result)


async def main():
    from temporalio.client import Client

    principal, queue = sys.argv[1:]
    scope = r.Scope("stream-lease-process", principal)
    client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
    dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
    definition, resources = fixture([], [], page_size=1, max_pages=1)
    engine = r.TemporalEngine(
        client,
        task_queue=queue,
        scope=scope,
        release=r.TemporalRuntime(**resources).orchestration_release,
    )
    try:
        async with (
            await r.PostgresInbox.connect(dsn, backend_id="lease-process-inbox") as inbox,
            await r.PostgresRecordStreamLeaseStore.connect(dsn) as leases,
            r.Runtime.from_temporal(engine) as host,
        ):
            await inbox.initialize()
            await leases.initialize()
            chain = r.RecordStreamContinuation(
                host.create_agent(definition),
                DelayedBatchReceipt(inbox),
                series_id="orders",
                budget=3,
            )
            scheduler = r.RecordStreamScheduler(
                {"orders": chain},
                lease_store=leases,
                lease_seconds=12,
                poll_interval=0.05,
                operation_seconds=6,
            )
            result = await scheduler.run()
            raise AssertionError(f"Expected fixture to be terminated by its owner: {result}")
    finally:
        await engine.aclose()


if __name__ == "__main__":
    asyncio.run(main())
