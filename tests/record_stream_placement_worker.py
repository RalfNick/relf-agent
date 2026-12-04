"""Independent scheduler host for live placement and process loss tests."""

import asyncio
import json
import os
import sys

import relf_agent as r
from tests.test_record_stream import fixture


class PartitionSource:
    identity = {"kind": "placement-test-source", "version": "1"}

    def __init__(self, reads):
        self.reads = reads

    async def execute(self, input, config, context):
        name = input["parameters"]["partition"]
        assert name in ("east", "west") and input["cursor"] is None
        self.reads.append(name)
        return r.RecordPage([r.StreamRecord(name, 1)]).to_dict()


def make_catalog(host, inbox, spec):
    return r.InMemoryRecordStreamCatalog(
        {
            name: r.RecordStreamContinuation(
                host.create_agent(spec),
                inbox,
                series_id=name,
                budget=3,
                input={"parameters": {"partition": name}},
            )
            for name in ("east", "west")
        }
    )


async def main():
    from temporalio.client import Client

    principal, queue = sys.argv[1:]
    scope = r.Scope("stream-placement-process", principal)
    client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
    dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
    spec, resources = fixture([], [], source=PartitionSource([]), page_size=1, max_pages=1)
    engine = r.TemporalEngine(
        client,
        task_queue=queue,
        scope=scope,
        release=r.TemporalRuntime(**resources).orchestration_release,
    )
    try:
        async with (
            await r.PostgresInbox.connect(dsn, backend_id="placement-test-inbox") as inbox,
            await r.PostgresRecordStreamLeaseStore.connect(dsn) as leases,
            await r.PostgresRecordStreamMembershipStore.connect(dsn) as membership,
            r.Runtime.from_temporal(engine) as host,
        ):
            await inbox.initialize()
            await leases.initialize(create=False)
            await membership.initialize(create=False)
            scheduler = r.BalancedRecordStreamScheduler(
                make_catalog(host, inbox, spec),
                scope=scope,
                group_id="test",
                member_id="original",
                membership_store=membership,
                lease_store=leases,
                max_partitions=2,
                poll_interval=0.05,
                operation_seconds=6,
                membership_seconds=12,
                lease_seconds=12,
            )
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(scheduler.run())
                async with asyncio.timeout(20):
                    while True:
                        status = scheduler.status()
                        if len(status) == 2 and all(
                            row.run_state == "waiting_approval" for row in status.values()
                        ):
                            print(
                                json.dumps({k: v.ref.to_dict() for k, v in status.items()}),
                                flush=True,
                            )
                            break
                        assert all(
                            row.state not in {"error", "failed", "cancelled"}
                            for row in status.values()
                        ), status
                        await asyncio.sleep(0.05)
    finally:
        await engine.aclose()
