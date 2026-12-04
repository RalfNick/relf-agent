import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from . import test_redis_memory_adapter as redis_test_helpers
from .test_record_stream import Sink, approved, pending_count

redis_service = redis_test_helpers.redis_service


def fixture(writes, *, west_two=False):
    nodes = r.NodeExecutorRegistry()
    for name in ("east", "west"):
        records = [r.StreamRecord(name, {"region": name})]
        if name == "west" and west_two:
            records.append(r.StreamRecord("west-last", {"region": "west"}))
        nodes.register(
            r.NodeExecutorSpec(name, f"Read {name}", "read_only"),
            r.SequenceRecordSource(records),
        )
    nodes.register(
        r.NodeExecutorSpec("value", "Return input value", "read_only"), r.RecordValueOperator()
    )
    nodes.register(
        r.NodeExecutorSpec(
            "stable", "Write approved record", "idempotent_write", requires_approval=True
        ),
        Sink(writes),
    )
    nodes.register(r.NodeExecutorSpec("read", "Read record", "read_only"), Sink(writes))
    stream = r.RecordStreamPolicy(page_size=1, max_pages=1)
    policy = r.PartitionedRecordStreamPolicy(max_concurrency=2)
    definition = policy.workflow(
        "regional-orders",
        {
            name: stream.workflow(name, nodes, source=name, operator="value", sink=sink)
            for name, sink in (("east", "stable"), ("west", "read"))
        },
    )
    pair = {"record-stream": stream, "partitioned-record-stream": policy}
    return definition, dict(
        providers={},
        tools=r.ToolRegistry(),
        workflow_executors=nodes,
        planners=pair,
        plan_verifiers=pair,
    )


async def west_finished(run, *, ready_timeout=18):
    async with asyncio.timeout(ready_timeout):
        while True:
            children = (await run.diagnostics()).workflow["children"]
            by_partition = {call["member"]: call for call in children}
            if by_partition.get("west", {}).get("settled"):
                assert by_partition["west"]["state"] == "succeeded"
                return by_partition
            await asyncio.sleep(0.05)


@pytest.mark.parametrize("cancel", [False, True])
def test_partition_advances_independently_and_reconnects_without_repeating_sink(tmp_path, cancel):
    async def run():
        calls = []
        definition, resources = fixture(calls)

        def host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "partitions.sqlite"), **resources),
                owned=True,
            )

        async with host() as runtime:
            original = await runtime.create_agent(definition).submit(
                {}, command_id="orders", budget=6
            )
            (review,) = await pending_count(original, 1, state="waiting_approval")
            by_partition = await west_finished(original)
            assert by_partition["east"]["state"] == "waiting_approval"
            assert [item[0]["id"] for item in calls] == ["west"]
            with pytest.raises(ValidationError, match="external plan patches"):
                runtime.engine.patch_plan(
                    original.ref.run_id,
                    r.DAGProposal([r.DAGNode("west", "west")]),
                    expected_plan_revision=0,
                    command_id="override",
                )
        async with host() as runtime:
            restored = await runtime.aattach(original.ref)
            assert await pending_count(restored, 1, state="waiting_approval") == [review]
            if cancel:
                await restored.cancel(command_id="cancel-root")
                terminal = await restored.wait(wait_timeout=10, terminal_only=True)
                assert terminal.snapshot.state == "cancelled"
                assert [item[0]["id"] for item in calls] == ["west"]
                return
            await approved(runtime, review)
            done = (await restored.wait(wait_timeout=12, terminal_only=True)).snapshot
            assert done.state == "succeeded"
            checkpoint = {"closed": True, "records": 1, "pages": 1, "next_cursor": None}
            assert done.result == {
                "closed": True,
                "records": 2,
                "pages": 2,
                "partitions": {"east": checkpoint, "west": checkpoint},
            }
            children = await west_finished(restored)
            assert {name: c["run_id"] for name, c in children.items()} == {
                name: c["run_id"] for name, c in by_partition.items()
            }
        assert [item[0]["id"] for item in calls] == ["west", "east"]

    asyncio.run(asyncio.wait_for(run(), 40))


def test_resume_only_selected_partitions_and_reject_unknown_input(tmp_path):
    async def run():
        calls = []
        definition, resources = fixture(calls, west_two=True)
        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(tmp_path / "selection.sqlite"), **resources), owned=True
        ) as host:
            agent = host.create_agent(definition)
            for input in ({"partitions": {"unknown": {}}}, {"partitions": {}}):
                done = await agent.run(input, command_id=str(input), budget=6)
                assert done.snapshot.state == "failed"
            assert not calls
            first = await agent.run({"partitions": {"west": {}}}, command_id="select", budget=3)
            assert first.snapshot.state == "succeeded"
            assert first.snapshot.result == {
                "closed": False,
                "records": 1,
                "pages": 1,
                "partitions": {
                    "west": {"closed": False, "records": 1, "pages": 1, "next_cursor": "1"}
                },
            }
            cursor = first.snapshot.result["partitions"]["west"]["next_cursor"]
            done = await agent.run(
                {"partitions": {"west": {"cursor": cursor}}}, command_id="resume", budget=3
            )
            assert done.snapshot.state == "succeeded" and done.snapshot.result["closed"]
            assert set(done.snapshot.result["partitions"]) == {"west"}
            assert [item[0]["id"] for item in calls] == ["west", "west-last"]

    asyncio.run(asyncio.wait_for(run(), 25))


def test_profile_supplies_both_partition_and_stream_policies(tmp_path):
    config = {"max_concurrency": 2, "stream": {"page_size": 1, "max_pages": 1, "max_windows": 2}}
    roles = {
        role: {"adapter": "partitioned-record-stream", "config": config}
        for role in ("planners", "plan_verifiers")
    }
    profile = r.RuntimeProfile(
        "regional",
        "1",
        {},
        {
            **roles,
            "workflow_executors": {
                "adapter": "record-sequence",
                "config": {"records": [{"id": "order", "value": {"amount": 1}}]},
            },
        },
    )
    with r.RuntimeBuilder().build(profile, tmp_path / "profile.sqlite") as engine:
        nodes = engine.workflow_executors
        window = r.RecordStreamPolicy(**config["stream"]).workflow(
            "order-source", nodes, source="records", operator="value", sink="value"
        )
        definition = r.PartitionedRecordStreamPolicy(max_concurrency=2).workflow(
            "orders", {"primary": window}
        )
        submitted = engine.submit(definition, {}, budget=6, command_id="profile-partitions")
        done = asyncio.run(engine.drive(submitted.run_id))
        assert done.state == "succeeded"
        assert done.result["partitions"]["primary"] == {
            "windows": 1,
            "pages": 1,
            "records": 1,
            "closed": True,
            "next_cursor": None,
        }


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_POSTGRES_DSN") or not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"),
    reason="requires actual PostgreSQL and Temporal",
)
@pytest.mark.parametrize("multi_window", [False, True])
def test_temporal_partitions_keep_original_approval_and_completed_effect(
    redis_service, multi_window
):
    from redis.asyncio import Redis
    from temporalio.client import Client

    async def run():
        scope = r.Scope("regional", uuid.uuid4().hex)
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        projection = "partition-" + scope.principal
        queue = "partitions-" + scope.principal
        ids = {"east": ("1-0",), "west": ("2-0", "3-0") if multi_window else ("2-0",)}
        stream = r.RecordStreamPolicy(
            page_size=1, max_pages=1, max_windows=2 if multi_window else None
        )
        policy = r.PartitionedRecordStreamPolicy(max_concurrency=2)
        pair = {"record-stream": stream, "partitioned-record-stream": policy}

        @asynccontextmanager
        async def resources(redis, *, create):
            async with (
                await r.PostgresRecordSink.connect(
                    dsn, backend_id="records", projection=projection
                ) as sink,
                await r.PostgresEffectJournal.connect(dsn, backend_id="journal") as journal,
            ):
                await sink.initialize(create=create)
                await journal.initialize()
                nodes = r.NodeExecutorRegistry()
                nodes.register(
                    r.NodeExecutorSpec("value", "Forward values", "read_only"),
                    r.RecordValueOperator(),
                )
                for name in ids:
                    nodes.register(
                        r.NodeExecutorSpec(name, "Read partition", "read_only"),
                        r.RedisRecordSource(
                            redis,
                            backend_id="redis",
                            scope=scope,
                            stream_key=name,
                            end_id=ids[name][-1],
                        ),
                    )
                    nodes.register(
                        r.NodeExecutorSpec(
                            name + "-sink",
                            "Commit partition record",
                            "queryable_write",
                            requires_approval=name == "east",
                        ),
                        sink,
                    )
                worker = r.TemporalRuntime(
                    providers={},
                    tools=r.ToolRegistry(),
                    workflow_executors=nodes,
                    journal=journal,
                    planners=pair,
                    plan_verifiers=pair,
                )
                yield worker, nodes, sink

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        engine = None
        try:
            async with Redis.from_url(redis_service) as redis:
                for partition, record_ids in ids.items():
                    for record_id in record_ids:
                        await redis.xadd(partition, {"value": f'"{partition}"'}, id=record_id)
                async with resources(redis, create=True) as (worker, nodes, sink):
                    definition = policy.workflow(
                        "regional",
                        {
                            name: stream.workflow(
                                name, nodes, source=name, operator="value", sink=name + "-sink"
                            )
                            for name in ids
                        },
                    )
                    engine = r.TemporalEngine(
                        client,
                        task_queue=queue,
                        scope=scope,
                        release=worker.orchestration_release,
                        activity_timeout=20,
                    )
                    async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                        async with r.Runtime.from_temporal(engine) as host:
                            root = await host.create_agent(definition).submit(
                                {}, command_id="start", budget=definition.child_budget * len(ids)
                            )
                            children = await west_finished(
                                root, ready_timeout=40 if multi_window else 18
                            )
                            (review,) = await pending_count(root, 1, state="waiting_approval")
                            rows = await sink.connection.execute(
                                "SELECT record_id FROM ralf_stream_records WHERE projection=%s ORDER BY record_id",
                                (projection,),
                            )
                            assert await rows.fetchall() == [
                                (record_id,) for record_id in ids["west"]
                            ]
                            assert children["west"]["settled"] and not children["east"]["settled"]
                async with resources(redis, create=False) as (worker, _, sink):
                    assert worker.orchestration_release == engine.release
                    async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                        async with r.Runtime.from_temporal(engine) as host:
                            original = await host.aattach(root.ref)
                            assert await pending_count(original, 1, state="waiting_approval") == [
                                review
                            ]
                            await approved(host, review)
                            done = (
                                await original.wait(wait_timeout=30, terminal_only=True)
                            ).snapshot
                            assert done.state == "succeeded", done
                            assert done.result["closed"] and done.result["records"] == 1 + len(
                                ids["west"]
                            )
                            assert set(done.result["partitions"]) == set(ids)
                            if multi_window:
                                assert done.result["partitions"]["west"]["windows"] == 2
                            after = (await original.diagnostics()).workflow["children"]
                            assert {c["member"]: c["run_id"] for c in after} == {
                                name: c["run_id"] for name, c in children.items()
                            }
                            rows = await sink.connection.execute(
                                "SELECT record_id, value_json FROM ralf_stream_records "
                                "WHERE projection=%s ORDER BY record_id",
                                (projection,),
                            )
                            assert await rows.fetchall() == [
                                (record_id, f'"{partition}"')
                                for partition, record_ids in ids.items()
                                for record_id in record_ids
                            ]
                        for run_id in (
                            root.ref.run_id,
                            *(c["run_id"] for c in after),
                            review["ref"]["run_id"],
                        ):
                            history = await client.get_workflow_handle(run_id).fetch_history()
                            await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            if engine is not None:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 110))
