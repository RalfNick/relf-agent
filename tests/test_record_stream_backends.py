import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, IdempotencyConflict, ValidationError

from . import test_redis_memory_adapter as redis_test_helpers
from .test_record_stream import approved, pending_count

redis_service = redis_test_helpers.redis_service


def invocation(scope=None, ident="run"):
    return r.InvocationContext(
        scope or r.Scope(), ident, "action", "attempt", ident + "-key", "epoch"
    )


def page(cursor=None, limit=2):
    return {"cursor": cursor, "limit": limit, "parameters": {}}


@pytest.mark.parametrize("decode", [False, True])
def test_real_redis_reads_pinned_windows_and_rejects_missing_anchor(redis_service, decode):
    from redis.asyncio import Redis

    async def run():
        async with Redis.from_url(redis_service, decode_responses=decode) as client:
            for i in range(1, 5):
                await client.xadd("orders", {"value": f'{{"sequence":{i}}}'}, id=f"{i}-0")
            source = r.RedisRecordSource(
                client, backend_id="test-redis", stream_key="orders", end_id="3-0", scope=r.Scope()
            )
            first = await source.execute(page(), {}, invocation())
            assert [row["id"] for row in first["records"]] == ["1-0", "2-0"]
            cursor = first["next_cursor"]
            assert cursor and cursor != "2-0"
            assert await source.execute(page(cursor), {}, invocation()) == {
                "records": [{"id": "3-0", "value": {"sequence": 3}}],
                "next_cursor": None,
            }
            other = r.RedisRecordSource(
                client, backend_id="test-redis", stream_key="orders", end_id="4-0", scope=r.Scope()
            )
            with pytest.raises(ValidationError, match="source"):
                await other.execute(page(cursor), {}, invocation())
            with pytest.raises(AuthorizationDenied):
                await source.execute(page(), {}, invocation(r.Scope("other", "reader")))
            await client.xdel("orders", "2-0")
            with pytest.raises(ValidationError, match="anchor"):
                await source.execute(page(cursor), {}, invocation())
            await client.xdel("orders", "3-0")
            with pytest.raises(ValidationError, match="end"):
                await source.execute(page(), {}, invocation())
            await source.aclose()
            assert await client.ping()

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_POSTGRES_DSN"), reason="requires real PostgreSQL")
def test_remote_profile_runs_two_windows_and_reuses_original_business_rows(
    tmp_path, redis_service, monkeypatch
):
    from redis.asyncio import Redis

    projection = "profile-" + uuid.uuid4().hex
    monkeypatch.setenv("TEST_RECORD_REDIS_URL", redis_service)
    monkeypatch.setenv("TEST_RECORD_PG_DSN", os.environ["RALF_TEST_POSTGRES_DSN"])

    async def run():
        async with Redis.from_url(redis_service) as client:
            await client.xadd("profile-stream", {"value": "1"}, id="1-0")
            await client.xadd("profile-stream", {"value": "2"}, id="2-0")
        options = {"page_size": 1, "max_pages": 1}
        components = {
            role: {"adapter": "record-stream", "config": options}
            for role in ("planners", "plan_verifiers")
        }
        components["workflow_executors"] = {
            "adapter": "redis-postgres-records",
            "config": {
                "redis": {
                    "url_env": "TEST_RECORD_REDIS_URL",
                    "backend_id": "redis",
                    "stream_key": "profile-stream",
                    "end_id": "2-0",
                },
                "postgres": {
                    "dsn_env": "TEST_RECORD_PG_DSN",
                    "backend_id": "postgres",
                    "projection": projection,
                    "initialize": True,
                },
                "requires_approval": False,
            },
        }
        profile = r.RuntimeProfile("remote-records", "1", {}, components)

        async with await r.RuntimeBuilder().abuild(profile, tmp_path / "remote.sqlite") as assembly:
            registry = assembly.workflow_executors
            sink = registry.get("postgres-records").component
            source = registry.get("redis-records").component
            policy = r.RecordStreamPolicy(**options)
            workflow = policy.workflow(
                "records",
                registry,
                source="redis-records",
                operator="value",
                sink="postgres-records",
            )
            async with r.Runtime(assembly) as runtime:
                agent = runtime.create_agent(workflow)
                first = (await agent.run({}, command_id="first", budget=3)).snapshot
                assert first.state == "succeeded" and first.result["closed"] is False, first
                repeated = (await agent.run({}, command_id="new-run", budget=3)).snapshot
                assert repeated.state == "succeeded" and repeated.result == first.result
                resumed = (
                    await agent.run(
                        {"cursor": first.result["next_cursor"]}, command_id="second", budget=3
                    )
                ).snapshot
                assert resumed.state == "succeeded" and resumed.result == {
                    "pages": 1,
                    "records": 1,
                    "closed": True,
                    "next_cursor": None,
                }
                rows = await sink.connection.execute(
                    "SELECT record_id,value_json FROM ralf_stream_records WHERE projection=%s ORDER BY record_id",
                    (projection,),
                )
                assert await rows.fetchall() == [("1-0", "1"), ("2-0", "2")]
        assert sink.connection.closed and source._closed

    asyncio.run(asyncio.wait_for(run(), 35))


@pytest.mark.skipif(not os.getenv("RALF_TEST_POSTGRES_DSN"), reason="requires real PostgreSQL")
def test_real_postgres_sink_deduplicates_across_runs_and_queries_original_effect():
    async def run():
        projection = "record-stream-" + uuid.uuid4().hex
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        async with (
            await r.PostgresRecordSink.connect(
                dsn, backend_id="pg-test", projection=projection
            ) as writer,
            await r.PostgresRecordSink.connect(
                dsn, backend_id="pg-test", projection=projection
            ) as replacement,
        ):
            await writer.initialize()
            await replacement.initialize(create=False)
            original = {"id": "first", "value": {"amount": 10}}
            assert await replacement.reconcile(original, {}, invocation()) is None
            first, repeated = await asyncio.gather(
                writer.execute(original, {}, invocation(ident="first-run")),
                replacement.execute(original, {}, invocation(ident="second-run")),
            )
            assert first == repeated
            assert first["record_id"] == "first"
            proof = await replacement.reconcile(original, {}, invocation(ident="third-run"))
            assert proof.result == first
            change = {**original, "value": {"amount": 20}}
            with pytest.raises(IdempotencyConflict):
                await writer.execute(change, {}, invocation(ident="conflict"))
            assert (await writer.reconcile(original, {}, invocation())).result == first
            scope = r.Scope("external", "separate")
            assert await writer.reconcile(original, {}, invocation(scope)) is None
            assert await writer.execute(change, {}, invocation(scope)) != first

    asyncio.run(run())


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_POSTGRES_DSN") or not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"),
    reason="requires actual PostgreSQL and Temporal",
)
@pytest.mark.parametrize("across_windows", [False, True])
def test_temporal_remote_stream_recovers_committed_postgres_effect_before_advancing(
    redis_service, across_windows
):
    from redis.asyncio import Redis
    from temporalio.client import Client

    async def run():
        scope = r.Scope("remote-stream", uuid.uuid4().hex)
        settings = {"backend_id": "sink", "projection": "ledger-" + scope.principal}
        dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
        policy = (
            r.RecordStreamPolicy(page_size=1, max_pages=1, max_windows=2)
            if across_windows
            else r.RecordStreamPolicy(page_size=1, max_pages=2)
        )
        reads, attempts = [], []

        class TrackingSource(r.RedisRecordSource):
            async def execute(self, input, config, context):
                reads.append(input["cursor"])
                return await super().execute(input, config, context)

        class LostResponse(r.PostgresRecordSink):
            async def execute(self, input, config, context):
                result = await super().execute(input, config, context)
                attempts.append((input["id"], context.effect_key))
                if input["id"] == "1-0":
                    raise RuntimeError("simulated loss after committed record")
                return result

        @asynccontextmanager
        async def release(redis, *, create):
            async with await LostResponse.connect(dsn, **settings) as sink:
                async with await r.PostgresEffectJournal.connect(
                    dsn, backend_id="stream-journal"
                ) as journal:
                    await sink.initialize(create=create)
                    await journal.initialize()
                    source = TrackingSource(
                        redis,
                        backend_id="redis",
                        stream_key="temporal-stream",
                        end_id="2-0",
                        scope=scope,
                    )
                    nodes = r.NodeExecutorRegistry()
                    nodes.register(
                        r.NodeExecutorSpec("source", "Read originals", "read_only"), source
                    )
                    nodes.register(
                        r.NodeExecutorSpec("operator", "Forward value", "read_only"),
                        r.RecordValueOperator(),
                    )
                    nodes.register(
                        r.NodeExecutorSpec(
                            "sink", "Publish records", "queryable_write", requires_approval=True
                        ),
                        sink,
                    )
                    runtime = r.TemporalRuntime(
                        providers={},
                        tools=r.ToolRegistry(),
                        workflow_executors=nodes,
                        journal=journal,
                        planners={"record-stream": policy},
                        plan_verifiers={"record-stream": policy},
                    )
                    yield runtime, sink, nodes

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "remote-records-" + scope.principal
        engine = None
        try:
            async with Redis.from_url(redis_service) as redis:
                await redis.xadd("temporal-stream", {"value": '"record one"'}, id="1-0")
                await redis.xadd("temporal-stream", {"value": '"record two"'}, id="2-0")
                async with release(redis, create=True) as (runtime, sink, nodes):
                    engine = r.TemporalEngine(
                        client,
                        task_queue=queue,
                        release=runtime.orchestration_release,
                        scope=scope,
                        activity_timeout=15,
                    )
                    definition = policy.workflow(
                        "orders", nodes, source="source", operator="operator", sink="sink"
                    )
                    async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                        async with r.Runtime.from_temporal(engine) as host:
                            run = await host.create_agent(definition).submit(
                                {}, command_id="orig", budget=8
                            )
                            ref = run.ref
                            (review,) = await pending_count(run, 1, state="waiting_approval")
                            await approved(host, review)
                            (proof,) = await pending_count(run, 1, state="outcome_unknown")
                            assert proof["kind"] == "reconciliation" and reads == [None]
                            first_window = None
                            if across_windows:
                                (child,) = (await run.diagnostics()).workflow["children"]
                                first_window = child["run_id"]
                                assert not child["settled"]
                            original = {"id": "1-0", "value": "record one"}
                            assert (await sink.reconcile(original, {}, invocation(scope))).result[
                                "record_id"
                            ] == "1-0"
                async with release(redis, create=False) as (replacement, sink, _):
                    assert replacement.orchestration_release == engine.release
                    async with r.build_temporal_worker(
                        client, task_queue=queue, runtime=replacement
                    ):
                        async with r.Runtime.from_temporal(engine) as host:
                            run = await host.aattach(ref)
                            assert await pending_count(run, 1, state="outcome_unknown") == [proof]
                            original_run = proof["ref"]["run_id"]
                            receipt = await engine.reconcile(
                                original_run, proof["action_id"], command_id="query", query=True
                            )
                            assert (
                                await engine.reconcile(
                                    original_run, proof["action_id"], command_id="query", query=True
                                )
                                == receipt
                            )
                            (review,) = await pending_count(run, 1, state="waiting_approval")
                            assert len(reads) == 2 and len(attempts) == 1
                            await approved(host, review)
                            done = (await run.wait(wait_timeout=25, terminal_only=True)).snapshot
                            assert done.state == "succeeded", done
                            assert done.result == {
                                "pages": 2,
                                "records": 2,
                                "closed": True,
                                "next_cursor": None,
                                **({"windows": 2} if across_windows else {}),
                            }
                            window_ids = ()
                            if across_windows:
                                first, second = (await run.diagnostics()).workflow["children"]
                                assert first["run_id"] == first_window
                                assert first["settled"] and second["settled"]
                                window_ids = (first["run_id"], second["run_id"])
                            assert [ident for ident, _ in attempts] == ["1-0", "2-0"]
                            rows = await sink.connection.execute(
                                "SELECT effect_key,state FROM ralf_temporal_effects "
                                "WHERE workspace=%s AND principal=%s AND effect='queryable_write'",
                                (scope.workspace, scope.principal),
                            )
                            assert dict(await rows.fetchall()) == {
                                key: "adopted" for _, key in attempts
                            }
                        for run_id in (ref.run_id, original_run, *window_ids):
                            history = await client.get_workflow_handle(run_id).fetch_history()
                            await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            if engine is not None:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 110))
