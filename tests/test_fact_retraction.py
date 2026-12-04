"""Retraction uses the original Facts CAS and invalidates future recall."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import MemoryBackendError, ValidationError
from relf_agent.memory import memory_call
from tests.test_fact_index import Embedding
from tests.test_redis_memory_adapter import redis_service as redis_service


@asynccontextmanager
async def fact_store(backend, path, redis_url=None):
    if backend == "redis":
        from relf_agent.redis_memory import RedisMemory

        store = await RedisMemory.connect(redis_url, backend_id="retract-redis")
        close = store.aclose
    elif backend == "postgres":
        from relf_agent.postgres import PostgresMemory

        dsn = os.getenv("RALF_TEST_POSTGRES_DSN")
        if not dsn:
            pytest.skip("requires actual PostgreSQL")
        store = await PostgresMemory.connect(dsn, backend_id="retract-postgres")
        close = store.aclose
    else:
        store = r.InMemoryMemory() if backend == "memory" else r.SQLiteMemory(path)
        close = store.close
    try:
        if backend == "postgres":
            await store.initialize()
        yield store
    finally:
        await memory_call(close)


@pytest.mark.parametrize("backend", ["memory", "sqlite", "redis", "postgres"])
def test_retraction_cas_isolates_scope_and_excludes_fact_from_recall(tmp_path, request, backend):
    redis_url = request.getfixturevalue("redis_service") if backend == "redis" else None

    async def run():
        scope = r.Scope("retract", uuid.uuid4().hex)
        other = r.Scope("retract", "other-" + scope.principal)
        key, namespace, db = "language", "preferences", tmp_path / "facts.sqlite"
        async with fact_store(backend, db, redis_url) as store:
            put = store.put_fact
            await memory_call(put, scope, namespace, key, "old", expected_version=0)
            await memory_call(put, other, namespace, key, "other profile", expected_version=0)
            original = (await memory_call(store.recall, scope, namespace, r.RecallQuery())).items
            assert [item["value"] for item in original] == ["old"]
            assert await r.retract_fact(store, scope, namespace, key, expected_version=1) == 2
            with pytest.raises(ValidationError, match="no longer current"):
                await memory_call(store.validate_facts, scope, namespace, original)
            with pytest.raises(ValidationError, match="version conflict"):
                await r.retract_fact(store, scope, namespace, key, expected_version=1)
            with pytest.raises(ValidationError, match="version conflict"):
                await memory_call(put, scope, namespace, key, "stale write", expected_version=1)
            assert await memory_call(store.facts, scope, namespace) == []
            assert (await memory_call(store.recall, scope, namespace, r.RecallQuery())).items == []
            assert [item["value"] for item in await memory_call(store.facts, other, namespace)] == [
                "other profile"
            ]
            assert await memory_call(store.inspect_fact, scope, namespace, key) == {
                "key": key,
                "value": None,
                "version": 2,
                "expires_at": 0.0,
            }
            assert await memory_call(put, scope, namespace, key, "new", expected_version=2) == 3
            assert [item["value"] for item in await memory_call(store.facts, scope, namespace)] == [
                "new"
            ]
        if backend == "sqlite":
            async with fact_store(backend, db) as reopened:
                assert reopened.facts(scope, namespace)[0]["version"] == 3

    asyncio.run(run())


def test_retraction_of_missing_or_invalid_version_never_creates_a_fact():
    async def run():
        store = r.InMemoryMemory()
        scope = r.Scope()
        for version in (False, 0, -1, 1.0):
            with pytest.raises(ValidationError, match="expected_version"):
                await r.retract_fact(store, scope, "facts", "missing", expected_version=version)
        with pytest.raises(ValidationError, match="version conflict"):
            await r.retract_fact(store, scope, "facts", "missing", expected_version=1)
        assert store.inspect_fact(scope, "facts", "missing") is None

    asyncio.run(run())


def test_retraction_requires_original_backend_commit_version():
    class InvalidReceipt:
        async def put_fact(self, *args, **kwargs):
            return True

    with pytest.raises(MemoryBackendError, match="retraction version"):
        asyncio.run(
            r.retract_fact(InvalidReceipt(), r.Scope(), "facts", "existing", expected_version=1)
        )


def test_retraction_blocks_the_old_index_and_survives_rebuild():
    async def run():
        scope = r.Scope()
        source = r.InMemoryMemory()
        source.put_fact(scope, "facts", "preference", "needle", expected_version=0)
        indexed = r.IndexedMemoryStore(
            source,
            Embedding(),
            r.InMemoryVectorIndex(dimensions=2),
            r.FactIndexCatalog(r.InMemoryMemory()),
        )
        first = await indexed.rebuild(scope, "facts")
        query = r.RecallQuery(text="needle")
        before = await indexed.recall(scope, "facts", query)
        assert [item["value"] for item in before.items] == ["needle"]
        assert await r.retract_fact(indexed, scope, "facts", "preference", expected_version=1) == 2
        with pytest.raises(ValidationError):
            await indexed.validate_facts(scope, "facts", before.items)
        with pytest.raises(ValidationError, match="rebuild required"):
            await indexed.recall(scope, "facts", query)
        second = await indexed.rebuild(scope, "facts")
        assert second["build_id"] != first["build_id"] and second["expired"] == 1
        assert (await indexed.recall(scope, "facts", query)).items == []

    asyncio.run(run())


def test_reopened_local_session_recalls_no_retracted_value(tmp_path):
    class Provider:
        identity = {"kind": "fact-retraction-session", "version": "1"}

        def __init__(self):
            self.requests = []

        async def complete(self, messages, tools):
            self.requests.append(str(messages))
            return r.ModelResponse("answered")

    async def run():
        scope = r.Scope("workspace", "customer")
        provider = Provider()
        spec = r.AgentSpec("preferences", "Answer the user.")
        db = tmp_path / "facts.sqlite"
        for turn in (1, 2):
            async with fact_store("sqlite", db) as memory:
                if turn == 1:
                    memory.put_fact(
                        scope, spec.name, "key", "withdraw-this-example", expected_version=0
                    )
                else:
                    assert (
                        await r.retract_fact(memory, scope, spec.name, "key", expected_version=1)
                        == 2
                    )
                engine = r.LocalEngine(
                    r.SQLiteStore(tmp_path / "runs.sqlite"),
                    providers={"default": provider},
                    tools=r.ToolRegistry(),
                    memory_store=memory,
                    scope=scope,
                )
                async with r.Runtime(engine, owned=True) as host:
                    session = await host.create_agent(spec).open_session("notes", command_id="open")
                    handle = await session.submit("Recall preferences", command_id=str(turn))
                    assert (await handle.wait(wait_timeout=10)).snapshot.state == "succeeded"
                    assert handle.turn.turn_seq == turn
                    async with asyncio.timeout(5):
                        while (await session.status()).busy:  # noqa: ASYNC110
                            await asyncio.sleep(0.01)
        assert "withdraw-this-example" in provider.requests[0]
        assert "withdraw-this-example" not in provider.requests[1]

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_reopened_worker_keeps_historical_output_and_omits_retracted_fact(tmp_path):
    from temporalio.client import Client

    from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history

    class Provider:
        identity = {"kind": "fact-retraction-temporal", "version": "1"}

        def __init__(self):
            self.requests = []

        async def complete(self, messages, tools):
            self.requests.append(str(messages))
            return r.ModelResponse("answered")

    async def run():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "fact-retraction-" + uuid.uuid4().hex
        scope = r.Scope("workspace", queue)
        spec = r.AgentSpec("preferences", "Answer the user.")
        provider = Provider()
        version, prior = 0, None
        for turn in (1, 2):
            async with fact_store("sqlite", tmp_path / "temporal-facts.sqlite") as memory:
                if turn == 1:
                    version = memory.put_fact(
                        scope, spec.name, "key", "withdraw-this-example", expected_version=0
                    )
                else:
                    assert (
                        await r.retract_fact(
                            memory, scope, spec.name, "key", expected_version=version
                        )
                        == 2
                    )
                execution = r.TemporalRuntime(
                    providers={"default": provider},
                    tools=r.ToolRegistry(),
                    facts=memory,
                )
                engine = TemporalEngine(
                    client, task_queue=queue, release=execution.orchestration_release, scope=scope
                )
                async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as host:
                        agent = host.create_agent(spec)
                        handle = await agent.submit("Recall preferences", command_id=str(turn))
                        status = (await handle.wait(wait_timeout=15)).snapshot
                        assert (status.state, status.result) == ("succeeded", "answered")
                        if prior:
                            original = await host.aattach(prior)
                            assert (await original.status()).result == "answered"
                        prior = handle.ref
                history = await client.get_workflow_handle(handle.ref.run_id).fetch_history()
                (tmp_path / f"retract-{turn}-history.json").write_text(history.to_json())
                await replay_temporal_history(history, namespace=client.namespace)
        assert "withdraw-this-example" in provider.requests[0]
        assert "withdraw-this-example" not in provider.requests[1]

    asyncio.run(asyncio.wait_for(run(), 65))
