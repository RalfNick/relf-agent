import asyncio
import os
import uuid

import pytest

from relf_agent import (
    Document,
    PostgresVectorIndex,
    RetrievalQuery,
    RuntimeBuilder,
    RuntimeProfile,
    Scope,
    VectorEntry,
)
from relf_agent.errors import MemoryBackendError, ValidationError


def profile(**config):
    return RuntimeProfile(
        "pgvector-hybrid",
        "1",
        {"default": {"adapter": "offline-echo"}},
        components={"knowledge": {"adapter": "postgres-pgvector-hybrid", "config": config}},
    )


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"dimensions": 16001}, "dimensions"),
        ({"index_schema": "x" * 64}, "schema"),
        ({"index_schema": "\ud800"}, "UTF-8"),
        ({"url_env": "UNUSED"}, "Unknown hybrid knowledge"),
    ],
)
def test_invalid_pgvector_profile_fails_before_connect(tmp_path, monkeypatch, overrides, message):
    monkeypatch.setenv("RELF_FIXTURE_PG", "unused")
    config = {
        "dsn_env": "RELF_FIXTURE_PG",
        "backend_id": "knowledge",
        "index_backend_id": "database",
        "collection": "vectors",
        **overrides,
    }
    with pytest.raises(ValidationError, match=message):
        asyncio.run(RuntimeBuilder().abuild(profile(**config), tmp_path / "runs.sqlite"))
    assert not list(tmp_path.iterdir())


def pgvector_dsn():
    dsn = os.getenv("RALF_TEST_PGVECTOR_DSN")
    if not dsn:
        pytest.skip("requires PostgreSQL with installed pgvector extension")
    return dsn


def test_pgvector_exact_search_pins_schema_and_scopes_all_mutations():
    dsn = pgvector_dsn()

    async def run():
        from psycopg import AsyncConnection, sql

        async with await AsyncConnection.connect(dsn, autocommit=True) as connection:
            schema = "vector_fixture_" + uuid.uuid4().hex
            await connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            first = PostgresVectorIndex(
                connection, backend_id="database", collection="first", dimensions=2, schema=schema
            )
            second = PostgresVectorIndex(
                connection, backend_id="database", collection="other", dimensions=3, schema=schema
            )
            try:
                with pytest.raises(MemoryBackendError, match="initialize"):
                    await first.search(Scope(), "docs", (1, 0))
                with pytest.raises(MemoryBackendError, match="table"):
                    await first.initialize()
                await asyncio.gather(first.initialize(create=True), second.initialize(create=True))
                await connection.execute("SET search_path TO pg_catalog")
                scope, elsewhere = Scope("work", "one"), Scope("work", "two")
                await first.upsert(
                    scope,
                    "docs",
                    [
                        VectorEntry("z", "z", 1, "one", (1e308, 0)),
                        VectorEntry("a", "a", 1, "two", (1, 0)),
                        VectorEntry("opposed", "opposed", 1, "three", (-1, 0)),
                    ],
                )
                await first.upsert(elsewhere, "docs", [VectorEntry("a", "a", 1, "four", (1, 0))])
                await first.upsert(scope, "other", [VectorEntry("a", "a", 1, "five", (1, 0))])
                await second.upsert(scope, "docs", [VectorEntry("a", "a", 1, "six", (1, 0, 0))])
                hits = await first.search(scope, "docs", (1, 0), limit=3)
                assert [hit.chunk_id for hit in hits] == ["a", "z", "opposed"]
                assert [hit.score for hit in hits] == pytest.approx([1, 1, -1])
                with pytest.raises(MemoryBackendError):
                    await first.upsert(
                        scope,
                        "docs",
                        [
                            VectorEntry("valid", "valid", 1, "four", (1, 0)),
                            VectorEntry("invalid", "invalid", 2**63, "five", (1, 0)),
                        ],
                    )
                assert await first.search(scope, "docs", (1, 0)) == hits
                await first.upsert(scope, "docs", [VectorEntry("a", "a", 2, "revised", (0, 1))])
                [most_similar] = await first.search(scope, "docs", (0, 1), limit=1)
                assert (most_similar.version, most_similar.text_digest) == (2, "revised")
                await first.delete_document(scope, "docs", "a")
                assert [hit.chunk_id for hit in await first.search(scope, "docs", (1, 0))] == [
                    "z",
                    "opposed",
                ]
                for index, region, namespace, query, expected in [
                    (first, elsewhere, "docs", (1, 0), "four"),
                    (first, scope, "other", (1, 0), "five"),
                    (second, scope, "docs", (1, 0, 0), "six"),
                ]:
                    [hit] = await index.search(region, namespace, query)
                    assert hit.text_digest == expected
                mismatch = PostgresVectorIndex(
                    connection,
                    backend_id="database",
                    collection="first",
                    dimensions=3,
                    schema=schema,
                )
                with pytest.raises(ValidationError, match="dimensions"):
                    await mismatch.initialize(create=True)
                await mismatch.aclose()
                await first.aclose()
                assert not connection.closed
                with pytest.raises(MemoryBackendError, match="closed"):
                    await first.search(scope, "docs", (1, 0))
            finally:
                await first.aclose()
                await second.aclose()
                await connection.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
                )

    asyncio.run(run())


def test_pgvector_hybrid_preserves_source_validation_after_reopen(tmp_path, monkeypatch):
    monkeypatch.setenv("RELF_FIXTURE_PG", pgvector_dsn())
    namespace = "fixture_" + uuid.uuid4().hex
    config = {
        "dsn_env": "RELF_FIXTURE_PG",
        "backend_id": "postgres-knowledge",
        "index_backend_id": "postgres-vectors",
        "collection": namespace,
        "namespace": namespace,
        "dimensions": 8,
        "query_embedding_cache": {"type": "memory"},
    }

    async def run():
        builder = RuntimeBuilder(base_dir=tmp_path)
        current = await builder.abuild(profile(**config, initialize=True), tmp_path / "runs.sqlite")
        scope = current.scope
        try:
            original = current.knowledge.retriever
            vector = original.retrievers["vector"]
            assert vector.index.connection is original.store.connection
            await original.store.put(
                scope, namespace, Document("guide", "pool timeout diagnosis"), expected_version=0
            )
            await vector.index_document(scope, namespace, "guide")
            references = await current.knowledge.references(scope, "pool timeout")
            assert len(references) == 1
            await current.knowledge.validate(scope, references)
            first_identity = current.knowledge.identity
        finally:
            await current.aclose()
        assert vector.index.connection.closed

        reopened = await builder.abuild(profile(**config), tmp_path / "runs.sqlite")
        try:
            assert reopened.knowledge.identity == first_identity
            hybrid = reopened.knowledge.retriever
            vector = hybrid.retrievers["vector"]
            result = await hybrid.retrieve(scope, namespace, RetrievalQuery("pool timeout"))
            assert [item.text for item in result.items] == ["pool timeout diagnosis"]
            await hybrid.store.delete(scope, namespace, "guide", expected_version=1)
            assert await vector.index.search(scope, vector.index_namespace(namespace), (1,) * 8)
            assert not (
                await hybrid.retrieve(scope, namespace, RetrievalQuery("pool timeout"))
            ).items
            with pytest.raises(ValidationError, match="unavailable"):
                await reopened.knowledge.validate(scope, references)
        finally:
            await reopened.aclose()

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_pgvector_temporal_approval_recovery_keeps_original_run(tmp_path, monkeypatch):
    from temporalio.client import Client

    import relf_agent as r
    from relf_agent.temporal import replay_temporal_history

    monkeypatch.setenv("RELF_FIXTURE_PG", pgvector_dsn())

    class Reader:
        identity = {"kind": "pgvector-test-reader", "version": "1"}

        async def complete(self, messages, tools):
            if any(message["role"] == "tool" for message in messages):
                return r.ModelResponse(output="verified")
            assert "pool timeout evidence" in str(messages)
            models.append("read")
            return r.ModelResponse(tool_calls=(r.ToolCall("lookup", {}, "fixture-call"),))

    async def lookup(arguments, context):
        calls.append(context.effect_key)
        return "inspected"

    models, calls = [], []

    def tools(config, context):
        registry = r.ToolRegistry()
        registry.register(
            r.ToolSpec(
                "lookup", "Lookup", {"type": "object"}, effect="read_only", requires_approval=True
            ),
            lookup,
        )
        return registry

    async def run():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "pgvector-fixture-" + uuid.uuid4().hex
        scope = Scope("pgvector-fixture", queue)
        spec = r.AgentSpec("answer", "Use knowledge", ("lookup",))
        config = {
            "dsn_env": "RELF_FIXTURE_PG",
            "backend_id": "fixture-db",
            "index_backend_id": "fixture-vector-db",
            "namespace": queue,
            "collection": queue,
            "dimensions": 8,
        }
        provision = await RuntimeBuilder(base_dir=tmp_path).abuild(
            profile(**config, initialize=True), tmp_path / "ingestion.sqlite", scope=scope
        )
        try:
            hybrid = provision.knowledge.retriever
            await hybrid.store.put(
                scope, queue, Document("guide", "pool timeout evidence"), expected_version=0
            )
            await hybrid.retrievers["vector"].index_document(scope, queue, "guide")
        finally:
            await provision.aclose()
        registry = r.ComponentRegistry()
        registry.register("provider", "fixture-reader", lambda config, context: Reader())
        registry.register("tools", "fixture-lookup", tools)
        builder = r.TemporalRuntimeBuilder(registry, base_dir=tmp_path)
        definition = r.TemporalProfile(
            "pgvector-test",
            "1",
            {"default": {"adapter": "fixture-reader"}},
            components={
                "tools": {"adapter": "fixture-lookup"},
                "knowledge": {"adapter": "postgres-pgvector-hybrid", "config": config},
            },
        )
        original = release = None
        for first in (True, False):
            assembly = await builder.abuild(definition, scope=scope)
            try:
                if first:
                    release = assembly.release
                else:
                    assert assembly.release == release
                await assembly.start_worker(client, task_queue=queue)
                engine = assembly.create_engine(client, task_queue=queue, activity_timeout=10)
                handle = await engine.submit(spec, "pool timeout", command_id="submit")
                pending = await engine.drive(handle.run_id, wait_seconds=20)
                assert pending.state == "waiting_approval", pending
                assert models == ["read"] and not calls
                if first:
                    original = handle
                    continue
                assert handle == original
                [approval] = pending.pending
                control = (handle.run_id, approval["action_id"], approval["digest"])
                receipt = await engine.approve(*control, command_id="approve")
                assert await engine.approve(*control, command_id="approve") == receipt
                done = await engine.drive(handle.run_id, wait_seconds=20)
                assert (done.state, done.result) == ("succeeded", "verified"), (
                    done.error,
                    done.actions,
                    calls,
                    models,
                )
                assert len(calls) == 1 and models == ["read"]
                await replay_temporal_history(
                    await client.get_workflow_handle(handle.run_id).fetch_history(),
                    namespace=client.namespace,
                )
            finally:
                await assembly.aclose(wait_timeout=25)

    asyncio.run(asyncio.wait_for(run(), timeout=100))
