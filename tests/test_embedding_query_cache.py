import asyncio
import os
import sqlite3
import uuid

import pytest

from relf_agent import (
    Document,
    InMemoryEmbeddingCache,
    InMemoryKnowledgeStore,
    InMemoryVectorIndex,
    RuntimeBuilder,
    RuntimeProfile,
    Scope,
    SQLiteEmbeddingCache,
    VectorRetriever,
)
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.retrieval import RetrievalQuery


class CountingEmbedding:
    dimensions = 2

    def __init__(self, model="fixture"):
        self.identity = {"model": model, "version": "1"}
        self.calls = []

    async def embed(self, texts):
        self.calls.extend(texts)
        return [[1, 0] for text in texts]


def retriever(cache, *, embedding=None, store=None, index=None):
    return VectorRetriever(
        store or InMemoryKnowledgeStore(),
        index or InMemoryVectorIndex(dimensions=2),
        embedding or CountingEmbedding(),
        query_embedding_cache=cache,
    )


def test_hit_reuses_only_vector_and_preserves_index_and_source_validation():
    async def run():
        cached = retriever(InMemoryEmbeddingCache())
        scope, namespace = Scope(), "docs"
        store, index, embedding = cached.store, cached.index, cached.embedding
        uncached = VectorRetriever(store, index, embedding)
        assert cached.index_namespace(namespace) == uncached.index_namespace(namespace)
        assert "query_embedding_cache" not in uncached.identity
        store.put(scope, namespace, Document("one", "first source"), expected_version=0)
        await uncached.index_document(scope, namespace, "one")
        query = RetrievalQuery("answer")
        first = await cached.retrieve(scope, namespace, query)
        assert first.items[0].text == "first source"
        assert await cached.retrieve(scope, namespace, query) == first
        store.put(scope, namespace, Document("one", "new source"), expected_version=1)
        assert not (await cached.retrieve(scope, namespace, query)).items
        await cached.index_document(scope, namespace, "one")
        assert (await cached.retrieve(scope, namespace, query)).items[0].text == "new source"
        assert embedding.calls == ["first source", "answer", "new source"]

    asyncio.run(run())


def test_key_includes_exact_text_workspace_principal_namespace_and_model():
    async def run():
        cache = InMemoryEmbeddingCache()
        default = retriever(cache)
        for scope, namespace, text in [
            (Scope(), "docs", "pool"),
            (Scope("another"), "docs", "pool"),
            (Scope(principal="another"), "docs", "pool"),
            (Scope(), "other", "pool"),
            (Scope(), "docs", "Pool"),
            (Scope(), "docs", "pool"),
        ]:
            await default.retrieve(scope, namespace, RetrievalQuery(text))
        assert default.embedding.calls == ["pool", "pool", "pool", "pool", "Pool"]
        other = retriever(cache, embedding=CountingEmbedding("another-model"))
        await other.retrieve(Scope(), "docs", RetrievalQuery("pool"))
        assert other.embedding.calls == ["pool"]

    asyncio.run(run())


@pytest.mark.parametrize("persistent", [False, True])
def test_ttl_and_capacity_are_bounded(tmp_path, monkeypatch, persistent):
    import relf_agent.embedding_cache as module

    now = 100
    monkeypatch.setattr(module, "_now", lambda: now)
    args = {"ttl_seconds": 10, "max_entries": 2}
    cache = (
        SQLiteEmbeddingCache(tmp_path / "cache.sqlite", **args)
        if persistent
        else InMemoryEmbeddingCache(**args)
    )
    try:
        for key in ("a", "b", "c"):
            cache.put(key, (1.0, 0.0))
            now += 1
        assert cache.get("a") is None
        assert cache.get("b") == (1.0, 0.0)
        now = 111
        assert cache.get("b") is None
        assert cache.get("c") == (1.0, 0.0)
    finally:
        if persistent:
            cache.close()


def test_sqlite_reopen_and_configured_policy_are_versioned(tmp_path):
    async def run():
        path = tmp_path / "cache.sqlite"
        query = RetrievalQuery("private query text")
        with SQLiteEmbeddingCache(path) as first:
            original = retriever(first)
            await original.retrieve(Scope(), "docs", query)
            assert original.embedding.calls == [query.text]
        with SQLiteEmbeddingCache(path) as second:
            reopened = retriever(second)
            await reopened.retrieve(Scope(), "docs", query)
            assert not reopened.embedding.calls
        assert query.text.encode() not in path.read_bytes()
        with SQLiteEmbeddingCache(path, ttl_seconds=10) as third:
            tighter = retriever(third)
            await tighter.retrieve(Scope(), "docs", query)
            assert tighter.embedding.calls == [query.text]

    asyncio.run(run())


def test_async_cache_failure_or_wrong_dimensions_recomputes_without_caching_failures():
    class Cache:
        identity = {"kind": "fixture-cache"}

        def __init__(self):
            self.writes = []

        async def get(self, _key):
            if self.writes:
                raise OSError("fixture lookup failed")
            return [1, 0, 1]

        async def put(self, key, vector):
            self.writes.append((key, vector))
            raise OSError("fixture write failed")

    class FlakyEmbedding(CountingEmbedding):
        async def embed(self, texts):
            if not self.calls:
                self.calls.extend(texts)
                return [[0, 0]]
            return await super().embed(texts)

    async def run():
        cache = Cache()
        cached = retriever(cache, embedding=FlakyEmbedding())
        query = RetrievalQuery("answer")
        with pytest.raises(ValidationError, match="non-zero norm"):
            await cached.retrieve(Scope(), "docs", query)
        assert not cache.writes
        for _ in range(2):
            await cached.retrieve(Scope(), "docs", query)
        assert len(cache.writes) == 2 and cache.writes[0] == cache.writes[1]
        assert len(cached.embedding.calls) == 3

    asyncio.run(run())


@pytest.mark.parametrize("cancel", [False, True])
def test_async_cache_lookup_preserves_drift_and_cancellation(cancel):
    async def run():
        entered, release = asyncio.Event(), asyncio.Event()

        class Cache(InMemoryEmbeddingCache):
            async def get(self, key):
                entered.set()
                await release.wait()
                return super().get(key)

        cached = retriever(Cache())
        task = asyncio.create_task(cached.retrieve(Scope(), "docs", RetrievalQuery("answer")))
        await entered.wait()
        if cancel:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            cached.query_embedding_cache = Cache()
            release.set()
            with pytest.raises(DefinitionMismatch):
                await task
        assert not cached.embedding.calls

    asyncio.run(run())


def profile(cache):
    return RuntimeProfile(
        "cached-hybrid",
        "1",
        {"default": {"adapter": "offline-echo"}},
        components={
            "knowledge": {
                "adapter": "sqlite-hybrid",
                "config": {"query_embedding_cache": cache},
            }
        },
    )


def test_profile_owns_sqlite_cache_and_resolves_configured_path(tmp_path):
    runtime = RuntimeBuilder(base_dir=tmp_path).build(
        profile({"type": "sqlite", "path": "cache/vectors.sqlite", "max_entries": 2}),
        tmp_path / "runs.sqlite",
    )
    try:
        branch = runtime.knowledge.retriever.retrievers["vector"]
        cache = branch.query_embedding_cache
        assert isinstance(cache, SQLiteEmbeddingCache)
        assert (tmp_path / "cache" / "vectors.sqlite").exists()
        cache.put("test", (1.0, 0.0))
    finally:
        runtime.close()
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        cache.get("test")


@pytest.mark.parametrize(
    "cache",
    [None, {"type": "unknown"}, {"type": "memory", "path": "unused"}, {"ttl_seconds": True}],
)
def test_invalid_cache_is_rejected_before_assembly(tmp_path, cache):
    with pytest.raises(ValidationError, match="[Cc]ache"):
        RuntimeBuilder(base_dir=tmp_path).build(profile(cache), tmp_path / "runs.sqlite")
    assert not list(tmp_path.iterdir())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_worker_replacement_reuses_vector_and_rechecks_source(tmp_path):
    from temporalio.client import Client

    from relf_agent import AgentSpec, KnowledgeContext, ModelResponse, ToolRegistry
    from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
    from relf_agent.temporal_activities import TemporalRuntime

    class Reader:
        identity = {"kind": "query-cache-test-reader", "version": "1"}

        async def complete(self, messages, tools):
            has_source = any("answer source" in message.get("content", "") for message in messages)
            return ModelResponse(output="present" if has_source else "absent")

    async def run():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "embedding-cache-" + uuid.uuid4().hex
        scope, namespace = Scope(queue), "docs"
        store = InMemoryKnowledgeStore()
        index = InMemoryVectorIndex(dimensions=2)
        store.put(scope, namespace, Document("one", "answer source"), expected_version=0)
        pending = []
        spec = AgentSpec("answer", "Use references")
        for phase in (0, 1):
            with SQLiteEmbeddingCache(tmp_path / "cache.sqlite") as cache:
                vector = retriever(cache, store=store, index=index)
                if phase == 0:
                    await vector.index_document(scope, namespace, "one")
                else:
                    store.put(scope, namespace, Document("one", "updated"), expected_version=1)
                runtime = TemporalRuntime(
                    providers={"default": Reader()},
                    tools=ToolRegistry(),
                    knowledge=KnowledgeContext(vector, namespace=namespace),
                )
                engine = TemporalEngine(
                    client,
                    task_queue=queue,
                    release=runtime.manifest,
                    scope=scope,
                    activity_timeout=5,
                    drive_timeout=20,
                )
                try:
                    async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                        if pending:
                            original = await engine.submit(
                                spec, "answer query", command_id="query-0"
                            )
                            assert original.run_id == pending[0].workflow_id
                            assert (await engine.drive(original.run_id)).result == "present"
                        handle = await engine.submit(
                            spec, "answer query", command_id=f"query-{phase}"
                        )
                        result = await engine.drive(handle.run_id)
                        assert result.state == "succeeded", result
                        assert result.result == ("present" if phase == 0 else "absent")
                        history = await client.get_workflow_handle(handle.run_id).fetch_history()
                        pending.append(history)
                    assert vector.embedding.calls == (
                        ["answer source", "answer query"] if phase == 0 else []
                    )
                finally:
                    await engine.aclose()
        for history in pending:
            await replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), timeout=60))
