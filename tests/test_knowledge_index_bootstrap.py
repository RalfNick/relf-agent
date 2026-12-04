"""A replacement vector target can build a baseline after log compaction."""

import asyncio
import uuid

import pytest

from relf_agent import (
    Document,
    IngestionCoordinator,
    InMemoryVectorIndex,
    Scope,
    SourceDocument,
    SQLiteKnowledgeStore,
    SQLiteVectorIndex,
    VectorRetriever,
)
from relf_agent.errors import DefinitionMismatch, MemoryBackendError, ValidationError
from relf_agent.memory import memory_call

from .test_knowledge_changes import knowledge as _knowledge
from .test_knowledge_deletion import postgres
from .test_knowledge_deletion import postgres_dsn as _postgres_dsn
from .test_vector_ingestion_publication import Embedding, LostResponseIndex

knowledge, postgres_dsn = _knowledge, _postgres_dsn
SCOPE = Scope("index-bootstrap", "owner")
BINDING = "a" * 64


class BootstrapEmbedding(Embedding):
    async def embed(self, texts):
        self.calls += 1
        return [[1.0, 0.0] for _ in texts]


async def ingest(store, scope, identity, command, expected):
    return await IngestionCoordinator(store).ingest(
        scope,
        "docs",
        SourceDocument(identity, f"document {command}".encode()),
        command_id=command,
        expected_version=expected,
    )


async def check_live_baseline(store, scope):
    await ingest(store, scope, "b", "one", 0)
    await ingest(store, scope, "z", "two", 0)
    await memory_call(store.put, scope, "docs", Document("m", "legacy"), expected_version=0)
    checkpoint = store.knowledge_index_checkpoint
    await memory_call(checkpoint, scope, "docs", "prior", BINDING)
    await memory_call(checkpoint, scope, "docs", "prior", BINDING, advance=(0, 2))
    assert (
        await memory_call(store.compact_knowledge_changes, scope, "docs", through=2)
    ).removed == 1

    index, embedding = InMemoryVectorIndex(dimensions=2), BootstrapEmbedding()
    retriever = VectorRetriever(store, index, embedding)
    page = await retriever.bootstrap_knowledge_index(scope, "docs", consumer="next", limit=1)
    assert (page.feed_after, page.last_document, page.complete) == (2, "b", False)
    with pytest.raises(DefinitionMismatch):
        await retriever.advance_knowledge_index(scope, "docs", consumer="next")
    with pytest.raises(DefinitionMismatch):
        await VectorRetriever(
            store, InMemoryVectorIndex(dimensions=2), embedding
        ).bootstrap_knowledge_index(scope, "docs", consumer="next")
    with pytest.raises(ValidationError, match="receipt"):
        await memory_call(store.put, scope, "docs", Document("m", "unsafe"), expected_version=1)
    with pytest.raises(ValidationError, match="receipt"):
        await memory_call(store.delete, scope, "docs", "m", expected_version=1)

    await ingest(store, scope, "b", "revise-b", 1)
    await ingest(store, scope, "a", "new-a", 0)
    await memory_call(store.delete, scope, "docs", "z", expected_version=1, command_id="drop-z")
    await memory_call(checkpoint, scope, "docs", "prior", BINDING, advance=(2, 5))
    assert (
        await memory_call(store.compact_knowledge_changes, scope, "docs", through=5)
    ).retained_after == 2

    report = await retriever.bootstrap_knowledge_index(scope, "docs", consumer="next")
    assert (report.feed_after, report.last_document, report.complete) == (2, "m", True)
    assert await retriever.bootstrap_knowledge_index(scope, "docs", consumer="next") == report
    assert await retriever.knowledge_index_position(scope, "docs", consumer="next") == 2
    applied = await retriever.advance_knowledge_index(scope, "docs", consumer="next")
    assert (applied.next_sequence, applied.published, applied.purged) == (5, 2, 1)
    hits = index.search(scope, retriever.index_namespace("docs"), [1, 0], limit=10)
    assert {(hit.document_id, hit.version) for hit in hits} == {("a", 1), ("b", 2), ("m", 1)}
    assert embedding.calls == 4


def test_live_bootstrap_after_compaction_defers_writes_behind_scan_cursor(knowledge):
    asyncio.run(check_live_baseline(knowledge, SCOPE))


def test_postgres_live_bootstrap_after_compaction(postgres_dsn):
    async def run():
        scope = Scope("bootstrap-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as store:
            await check_live_baseline(store, scope)

    asyncio.run(asyncio.wait_for(run(), 20))


def test_bootstrap_retries_verified_write_and_resumes_after_reopen(tmp_path):
    async def run():
        kb, vectors = tmp_path / "knowledge.sqlite", tmp_path / "vectors.sqlite"
        with SQLiteKnowledgeStore(kb) as store:
            for identity in ("a", "b"):
                await ingest(store, SCOPE, identity, identity, 0)
            async_probe = LostResponseIndex()
            embedder = BootstrapEmbedding()
            retry = VectorRetriever(store, async_probe, embedder)
            with pytest.raises(MemoryBackendError):
                await retry.bootstrap_knowledge_index(SCOPE, "docs", consumer="lost", limit=1)
            assert embedder.calls == 1
            await retry.bootstrap_knowledge_index(SCOPE, "docs", consumer="lost", limit=1)
            assert embedder.calls == 1

        counter = BootstrapEmbedding()
        with SQLiteKnowledgeStore(kb) as store, SQLiteVectorIndex(vectors, dimensions=2) as index:
            first = VectorRetriever(store, index, counter)
            page = await first.bootstrap_knowledge_index(
                SCOPE, "docs", consumer="persistent", limit=1
            )
            assert page.last_document == "a" and not page.complete

        with SQLiteKnowledgeStore(kb) as store, SQLiteVectorIndex(vectors, dimensions=2) as index:
            second = VectorRetriever(store, index, counter)
            done = await second.bootstrap_knowledge_index(
                SCOPE, "docs", consumer="persistent", limit=1
            )
            assert done.last_document == "b" and done.complete and counter.calls == 2

    asyncio.run(run())


def test_cancelled_baseline_releases_lease_and_the_same_target_can_continue():
    from relf_agent import InMemoryKnowledgeStore
    from relf_agent.errors import CoordinatorBusy

    async def run():
        started = asyncio.Event()

        class BlockingOnce(BootstrapEmbedding):
            async def embed(self, texts):
                if not started.is_set():
                    started.set()
                    await asyncio.Event().wait()
                return await super().embed(texts)

        source = InMemoryKnowledgeStore()
        index, embedding = InMemoryVectorIndex(dimensions=2), BlockingOnce()
        retriever = VectorRetriever(source, index, embedding)
        await ingest(source, SCOPE, "one", "one", 0)
        task = asyncio.create_task(
            retriever.bootstrap_knowledge_index(SCOPE, "docs", consumer="main")
        )
        try:
            await started.wait()
            with pytest.raises(CoordinatorBusy):
                await retriever.bootstrap_knowledge_index(SCOPE, "docs", consumer="main")
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        with pytest.raises(DefinitionMismatch):
            await retriever.advance_knowledge_index(SCOPE, "docs", consumer="main")
        report = await retriever.bootstrap_knowledge_index(SCOPE, "docs", consumer="main")
        assert report.complete and report.last_document == "one" and embedding.calls == 1
        assert await retriever.knowledge_index_position(SCOPE, "docs", consumer="main") == 1

    asyncio.run(asyncio.wait_for(run(), 10))


def test_empty_baseline_reuses_original_consumer_and_protects_target():
    from relf_agent import InMemoryKnowledgeStore

    async def run():
        store = InMemoryKnowledgeStore()
        retriever = VectorRetriever(store, InMemoryVectorIndex(dimensions=2), BootstrapEmbedding())
        result = await retriever.bootstrap_knowledge_index(SCOPE, "docs", consumer="main")
        assert (result.feed_after, result.last_document, result.complete) == (0, None, True)
        assert await retriever.bootstrap_knowledge_index(SCOPE, "docs", consumer="main") == result
        with pytest.raises(DefinitionMismatch, match="new destination"):
            await retriever.bootstrap_knowledge_index(SCOPE, "docs", consumer="other")
        await ingest(store, SCOPE, "a", "first", 0)
        page = await retriever.advance_knowledge_index(SCOPE, "docs", consumer="main")
        assert page.next_sequence == page.published == 1

    asyncio.run(run())
