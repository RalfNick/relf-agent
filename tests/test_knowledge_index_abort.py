"""Explicit abandonment is durable and releases only the abandoned consumer's obligations."""

import asyncio
import uuid

import pytest

import relf_agent as ralf
from relf_agent.errors import CoordinatorBusy, DefinitionMismatch, NotFound, ValidationError
from relf_agent.memory import memory_call

from .test_knowledge_changes import knowledge as _knowledge
from .test_knowledge_deletion import postgres
from .test_knowledge_deletion import postgres_dsn as _postgres_dsn
from .test_knowledge_index_bootstrap import BootstrapEmbedding, ingest

knowledge, postgres_dsn = _knowledge, _postgres_dsn
SCOPE = ralf.Scope("abandon-bootstrap", "owner")
BINDING = "b" * 64


async def check_abandon(store, scope):
    await ingest(store, scope, "b", "one", 0)
    await ingest(store, scope, "z", "two", 0)
    checkpoint = store.knowledge_index_checkpoint
    await memory_call(checkpoint, scope, "docs", "prior", BINDING)
    await memory_call(checkpoint, scope, "docs", "prior", BINDING, advance=(0, 2))

    target = ralf.InMemoryVectorIndex(dimensions=2)
    embedder = BootstrapEmbedding()
    retriever = ralf.VectorRetriever(store, target, embedder)
    status = retriever.knowledge_index_bootstrap_status
    abort = retriever.abort_knowledge_index_bootstrap
    assert await status(scope, "docs", consumer="replacement") is None
    with pytest.raises(NotFound):
        await abort(scope, "docs", consumer="unknown")
    assert await status(scope, "docs", consumer="unknown") is None

    first = await retriever.bootstrap_knowledge_index(
        scope, "docs", consumer="replacement", limit=1
    )
    assert first.last_document == "b" and not first.complete
    assert await status(scope, "docs", consumer="replacement") == first
    with pytest.raises(DefinitionMismatch, match="reserved"):
        await retriever.advance_knowledge_index(scope, "docs", consumer="overlapping")

    other = ralf.VectorRetriever(store, ralf.InMemoryVectorIndex(dimensions=2), embedder)
    with pytest.raises(DefinitionMismatch):
        await other.abort_knowledge_index_bootstrap(scope, "docs", consumer="replacement")
    with pytest.raises(ValidationError, match="receipt"):
        await memory_call(
            store.put, scope, "docs", ralf.Document("legacy", "now"), expected_version=0
        )

    await ingest(store, scope, "c", "third", 0)
    await ingest(store, scope, "d", "fourth", 0)
    await memory_call(checkpoint, scope, "docs", "prior", BINDING, advance=(2, 4))
    protected = await memory_call(store.compact_knowledge_changes, scope, "docs", through=4)
    assert protected.retained_after == 2

    receipt = await abort(scope, "docs", consumer="replacement")
    assert isinstance(receipt, ralf.KnowledgeIndexBootstrapAbort)
    assert (receipt.feed_after, receipt.last_document) == (2, "b")
    assert await status(scope, "docs", consumer="replacement") == receipt
    assert await abort(scope, "docs", consumer="replacement") == receipt
    assert await status(scope, "other", consumer="replacement") is None
    with pytest.raises(ralf.KnowledgeIndexBootstrapAborted):
        await retriever.bootstrap_knowledge_index(scope, "docs", consumer="replacement")
    with pytest.raises(DefinitionMismatch):
        await retriever.advance_knowledge_index(scope, "docs", consumer="replacement")
    with pytest.raises(DefinitionMismatch, match="new destination"):
        await retriever.bootstrap_knowledge_index(scope, "docs", consumer="alias")

    compacted = await memory_call(store.compact_knowledge_changes, scope, "docs", through=4)
    assert compacted.retained_after == 3
    assert [
        hit.document_id for hit in target.search(scope, retriever.index_namespace("docs"), [1, 0])
    ] == ["b"]
    assert (
        await memory_call(
            store.put, scope, "docs", ralf.Document("legacy", "now"), expected_version=0
        )
        == 1
    )
    fresh = await other.bootstrap_knowledge_index(scope, "docs", consumer="fresh")
    assert fresh.complete and fresh.feed_after == 4
    with pytest.raises(ValidationError, match="complete"):
        await other.abort_knowledge_index_bootstrap(scope, "docs", consumer="fresh")
    assert await other.knowledge_index_position(scope, "docs", consumer="fresh") == 4


def test_abandon_releases_retention_and_preserves_a_terminal_destination(knowledge):
    asyncio.run(check_abandon(knowledge, SCOPE))


def test_postgres_abandon_preserves_receipt_and_releases_retention(postgres_dsn):
    async def run():
        scope = ralf.Scope("abandon-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as store:
            await check_abandon(store, scope)

    asyncio.run(asyncio.wait_for(run(), 15))


def test_abandon_rejects_live_lease_then_fences_expired_publisher(monkeypatch):
    from relf_agent import knowledge_index_bootstrap as bootstrap_module
    from relf_agent import knowledge_index_checkpoint as checkpoint_module

    now = [10.0]
    monkeypatch.setattr(bootstrap_module, "monotonic", lambda: now[0])
    monkeypatch.setattr(checkpoint_module, "monotonic", lambda: now[0])

    async def run():
        entered, finish = asyncio.Event(), asyncio.Event()

        class Slow(BootstrapEmbedding):
            async def embed(self, texts):
                entered.set()
                await finish.wait()
                return await super().embed(texts)

        store = ralf.InMemoryKnowledgeStore()
        target = ralf.InMemoryVectorIndex(dimensions=2)
        retriever = ralf.VectorRetriever(store, target, Slow())
        await ingest(store, SCOPE, "a", "one", 0)
        pending = asyncio.create_task(
            retriever.bootstrap_knowledge_index(SCOPE, "docs", consumer="next", lease_seconds=3)
        )
        try:
            await entered.wait()
            with pytest.raises(CoordinatorBusy):
                await retriever.abort_knowledge_index_bootstrap(SCOPE, "docs", consumer="next")
            now[0] += 3
            receipt = await retriever.abort_knowledge_index_bootstrap(
                SCOPE, "docs", consumer="next"
            )
            assert receipt.last_document is None
        finally:
            finish.set()
        with pytest.raises(ralf.KnowledgeIndexBootstrapAborted):
            await pending
        assert (
            await retriever.knowledge_index_bootstrap_status(SCOPE, "docs", consumer="next")
            == receipt
        )

    asyncio.run(asyncio.wait_for(run(), 10))


def test_named_alias_cannot_reopen_an_abandoned_target_with_intact_history(knowledge):
    async def run():
        await ingest(knowledge, SCOPE, "a", "one", 0)
        await ingest(knowledge, SCOPE, "b", "two", 0)
        target = ralf.InMemoryVectorIndex(dimensions=2)
        retriever = ralf.VectorRetriever(knowledge, target, BootstrapEmbedding())
        result = await retriever.bootstrap_knowledge_index(SCOPE, "docs", consumer="old", limit=1)
        assert not result.complete
        await retriever.abort_knowledge_index_bootstrap(SCOPE, "docs", consumer="old")
        with pytest.raises(DefinitionMismatch, match="reserved"):
            await retriever.knowledge_index_position(SCOPE, "docs", consumer="alias")

    asyncio.run(run())
