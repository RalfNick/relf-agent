"""Publish current vectors before pruning by an authoritative version boundary."""

import asyncio

import pytest

from relf_agent import (
    Document,
    InMemoryKnowledgeStore,
    InMemoryVectorIndex,
    RetrievalQuery,
    Scope,
    VectorEntry,
    VectorRetriever,
)
from relf_agent.errors import MemoryBackendError, ValidationError

from .test_vector import ExplicitEmbedding
from .test_vector import index as _index

index = _index

SCOPE = Scope("vector-lifecycle", "owner")


def test_failed_reindex_preserves_existing_results():
    class Index(InMemoryVectorIndex):
        failing = False

        def upsert(self, scope, namespace, entries):
            if self.failing:
                raise MemoryBackendError("test transport failure")
            super().upsert(scope, namespace, entries)

    async def run():
        store, index = InMemoryKnowledgeStore(), Index(dimensions=2)
        retriever = VectorRetriever(store, index, ExplicitEmbedding())
        store.put(SCOPE, "docs", Document("a", "apple"), expected_version=0)
        await retriever.index_document(SCOPE, "docs", "a")
        index.failing = True
        with pytest.raises(MemoryBackendError):
            await retriever.index_document(SCOPE, "docs", "a")
        (hit,) = (await retriever.retrieve(SCOPE, "docs", RetrievalQuery("query"))).items
        assert hit.version == 1

    asyncio.run(run())


def test_late_stale_publish_cannot_remove_or_hide_a_newer_version():
    async def run():
        entered, resume = asyncio.Event(), asyncio.Event()

        class Index(InMemoryVectorIndex):
            async def upsert(self, scope, namespace, entries):
                if entries and entries[0].version == 1:
                    entered.set()
                    await resume.wait()
                super().upsert(scope, namespace, entries)

        store, index = InMemoryKnowledgeStore(), Index(dimensions=2)
        old = VectorRetriever(store, index, ExplicitEmbedding())
        new = VectorRetriever(store, index, ExplicitEmbedding())
        store.put(SCOPE, "docs", Document("a", "apple"), expected_version=0)
        task = asyncio.create_task(old.index_document(SCOPE, "docs", "a"))
        try:
            async with asyncio.timeout(2):
                await entered.wait()
            store.put(SCOPE, "docs", Document("a", "banana"), expected_version=1)
            await new.index_document(SCOPE, "docs", "a")
        finally:
            resume.set()
        with pytest.raises(ValidationError, match="changed"):
            await task
        (item,) = (await new.retrieve(SCOPE, "docs", RetrievalQuery("query", limit=1))).items
        assert item.version == 2 and item.text == "banana"

    asyncio.run(run())


def test_prune_is_scoped_and_cannot_remove_a_newer_version(index):
    for scope, namespace, identity in (
        (SCOPE, "docs", "a"),
        (SCOPE, "docs", "b"),
        (SCOPE, "other", "a"),
        (Scope(SCOPE.workspace, "another"), "docs", "a"),
    ):
        index.upsert(
            scope,
            namespace,
            [
                VectorEntry(identity + str(version), identity, version, "digest", [1, 0])
                for version in (1, 2, 3)
            ],
        )
    index.prune_document(SCOPE, "docs", "a", through_version=2)
    index.prune_document(SCOPE, "docs", "a", through_version=2)
    assert {
        (hit.document_id, hit.version) for hit in index.search(SCOPE, "docs", [1, 0], limit=9)
    } == {
        ("a", 3),
        ("b", 1),
        ("b", 2),
        ("b", 3),
    }
    assert len(index.search(SCOPE, "other", [1, 0])) == 3
    assert len(index.search(Scope(SCOPE.workspace, "another"), "docs", [1, 0])) == 3


def test_original_delete_receipt_cleans_vectors_without_touching_recreated_document(index):
    async def run():
        store = InMemoryKnowledgeStore()
        retriever = VectorRetriever(store, index, ExplicitEmbedding())
        namespace = retriever.index_namespace("docs")
        store.put(SCOPE, "docs", Document("a", "apple"), expected_version=0)
        await retriever.index_document(SCOPE, "docs", "a")
        old = store.chunks(SCOPE, "docs", "a")[0]
        store.delete(SCOPE, "docs", "a", expected_version=1, command_id="delete")
        assert index.search(SCOPE, namespace, [1, 0])[0].version == 1
        with pytest.raises(ValidationError, match="receipt"):
            await retriever.purge_deleted_document(
                Scope(SCOPE.workspace, "another"), "docs", "delete"
            )
        store.put(SCOPE, "docs", Document("a", "banana"), expected_version=2)
        await retriever.index_document(SCOPE, "docs", "a")
        # Simulate physical residue from a late or downgraded writer.
        index.upsert(SCOPE, namespace, [VectorEntry(old.chunk_id, "a", 1, old.text_digest, [1, 0])])
        for _ in range(2):
            receipt = await retriever.purge_deleted_document(SCOPE, "docs", "delete")
            assert receipt.document_version == 2
        (remaining,) = index.search(SCOPE, namespace, [1, 0])
        assert remaining.version == 3

    asyncio.run(run())
