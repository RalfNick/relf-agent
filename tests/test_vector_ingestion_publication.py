"""Recover vector publication from the authority and the index's original metadata."""

import asyncio

import pytest

from relf_agent import (
    IngestionCoordinator,
    InMemoryKnowledgeStore,
    InMemoryVectorIndex,
    Scope,
    SourceDocument,
    VectorRetriever,
)
from relf_agent.errors import MemoryBackendError, ValidationError

from .test_vector import ExplicitEmbedding
from .test_vector import index as _index

index = _index
SCOPE = Scope("publish-source", "owner")


class Embedding(ExplicitEmbedding):
    def __init__(self):
        self.calls = 0

    async def embed(self, texts):
        self.calls += 1
        return await super().embed(texts)


class LostResponseIndex(InMemoryVectorIndex):
    def __init__(self):
        super().__init__(dimensions=2)
        self.lose_response = True

    def upsert(self, scope, namespace, entries):
        super().upsert(scope, namespace, entries)
        if self.lose_response:
            self.lose_response = False
            raise MemoryBackendError("simulated response loss after write")


async def ingest(store, text, command, previous_version):
    return await IngestionCoordinator(store).ingest(
        SCOPE,
        "docs",
        SourceDocument("a", text),
        command_id=command,
        expected_version=previous_version,
    )


def test_committed_vectors_recovered_without_reembedding_or_replacing_receipt():
    async def run():
        store, index, embedding = InMemoryKnowledgeStore(), LostResponseIndex(), Embedding()
        original = await ingest(store, b"apple", "original", 0)
        with pytest.raises(MemoryBackendError, match="simulated response loss"):
            await VectorRetriever(store, index, embedding).index_ingested_document(
                SCOPE, "docs", "original"
            )
        resumed = VectorRetriever(store, index, embedding)
        outcome = await resumed.index_ingested_document(SCOPE, "docs", "original")
        assert outcome.status == "already_indexed"
        assert (outcome.document_id, outcome.document_version) == ("a", 1)
        assert embedding.calls == 1
        assert store.ingestion_receipt(SCOPE, "docs", "original") == original

    asyncio.run(run())


def test_original_ingestion_never_publishes_a_new_version_or_foreign_receipt(index):
    async def run():
        store, embedding = InMemoryKnowledgeStore(), Embedding()
        retriever = VectorRetriever(store, index, embedding)
        await ingest(store, b"apple", "original", 0)
        await ingest(store, b"banana", "replacement", 1)
        with pytest.raises(ValidationError, match="version"):
            await retriever.index_ingested_document(SCOPE, "docs", "original")
        with pytest.raises(ValidationError, match="receipt"):
            await retriever.index_ingested_document(
                Scope(SCOPE.workspace, "other"), "docs", "replacement"
            )
        assert embedding.calls == 0
        assert (
            await retriever.index_ingested_document(SCOPE, "docs", "replacement")
        ).status == "published"
        assert (
            await retriever.index_ingested_document(SCOPE, "docs", "replacement")
        ).status == "already_indexed"
        assert embedding.calls == 1

    asyncio.run(run())


def test_complete_read_proof_is_required_before_skipping_embedding(index):
    async def run():
        from relf_agent import VectorEntry

        store, embedding = InMemoryKnowledgeStore(), Embedding()
        retriever = VectorRetriever(store, index, embedding)
        await ingest(store, b"apple", "original", 0)
        (chunk,) = store.chunks(SCOPE, "docs", "a")
        partition = retriever.index_namespace("docs")
        index.upsert(
            SCOPE,
            partition,
            [
                VectorEntry(chunk.chunk_id, "a", 1, "foreign-digest", [0, 1]),
            ],
        )
        assert (
            await retriever.index_ingested_document(SCOPE, "docs", "original")
        ).status == "published"
        (hit,) = index.search(SCOPE, partition, [1, 0])
        assert hit.text_digest == chunk.text_digest and hit.score == 1
        assert embedding.calls == 1

    asyncio.run(run())
