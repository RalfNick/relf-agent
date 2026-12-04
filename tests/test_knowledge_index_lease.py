"""Fence named index pages to a live worker without holding a data transaction."""

import asyncio
import uuid

import pytest

from relf_agent import (
    IngestionCoordinator,
    InMemoryVectorIndex,
    PostgresKnowledgeStore,
    Scope,
    SourceDocument,
    VectorRetriever,
)
from relf_agent.errors import CoordinatorBusy

from .test_knowledge_changes import knowledge as _knowledge
from .test_knowledge_deletion import postgres
from .test_knowledge_deletion import postgres_dsn as _postgres_dsn
from .test_vector_ingestion_publication import SCOPE, Embedding, ingest

knowledge, postgres_dsn = _knowledge, _postgres_dsn
BINDING = "1" * 64
FIRST, SECOND = "a" * 32, "b" * 32


def test_expired_owner_cannot_renew_commit_or_release_successor(knowledge, monkeypatch):
    class Clock:
        value = 100

        def __call__(self):
            return self.value

    clock = Clock()
    monkeypatch.setattr("relf_agent.knowledge_index_checkpoint.monotonic", clock)
    monkeypatch.setattr("relf_agent.knowledge_index_checkpoint.time", clock)
    asyncio.run(ingest(knowledge, b"apple", "one", 0))
    key = (SCOPE, "docs", "index", BINDING)
    checkpoint, lease = knowledge.knowledge_index_checkpoint, knowledge.knowledge_index_lease
    assert checkpoint(*key) == 0
    assert lease(*key, operation="acquire", token=FIRST, seconds=2) == 0
    with pytest.raises(CoordinatorBusy):
        lease(*key, operation="acquire", token=SECOND, seconds=2)
    with pytest.raises(CoordinatorBusy):
        checkpoint(*key, advance=(0, 1))
    clock.value += 2
    assert lease(*key, operation="acquire", token=SECOND, seconds=2) == 0
    with pytest.raises(CoordinatorBusy):
        lease(*key, operation="renew", token=FIRST, seconds=2)
    with pytest.raises(CoordinatorBusy):
        lease(*key, operation="settle", token=FIRST, advance=(0, 1))
    lease(*key, operation="release", token=FIRST)
    assert lease(*key, operation="settle", token=SECOND, advance=(0, 1)) == 1
    assert checkpoint(*key) == 1


def test_renewed_page_rejects_second_worker_during_slow_embedding(knowledge):
    async def run():
        entered, release = asyncio.Event(), asyncio.Event()

        class Slow(Embedding):
            async def embed(self, texts):
                entered.set()
                await release.wait()
                return await super().embed(texts)

        await ingest(knowledge, b"apple", "one", 0)
        embedder = Slow()
        index = InMemoryVectorIndex(dimensions=2)
        first = VectorRetriever(knowledge, index, embedder)
        second = VectorRetriever(knowledge, index, embedder)
        active = asyncio.create_task(
            first.advance_knowledge_index(
                SCOPE,
                "docs",
                consumer="index",
                lease_seconds=0.4,
            )
        )
        try:
            async with asyncio.timeout(3):
                await entered.wait()
            with pytest.raises(CoordinatorBusy):
                await second.advance_knowledge_index(SCOPE, "docs", consumer="index")
            await asyncio.sleep(0.55)
            with pytest.raises(CoordinatorBusy):
                await second.advance_knowledge_index(SCOPE, "docs", consumer="index")
        finally:
            release.set()
        result = await active
        assert result.published == result.next_sequence == embedder.calls == 1
        assert (
            await second.advance_knowledge_index(SCOPE, "docs", consumer="index")
        ).next_sequence == 1

    asyncio.run(asyncio.wait_for(run(), 5))


def test_cancelling_live_page_releases_ownership_without_advancing(knowledge):
    async def run():
        entered = asyncio.Event()

        class EmbeddingUntilCancelled(Embedding):
            block = True

            async def embed(self, texts):
                if self.block:
                    entered.set()
                    await asyncio.Future()
                return await super().embed(texts)

        await ingest(knowledge, b"apple", "one", 0)
        embedding = EmbeddingUntilCancelled()
        retriever = VectorRetriever(knowledge, InMemoryVectorIndex(dimensions=2), embedding)
        active = asyncio.create_task(
            retriever.advance_knowledge_index(SCOPE, "docs", consumer="main")
        )
        async with asyncio.timeout(2):
            await entered.wait()
        active.cancel()
        with pytest.raises(asyncio.CancelledError):
            await active
        assert await retriever.knowledge_index_position(SCOPE, "docs", consumer="main") == 0
        embedding.block = False
        result = await retriever.advance_knowledge_index(SCOPE, "docs", consumer="main")
        assert result.next_sequence == result.published == embedding.calls == 1

    asyncio.run(asyncio.wait_for(run(), 5))


def test_postgres_connections_fence_expired_tokens(postgres_dsn):
    async def run():
        scope = Scope("lease-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as first:
            second = await PostgresKnowledgeStore.connect(postgres_dsn, backend_id="deletion-pg")
            key = (scope, "docs", "index", BINDING)
            try:
                await IngestionCoordinator(first).ingest(
                    scope,
                    "docs",
                    SourceDocument("a", b"data"),
                    command_id="new",
                    expected_version=0,
                )
                await first.knowledge_index_checkpoint(*key)
                assert (
                    await first.knowledge_index_lease(
                        *key, operation="acquire", token=FIRST, seconds=4
                    )
                    == 0
                )
                with pytest.raises(CoordinatorBusy):
                    await second.knowledge_index_lease(
                        *key, operation="acquire", token=SECOND, seconds=4
                    )
                await first.connection.execute(
                    "UPDATE ralf_knowledge_index_leases SET expires_at=0 WHERE workspace=%s",
                    (scope.workspace,),
                )
                assert (
                    await second.knowledge_index_lease(
                        *key, operation="acquire", token=SECOND, seconds=4
                    )
                    == 0
                )
                with pytest.raises(CoordinatorBusy):
                    await first.knowledge_index_lease(
                        *key, operation="settle", token=FIRST, advance=(0, 1)
                    )
                assert (
                    await second.knowledge_index_lease(
                        *key, operation="settle", token=SECOND, advance=(0, 1)
                    )
                    == 1
                )
                assert await first.knowledge_index_checkpoint(*key) == 1
            finally:
                await second.aclose()
                for table in (
                    "ralf_knowledge_index_leases",
                    "ralf_knowledge_index_checkpoints",
                    "ralf_knowledge_changes",
                    "ralf_knowledge_ingestions",
                ):
                    await first.connection.execute(
                        f"DELETE FROM {table} WHERE workspace=%s", (scope.workspace,)
                    )

    asyncio.run(asyncio.wait_for(run(), 20))
