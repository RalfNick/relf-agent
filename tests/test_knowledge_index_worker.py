"""Run the index watch loop over the original named position and lease."""

import asyncio

import pytest

import relf_agent as r
from relf_agent.errors import CoordinatorBusy, MemoryBackendError

from .test_vector_ingestion_publication import SCOPE, Embedding, LostResponseIndex, ingest


async def wait_until(predicate):
    for _ in range(300):
        if predicate():
            return
        await asyncio.sleep(0.01)
    assert predicate()


def test_worker_retries_from_original_checkpoint_without_reembedding():
    async def run():
        store, index, embedding = r.InMemoryKnowledgeStore(), LostResponseIndex(), Embedding()
        await ingest(store, b"apple", "one", 0)
        retriever = r.VectorRetriever(store, index, embedding)
        worker = r.KnowledgeIndexWorker(
            retriever,
            SCOPE,
            "docs",
            consumer="main",
            poll_seconds=0.02,
        )
        stop = asyncio.Event()
        task = asyncio.create_task(worker.run(stop_event=stop))
        try:
            await wait_until(lambda: worker.status.position == 1)
            assert embedding.calls == 1
            assert worker.status.consecutive_failures == 0
        finally:
            stop.set()
        result = await task
        assert result.state == "stopped" and result.position == 1
        assert result.error_code is None

    asyncio.run(asyncio.wait_for(run(), 5))


def test_worker_drains_current_page_on_stop_and_reopens_at_saved_position():
    async def run():
        entered, release = asyncio.Event(), asyncio.Event()

        class Slow(Embedding):
            async def embed(self, texts):
                entered.set()
                await release.wait()
                return await super().embed(texts)

        store, index, embedding = (
            r.InMemoryKnowledgeStore(),
            r.InMemoryVectorIndex(dimensions=2),
            Slow(),
        )
        await ingest(store, b"apple", "one", 0)
        retriever = r.VectorRetriever(store, index, embedding)
        worker = r.KnowledgeIndexWorker(retriever, SCOPE, "docs", consumer="main", limit=1)
        stop = asyncio.Event()
        task = asyncio.create_task(worker.run(stop_event=stop))
        try:
            async with asyncio.timeout(3):
                await entered.wait()
            await r.IngestionCoordinator(store).ingest(
                SCOPE,
                "docs",
                r.SourceDocument("b", b"banana"),
                command_id="two",
                expected_version=0,
            )
            stop.set()
            assert not task.done()
        finally:
            release.set()
        done = await task
        assert done.state == "stopped" and done.position == 1 and embedding.calls == 1
        resumed = r.KnowledgeIndexWorker(retriever, SCOPE, "docs", consumer="main", limit=1)
        again = asyncio.Event()
        task = asyncio.create_task(resumed.run(stop_event=again))
        try:
            await wait_until(lambda: resumed.status.position == 2)
        finally:
            again.set()
        assert (await task).position == 2 and embedding.calls == 2

    asyncio.run(asyncio.wait_for(run(), 5))


def test_worker_waits_for_other_lease_without_spending_retry_budget():
    async def run():
        store, index, embedding = (
            r.InMemoryKnowledgeStore(),
            r.InMemoryVectorIndex(dimensions=2),
            Embedding(),
        )
        await ingest(store, b"apple", "one", 0)
        retriever = r.VectorRetriever(store, index, embedding)
        binding = retriever._checkpoint_binding(retriever._capture())
        key = (SCOPE, "docs", "main", binding)
        assert store.knowledge_index_checkpoint(*key) == 0
        store.knowledge_index_lease(*key, operation="acquire", token="a" * 32)
        worker = r.KnowledgeIndexWorker(
            retriever, SCOPE, "docs", consumer="main", poll_seconds=0.02, max_retries=0
        )
        stop = asyncio.Event()
        task = asyncio.create_task(worker.run(stop_event=stop))
        try:
            await wait_until(lambda: worker.status.state == "contended")
            assert worker.status.consecutive_failures == 0
            with pytest.raises(CoordinatorBusy):
                await retriever.advance_knowledge_index(SCOPE, "docs", consumer="main")
            store.knowledge_index_lease(*key, operation="release", token="a" * 32)
            await wait_until(lambda: worker.status.position == 1)
        finally:
            stop.set()
        assert (await task).position == 1 and embedding.calls == 1

    asyncio.run(asyncio.wait_for(run(), 5))


def test_worker_stops_after_bounded_backend_retries():
    async def run():
        class Refuse(Embedding):
            async def embed(self, texts):
                self.calls += 1
                raise MemoryBackendError("private failure")

        store, index, embedding = (
            r.InMemoryKnowledgeStore(),
            r.InMemoryVectorIndex(dimensions=2),
            Refuse(),
        )
        await ingest(store, b"apple", "one", 0)
        retriever = r.VectorRetriever(store, index, embedding)
        worker = r.KnowledgeIndexWorker(
            retriever, SCOPE, "docs", consumer="main", poll_seconds=0.02, max_retries=1
        )
        with pytest.raises(MemoryBackendError):
            await worker.run()
        assert embedding.calls == worker.status.consecutive_failures == 2
        assert (
            worker.status.state == "failed" and worker.status.error_code == "memory_backend_error"
        )
        assert await retriever.knowledge_index_position(SCOPE, "docs", consumer="main") == 0

    asyncio.run(asyncio.wait_for(run(), 5))


def test_worker_cancellation_releases_page_lease_without_advancing():
    async def run():
        entered = asyncio.Event()

        class PauseOnce(Embedding):
            async def embed(self, texts):
                if not entered.is_set():
                    entered.set()
                    await asyncio.Event().wait()
                return await super().embed(texts)

        store, index, embedding = (
            r.InMemoryKnowledgeStore(),
            r.InMemoryVectorIndex(dimensions=2),
            PauseOnce(),
        )
        await ingest(store, b"apple", "one", 0)
        retriever = r.VectorRetriever(store, index, embedding)
        worker = r.KnowledgeIndexWorker(retriever, SCOPE, "docs", consumer="main")
        task = asyncio.create_task(worker.run())
        await entered.wait()
        with pytest.raises(CoordinatorBusy):
            await worker.run()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert worker.status.state == "stopped"
        assert await retriever.knowledge_index_position(SCOPE, "docs", consumer="main") == 0
        result = await retriever.advance_knowledge_index(SCOPE, "docs", consumer="main")
        assert result.next_sequence == embedding.calls == 1

    asyncio.run(asyncio.wait_for(run(), 5))
