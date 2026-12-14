"""Knowledge mutations and their change feed share a storage transaction."""

import asyncio
import sqlite3
import uuid

import pytest

from relf_agent import (
    InMemoryKnowledgeStore,
    InMemoryVectorIndex,
    Scope,
    SQLiteKnowledgeStore,
    VectorRetriever,
)
from relf_agent.errors import MemoryBackendError

from .test_knowledge_deletion import postgres
from .test_knowledge_deletion import postgres_dsn as _postgres_dsn
from .test_vector_ingestion_publication import Embedding, ingest

postgres_dsn = _postgres_dsn
SCOPE = Scope("publish-source", "owner")


@pytest.fixture(params=["memory", "sqlite"])
def knowledge(request, tmp_path):
    store = (
        InMemoryKnowledgeStore()
        if request.param == "memory"
        else SQLiteKnowledgeStore(tmp_path / "changes.sqlite")
    )
    with store:
        yield store


def test_command_replays_and_pagination_keep_one_scoped_event_per_commit(knowledge):
    asyncio.run(ingest(knowledge, b"apple", "original", 0))
    asyncio.run(ingest(knowledge, b"apple", "original", 0))
    assert knowledge.delete(SCOPE, "docs", "a", expected_version=1, command_id="original") == 2
    assert knowledge.delete(SCOPE, "docs", "a", expected_version=1, command_id="original") == 2
    asyncio.run(ingest(knowledge, b"banana", "third", 2))
    first = knowledge.knowledge_changes(SCOPE, "docs", limit=2)
    assert [(e.sequence, e.kind, e.command_id, e.document_version) for e in first] == [
        (1, "ingest", "original", 1),
        (2, "delete", "original", 2),
    ]
    (last,) = knowledge.knowledge_changes(SCOPE, "docs", after=first[-1].sequence, limit=2)
    assert (last.sequence, last.kind, last.document_id, last.document_version) == (
        3,
        "ingest",
        "a",
        3,
    )
    assert not knowledge.knowledge_changes(SCOPE, "other")
    assert not knowledge.knowledge_changes(Scope(SCOPE.workspace, "other"), "docs")


def test_sqlite_change_insert_failure_rolls_back_knowledge_and_receipt(tmp_path):
    path = tmp_path / "changes.sqlite"
    with SQLiteKnowledgeStore(path) as store:
        store.store.conn.execute(
            "CREATE TRIGGER fail_change BEFORE INSERT ON knowledge_changes "
            "BEGIN SELECT RAISE(ABORT,'fault in change append'); END"
        )
        with pytest.raises(MemoryBackendError) as failure:
            asyncio.run(ingest(store, b"apple", "original", 0))
        assert isinstance(failure.value.__cause__, sqlite3.IntegrityError)
        assert store.get(SCOPE, "docs", "a") is None
        assert store.ingestion_receipt(SCOPE, "docs", "original") is None
        store.store.conn.execute("DROP TRIGGER fail_change")
        asyncio.run(ingest(store, b"apple", "original", 0))
        store.store.conn.execute(
            "CREATE TRIGGER fail_change BEFORE INSERT ON knowledge_changes "
            "BEGIN SELECT RAISE(ABORT,'fault in change append'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="fault in change append"):
            store.delete(SCOPE, "docs", "a", expected_version=1, command_id="delete")
        assert store.get(SCOPE, "docs", "a").version == 1
        assert store.deletion_receipt(SCOPE, "docs", "delete") is None
        store.store.conn.execute("DROP TRIGGER fail_change")
    with SQLiteKnowledgeStore(path) as store:
        store.delete(SCOPE, "docs", "a", expected_version=1, command_id="delete")
        assert [item.sequence for item in store.knowledge_changes(SCOPE, "docs")] == [1, 2]


def test_reconciliation_restarts_from_last_checkpoint_without_reembedding_completed_publish(
    tmp_path,
):
    class Index(InMemoryVectorIndex):
        fail_next = True

        def upsert(self, scope, namespace, entries):
            super().upsert(scope, namespace, entries)
            if self.fail_next:
                self.fail_next = False
                raise MemoryBackendError("simulated reply loss after index write")

    target, embedder = Index(dimensions=2), Embedding()
    path = tmp_path / "changes.sqlite"
    with SQLiteKnowledgeStore(path) as store:
        asyncio.run(ingest(store, b"apple", "original", 0))
        retriever = VectorRetriever(store, target, embedder)
        with pytest.raises(MemoryBackendError, match="simulated reply loss"):
            asyncio.run(retriever.reconcile_knowledge_changes(SCOPE, "docs", after=0))
    with SQLiteKnowledgeStore(path) as store:
        retriever = VectorRetriever(store, target, embedder)
        first = asyncio.run(retriever.reconcile_knowledge_changes(SCOPE, "docs", after=0))
        assert first.next_sequence == 1 and first.already_indexed == 1 and embedder.calls == 1
        asyncio.run(ingest(store, b"banana", "second", 1))
        store.delete(SCOPE, "docs", "a", expected_version=2, command_id="delete")
        second = asyncio.run(retriever.reconcile_knowledge_changes(SCOPE, "docs", after=1))
        assert second.next_sequence == 3 and second.superseded == second.purged == 1
        assert embedder.calls == 1
        assert not target.search(SCOPE, retriever.index_namespace("docs"), [1, 0])


def test_postgres_orders_concurrent_ingest_and_delete_across_connections(postgres_dsn):
    async def run():
        from relf_agent import (
            Document,
            IngestionCoordinator,
            PostgresKnowledgeStore,
            SourceDocument,
        )
        from relf_agent.postgres import _advisory_key

        scope = Scope("change-order-" + uuid.uuid4().hex, "owner")
        feed_lock = _advisory_key(("knowledge-changes", scope.workspace, scope.principal, "docs"))
        inserted, release, admitting = asyncio.Event(), asyncio.Event(), asyncio.Event()

        class First(PostgresKnowledgeStore):
            async def _execute(self, statement, *args, **kwargs):
                value = await super()._execute(statement, *args, **kwargs)
                if statement.startswith("INSERT INTO ralf_knowledge_changes "):
                    inserted.set()
                    await release.wait()
                return value

        class Second(PostgresKnowledgeStore):
            async def _execute(self, statement, *args, **kwargs):
                if statement == "SELECT pg_advisory_xact_lock(%s)" and args == ((feed_lock,),):
                    admitting.set()
                return await super()._execute(statement, *args, **kwargs)

        async with postgres(postgres_dsn, scope) as reader:
            await reader.put(scope, "docs", Document("delete-me", "old"), expected_version=0)
            first = await First.connect(postgres_dsn, backend_id="deletion-pg")
            second = await Second.connect(postgres_dsn, backend_id="deletion-pg")
            pending, later = None, None
            try:
                pending = asyncio.create_task(
                    IngestionCoordinator(first).ingest(
                        scope,
                        "docs",
                        SourceDocument("guide", b"new"),
                        command_id="first",
                        expected_version=0,
                    )
                )
                async with asyncio.timeout(4):
                    await inserted.wait()
                later = asyncio.create_task(
                    second.delete(
                        scope,
                        "docs",
                        "delete-me",
                        expected_version=1,
                        command_id="second",
                    )
                )
                async with asyncio.timeout(4):
                    await admitting.wait()
                assert not await reader.knowledge_changes(scope, "docs")
                assert not later.done()
                release.set()
                await asyncio.gather(pending, later)
                events = await reader.knowledge_changes(scope, "docs")
                assert [(e.sequence, e.command_id) for e in events] == [(1, "first"), (2, "second")]
            finally:
                release.set()
                for task in (pending, later):
                    if task is not None:
                        await asyncio.gather(task, return_exceptions=True)
                await first.aclose()
                await second.aclose()
                await reader.connection.execute(
                    "DELETE FROM ralf_knowledge_ingestions WHERE workspace=%s", (scope.workspace,)
                )
                await reader.connection.execute(
                    "DELETE FROM ralf_knowledge_changes WHERE workspace=%s", (scope.workspace,)
                )

    asyncio.run(asyncio.wait_for(run(), 20))
