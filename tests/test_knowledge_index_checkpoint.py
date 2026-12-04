"""Named index progress survives failures and is fenced to the original configuration."""

import asyncio
import uuid

import pytest

from relf_agent import (
    IngestionCoordinator,
    PostgresKnowledgeStore,
    Scope,
    SourceDocument,
    SQLiteKnowledgeStore,
    SQLiteVectorIndex,
    VectorRetriever,
)
from relf_agent.errors import (
    DefinitionMismatch,
    IdempotencyConflict,
    MemoryBackendError,
    ValidationError,
)

from .test_knowledge_changes import knowledge as _knowledge
from .test_knowledge_deletion import postgres
from .test_knowledge_deletion import postgres_dsn as _postgres_dsn
from .test_vector_ingestion_publication import Embedding, LostResponseIndex, ingest

knowledge, postgres_dsn = _knowledge, _postgres_dsn
SCOPE = Scope("publish-source", "owner")
BINDING = "1" * 64


def test_consumer_progress_is_scoped_bound_and_monotone(knowledge):
    asyncio.run(ingest(knowledge, b"apple", "one", 0))
    asyncio.run(ingest(knowledge, b"banana", "two", 1))
    checkpoint = knowledge.knowledge_index_checkpoint
    assert checkpoint(SCOPE, "docs", "index", BINDING) == 0
    assert checkpoint(SCOPE, "docs", "index", BINDING, advance=(0, 2)) == 2
    assert checkpoint(SCOPE, "docs", "index", BINDING, advance=(0, 2)) == 2
    with pytest.raises(IdempotencyConflict):
        checkpoint(SCOPE, "docs", "index", BINDING, advance=(0, 1))
    with pytest.raises(ValidationError, match="committed"):
        checkpoint(SCOPE, "docs", "index", BINDING, advance=(2, 3))
    with pytest.raises(DefinitionMismatch):
        checkpoint(SCOPE, "docs", "index", "2" * 64)
    assert checkpoint(SCOPE, "docs", "index", BINDING) == 2
    assert checkpoint(SCOPE, "other-ns", "index", BINDING) == 0
    assert checkpoint(Scope(SCOPE.workspace, "other"), "docs", "index", BINDING) == 0
    assert checkpoint(SCOPE, "docs", "other-index", BINDING) == 0


def test_sqlite_advance_reopens_the_named_position_without_an_application_cursor(tmp_path):
    knowledge_file, index_file = tmp_path / "knowledge.sqlite", tmp_path / "vectors.sqlite"
    embedding = Embedding()
    with (
        SQLiteKnowledgeStore(knowledge_file) as store,
        SQLiteVectorIndex(index_file, dimensions=2) as index,
    ):
        asyncio.run(ingest(store, b"apple", "one", 0))
        consumer = VectorRetriever(store, index, embedding)
        result = asyncio.run(
            consumer.advance_knowledge_index(SCOPE, "docs", consumer="main", limit=1)
        )
        assert result.published == result.next_sequence == 1
    with (
        SQLiteKnowledgeStore(knowledge_file) as store,
        SQLiteVectorIndex(index_file, dimensions=2) as index,
    ):
        consumer = VectorRetriever(store, index, embedding)
        assert asyncio.run(consumer.knowledge_index_position(SCOPE, "docs", consumer="main")) == 1
        asyncio.run(ingest(store, b"banana", "two", 1))
        with (
            SQLiteVectorIndex(
                tmp_path / "another.sqlite", dimensions=2, backend_id=index.backend_id
            ) as another,
            pytest.raises(DefinitionMismatch),
        ):
            altered = VectorRetriever(store, another, embedding)
            asyncio.run(altered.advance_knowledge_index(SCOPE, "docs", consumer="main"))
        assert embedding.calls == 1
        result = asyncio.run(consumer.advance_knowledge_index(SCOPE, "docs", consumer="main"))
        assert result.next_sequence == 2 and result.published == 1 and embedding.calls == 2
        idle = asyncio.run(consumer.advance_knowledge_index(SCOPE, "docs", consumer="main"))
        assert idle.next_sequence == 2 and idle.published == idle.already_indexed == 0


def test_failed_page_leaves_position_and_reuses_committed_vectors(knowledge):
    asyncio.run(ingest(knowledge, b"apple", "one", 0))
    index, embedding = LostResponseIndex(), Embedding()
    consumer = VectorRetriever(knowledge, index, embedding)
    with pytest.raises(MemoryBackendError, match="simulated response loss"):
        asyncio.run(consumer.advance_knowledge_index(SCOPE, "docs", consumer="worker"))
    assert asyncio.run(consumer.knowledge_index_position(SCOPE, "docs", consumer="worker")) == 0
    resumed = VectorRetriever(knowledge, index, embedding)
    result = asyncio.run(resumed.advance_knowledge_index(SCOPE, "docs", consumer="worker"))
    assert result.next_sequence == 1 and result.already_indexed == 1 and embedding.calls == 1


def test_postgres_concurrent_checkpoint_advances_cannot_rewind(postgres_dsn):
    async def run():
        scope = Scope("checkpoint-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as first:
            second = await PostgresKnowledgeStore.connect(postgres_dsn, backend_id="deletion-pg")
            try:
                for version in (1, 2):
                    await IngestionCoordinator(first).ingest(
                        scope,
                        "docs",
                        SourceDocument("a", f"version {version}".encode()),
                        command_id=f"ingest-{version}",
                        expected_version=version - 1,
                    )
                assert await asyncio.gather(
                    *(
                        store.knowledge_index_checkpoint(scope, "docs", "worker", BINDING)
                        for store in (first, second)
                    )
                ) == [0, 0]
                results = await asyncio.gather(
                    first.knowledge_index_checkpoint(
                        scope, "docs", "worker", BINDING, advance=(0, 1)
                    ),
                    second.knowledge_index_checkpoint(
                        scope, "docs", "worker", BINDING, advance=(0, 2)
                    ),
                    return_exceptions=True,
                )
                (winner,) = [result for result in results if type(result) is int]
                assert sum(isinstance(result, IdempotencyConflict) for result in results) == 1
                assert (
                    await second.knowledge_index_checkpoint(scope, "docs", "worker", BINDING)
                    == winner
                )
                assert (
                    await first.knowledge_index_checkpoint(
                        scope, "docs", "worker", BINDING, advance=(0, winner)
                    )
                    == winner
                )
                with pytest.raises(DefinitionMismatch):
                    await first.knowledge_index_checkpoint(scope, "docs", "worker", "2" * 64)
            finally:
                await second.aclose()
                for table in (
                    "ralf_knowledge_index_checkpoints",
                    "ralf_knowledge_changes",
                    "ralf_knowledge_ingestions",
                ):
                    await first.connection.execute(
                        f"DELETE FROM {table} WHERE workspace=%s", (scope.workspace,)
                    )

    asyncio.run(asyncio.wait_for(run(), 20))
