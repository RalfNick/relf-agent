"""Retention must preserve the source log boundary observed by all named consumers."""

import asyncio
import uuid

import pytest

from relf_agent import IngestionCoordinator, KnowledgeCursorExpired, Scope, SourceDocument
from relf_agent.memory import memory_call

from .test_knowledge_changes import knowledge as _knowledge
from .test_knowledge_deletion import postgres
from .test_knowledge_deletion import postgres_dsn as _postgres_dsn

knowledge, postgres_dsn = _knowledge, _postgres_dsn
SCOPE = Scope("knowledge-retention", "owner")
BINDING = "a" * 64


async def seed(store, scope):
    ingest = IngestionCoordinator(store)
    original = await ingest.ingest(
        scope, "docs", SourceDocument("a", b"first"), command_id="first", expected_version=0
    )
    assert (
        await memory_call(store.delete, scope, "docs", "a", command_id="delete", expected_version=1)
        == 2
    )
    await ingest.ingest(
        scope, "docs", SourceDocument("a", b"second"), command_id="second", expected_version=2
    )
    return original


async def check_retention(store, scope):
    original = await seed(store, scope)
    compact = store.compact_knowledge_changes
    checkpoint = store.knowledge_index_checkpoint
    assert (await memory_call(compact, scope, "docs", through=3)).removed == 0
    for name, sequence in (("fast", 3), ("slow", 1)):
        assert await memory_call(checkpoint, scope, "docs", name, BINDING) == 0
        assert (
            await memory_call(checkpoint, scope, "docs", name, BINDING, advance=(0, sequence))
            == sequence
        )
    outcome = await memory_call(compact, scope, "docs", through=3, limit=128)
    assert (outcome.removed, outcome.retained_after) == (1, 1)
    assert (await memory_call(compact, scope, "docs", through=3)).removed == 0

    with pytest.raises(KnowledgeCursorExpired) as raw:
        await memory_call(store.knowledge_changes, scope, "docs")
    assert raw.value.retained_after == 1
    with pytest.raises(KnowledgeCursorExpired):
        await memory_call(checkpoint, scope, "docs", "late", BINDING)
    assert await memory_call(checkpoint, scope, "other", "late", BINDING) == 0

    assert await memory_call(checkpoint, scope, "docs", "slow", BINDING, advance=(1, 3)) == 3
    outcome = await memory_call(compact, scope, "docs", through=3, limit=1)
    assert (outcome.removed, outcome.retained_after) == (1, 2)
    assert (await memory_call(compact, scope, "docs", through=3)).removed == 0
    assert await memory_call(checkpoint, scope, "docs", "fast", BINDING, advance=(0, 3)) == 3
    assert await memory_call(store.ingestion_receipt, scope, "docs", "first") == original
    assert (
        await memory_call(store.delete, scope, "docs", "a", command_id="delete", expected_version=1)
        == 2
    )
    await IngestionCoordinator(store).ingest(
        scope, "docs", SourceDocument("a", b"third"), command_id="third", expected_version=3
    )
    events = await memory_call(store.knowledge_changes, scope, "docs", after=2)
    assert [event.sequence for event in events] == [3, 4]


def test_compaction_preserves_receipts_and_never_skips_a_consumer(knowledge):
    asyncio.run(check_retention(knowledge, SCOPE))


def test_postgres_matches_compaction_contract(postgres_dsn):
    async def run():
        scope = Scope("knowledge-retention-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as store:
            await check_retention(store, scope)

    asyncio.run(asyncio.wait_for(run(), 20))


def test_sqlite_compaction_bounds_each_call_and_survives_reopening(tmp_path):
    from relf_agent import SQLiteKnowledgeStore

    async def run():
        path = tmp_path / "retention.sqlite"
        with SQLiteKnowledgeStore(path) as store:
            await seed(store, SCOPE)
            await IngestionCoordinator(store).ingest(
                SCOPE,
                "docs",
                SourceDocument("b", b"another"),
                command_id="fourth",
                expected_version=0,
            )
            assert store.knowledge_index_checkpoint(SCOPE, "docs", "index", BINDING) == 0
            assert (
                store.knowledge_index_checkpoint(SCOPE, "docs", "index", BINDING, advance=(0, 4))
                == 4
            )
            first = store.compact_knowledge_changes(SCOPE, "docs", through=4, limit=1)
            assert (first.removed, first.retained_after) == (1, 1)

        with SQLiteKnowledgeStore(path) as store:
            second = store.compact_knowledge_changes(SCOPE, "docs", through=2)
            assert (second.removed, second.retained_after) == (1, 2)
            assert [
                event.sequence for event in store.knowledge_changes(SCOPE, "docs", after=2)
            ] == [
                3,
                4,
            ]
            with pytest.raises(KnowledgeCursorExpired, match="retained position 2"):
                store.knowledge_changes(SCOPE, "docs", after=1)
            assert store.knowledge_index_checkpoint(SCOPE, "docs", "index", BINDING) == 4

    asyncio.run(run())


def test_postgres_new_consumer_checks_floor_after_concurrent_compaction(postgres_dsn):
    from relf_agent import PostgresKnowledgeStore
    from relf_agent.postgres import _advisory_key

    async def run():
        scope = Scope("retention-race-" + uuid.uuid4().hex, "owner")
        feed_lock = _advisory_key(("knowledge-changes", scope.workspace, scope.principal, "docs"))
        deleted, committing, registering = asyncio.Event(), asyncio.Event(), asyncio.Event()

        class Compactor(PostgresKnowledgeStore):
            async def _execute(self, statement, parameters=(), **kwargs):
                result = await super()._execute(statement, parameters, **kwargs)
                if statement.startswith("DELETE FROM ralf_knowledge_changes "):
                    deleted.set()
                    await committing.wait()
                return result

        class Registrar(PostgresKnowledgeStore):
            async def _execute(self, statement, parameters=(), **kwargs):
                if (statement, parameters) == ("SELECT pg_advisory_xact_lock(%s)", (feed_lock,)):
                    registering.set()
                return await super()._execute(statement, parameters, **kwargs)

        async with postgres(postgres_dsn, scope) as reader:
            await seed(reader, scope)
            await reader.knowledge_index_checkpoint(scope, "docs", "index", BINDING)
            await reader.knowledge_index_checkpoint(scope, "docs", "index", BINDING, advance=(0, 3))
            compactor = await Compactor.connect(postgres_dsn, backend_id="retention-race")
            registrar = await Registrar.connect(postgres_dsn, backend_id="retention-race")
            retaining = admitting = None
            try:
                retaining = asyncio.create_task(
                    compactor.compact_knowledge_changes(scope, "docs", through=3)
                )
                async with asyncio.timeout(5):
                    await deleted.wait()
                admitting = asyncio.create_task(
                    registrar.knowledge_index_checkpoint(scope, "docs", "late", BINDING)
                )
                async with asyncio.timeout(5):
                    await registering.wait()
                assert not admitting.done()
                assert [
                    item.sequence for item in await reader.knowledge_changes(scope, "docs")
                ] == [
                    1,
                    2,
                    3,
                ]
                committing.set()
                assert (await retaining).retained_after == 2
                with pytest.raises(KnowledgeCursorExpired) as expired:
                    await admitting
                assert expired.value.retained_after == 2
                assert await reader.knowledge_index_checkpoint(scope, "docs", "index", BINDING) == 3
            finally:
                committing.set()
                pending = [task for task in (retaining, admitting) if task is not None]
                await asyncio.gather(*pending, return_exceptions=True)
                await registrar.aclose()
                await compactor.aclose()

    asyncio.run(asyncio.wait_for(run(), 20))
