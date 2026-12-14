"""Route changes use the same commit order as the source knowledge feed."""

import asyncio
import uuid

import pytest

import relf_agent as ralf
from relf_agent.errors import DefinitionMismatch, IdempotencyConflict, NotFound, ValidationError
from relf_agent.memory import memory_call

from .test_knowledge_changes import knowledge as _knowledge
from .test_knowledge_deletion import postgres
from .test_knowledge_deletion import postgres_dsn as _postgres_dsn
from .test_knowledge_index_bootstrap import BootstrapEmbedding, ingest

knowledge, postgres_dsn = _knowledge, _postgres_dsn
SCOPE = ralf.Scope("route-promotion", "owner")


async def baseline(target, scope, consumer):
    for _ in range(8):
        result = await target.bootstrap_knowledge_index(
            scope, "docs", consumer=consumer, limit=1, routable=True
        )
        if result.complete:
            return result
    pytest.fail("Fixture baseline failed to reach its bounded end")


async def check_cutover(store, scope):
    class RecordingIndex(ralf.InMemoryVectorIndex):
        def __init__(self):
            super().__init__(dimensions=2)
            self.queries = 0

        def search(self, *args, **kwargs):
            self.queries += 1
            return super().search(*args, **kwargs)

    old_index, new_index = RecordingIndex(), RecordingIndex()
    old = ralf.VectorRetriever(store, old_index, BootstrapEmbedding())
    new = ralf.VectorRetriever(store, new_index, BootstrapEmbedding())
    router = ralf.RoutedVectorRetriever(store, {"old": old, "new": new}, route="production")

    assert await router.current_route(scope, "docs") is None
    with pytest.raises(NotFound):
        await router.retrieve(scope, "docs", ralf.RetrievalQuery("document"))
    await ingest(store, scope, "a", "first", 0)
    assert (await baseline(old, scope, "old")).feed_after == 1
    original = await router.promote(
        scope, "docs", consumer="old", expected_revision=0, command_id="init"
    )
    assert (original.consumer, original.revision, original.sequence) == ("old", 1, 1)
    assert (await router.retrieve(scope, "docs", ralf.RetrievalQuery("document"))).items
    assert (old_index.queries, new_index.queries) == (1, 0)

    assert (await baseline(new, scope, "new")).feed_after == 1
    with pytest.raises(ValidationError, match="receipt"):
        await memory_call(
            store.put, scope, "docs", ralf.Document("raw", "untracked"), expected_version=0
        )
    with pytest.raises(ValidationError, match="receipt"):
        await memory_call(store.delete, scope, "docs", "a", expected_version=1)

    await ingest(store, scope, "b", "late", 0)
    with pytest.raises(ralf.KnowledgeIndexNotCaughtUp) as stale:
        await router.promote(
            scope, "docs", consumer="new", expected_revision=1, command_id="switch"
        )
    assert (stale.value.position, stale.value.head) == (1, 2)
    assert await router.current_route(scope, "docs") == original
    await new.advance_knowledge_index(scope, "docs", consumer="new")
    switched = await router.promote(
        scope, "docs", consumer="new", expected_revision=1, command_id="switch"
    )
    assert (switched.consumer, switched.revision, switched.sequence) == ("new", 2, 2)
    assert await router.current_route(scope, "docs") == switched
    assert (await router.retrieve(scope, "docs", ralf.RetrievalQuery("late"))).items
    assert (old_index.queries, new_index.queries) == (1, 1)
    await ingest(store, scope, "c", "later", 0)
    assert (
        await router.promote(
            scope, "docs", consumer="new", expected_revision=1, command_id="switch"
        )
        == switched
    )
    with pytest.raises(IdempotencyConflict):
        await router.promote(
            scope, "docs", consumer="old", expected_revision=1, command_id="switch"
        )
    with pytest.raises(IdempotencyConflict):
        await router.promote(scope, "docs", consumer="old", expected_revision=1, command_id="stale")
    with pytest.raises(ralf.KnowledgeIndexNotCaughtUp):
        await router.promote(scope, "docs", consumer="old", expected_revision=2, command_id="back")
    await old.advance_knowledge_index(scope, "docs", consumer="old")
    back = await router.promote(
        scope, "docs", consumer="old", expected_revision=2, command_id="back"
    )
    assert (back.consumer, back.revision, back.sequence) == ("old", 3, 3)
    assert await router.current_route(ralf.Scope(scope.workspace, "other"), "docs") is None
    incomplete = ralf.RoutedVectorRetriever(store, {"new": new}, route="production")
    with pytest.raises(DefinitionMismatch):
        await incomplete.retrieve(scope, "docs", ralf.RetrievalQuery("document"))


def test_routed_retrieval_catchup_rollback_and_idempotency(knowledge):
    asyncio.run(check_cutover(knowledge, SCOPE))


def test_postgres_routed_retrieval_catchup_rollback_and_idempotency(postgres_dsn):
    async def run():
        scope = ralf.Scope("route-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as store:
            await check_cutover(store, scope)

    asyncio.run(asyncio.wait_for(run(), 20))


def test_untracked_baseline_is_not_promotable_and_aborted_guard_is_released():
    async def run():
        store = ralf.InMemoryKnowledgeStore()
        await ingest(store, SCOPE, "a", "first", 0)
        await ingest(store, SCOPE, "b", "second", 0)
        build = ralf.VectorRetriever(
            store, ralf.InMemoryVectorIndex(dimensions=2), BootstrapEmbedding()
        )
        original = ralf.VectorRetriever(
            store, ralf.InMemoryVectorIndex(dimensions=2), BootstrapEmbedding()
        )
        router = ralf.RoutedVectorRetriever(store, {"build": build, "plain": original})
        assert (await original.bootstrap_knowledge_index(SCOPE, "docs", consumer="plain")).complete
        with pytest.raises(DefinitionMismatch):
            await original.bootstrap_knowledge_index(SCOPE, "docs", consumer="plain", routable=True)
        with pytest.raises(DefinitionMismatch, match="routable"):
            await router.promote(
                SCOPE, "docs", consumer="plain", expected_revision=0, command_id="plain"
            )
        assert not (
            await build.bootstrap_knowledge_index(
                SCOPE, "docs", consumer="build", limit=1, routable=True
            )
        ).complete
        with pytest.raises(DefinitionMismatch, match="complete"):
            await router.promote(
                SCOPE, "docs", consumer="build", expected_revision=0, command_id="partial"
            )
        await build.abort_knowledge_index_bootstrap(SCOPE, "docs", consumer="build")
        assert store.put(SCOPE, "docs", ralf.Document("c", "restored"), expected_version=0) == 1

    asyncio.run(run())


def test_query_keeps_original_target_through_cutover_and_validates_afterward():
    async def run():
        entered, release = asyncio.Event(), asyncio.Event()

        class PausedIndex(ralf.InMemoryVectorIndex):
            async def search(self, *args, **kwargs):
                entered.set()
                await release.wait()
                return super().search(*args, **kwargs)

        store = ralf.InMemoryKnowledgeStore()
        await ingest(store, SCOPE, "a", "one", 0)
        paused = ralf.VectorRetriever(store, PausedIndex(dimensions=2), BootstrapEmbedding())
        new = ralf.VectorRetriever(
            store, ralf.InMemoryVectorIndex(dimensions=2), BootstrapEmbedding()
        )
        await baseline(paused, SCOPE, "paused")
        await baseline(new, SCOPE, "new")
        router = ralf.RoutedVectorRetriever(store, {"paused": paused, "new": new})
        await router.promote(
            SCOPE, "docs", consumer="paused", expected_revision=0, command_id="first"
        )
        running = asyncio.create_task(router.retrieve(SCOPE, "docs", ralf.RetrievalQuery("one")))
        try:
            await entered.wait()
            await router.promote(
                SCOPE, "docs", consumer="new", expected_revision=1, command_id="next"
            )
            await router.retire(
                SCOPE, "docs", consumer="paused", expected_revision=2, command_id="retire"
            )
            assert not running.done()
            assert (await router.retrieve(SCOPE, "docs", ralf.RetrievalQuery("one"))).items
        finally:
            release.set()
        result = await running
        assert result.items and (await router.current_route(SCOPE, "docs")).consumer == "new"
        await router.validate(SCOPE, "docs", result.items)

    asyncio.run(asyncio.wait_for(run(), 10))


def test_sqlite_route_and_original_command_receipt_survive_reopen(tmp_path):
    async def run():
        source_path, index_path = tmp_path / "source.sqlite", tmp_path / "index.sqlite"
        with (
            ralf.SQLiteKnowledgeStore(source_path) as source,
            ralf.SQLiteVectorIndex(index_path, dimensions=2) as index,
        ):
            await ingest(source, SCOPE, "a", "one", 0)
            target = ralf.VectorRetriever(source, index, BootstrapEmbedding())
            await baseline(target, SCOPE, "first")
            router = ralf.RoutedVectorRetriever(source, {"first": target}, route="primary")
            receipt = await router.promote(
                SCOPE, "docs", consumer="first", expected_revision=0, command_id="switch"
            )
        with (
            ralf.SQLiteKnowledgeStore(source_path) as source,
            ralf.SQLiteVectorIndex(index_path, dimensions=2) as index,
        ):
            target = ralf.VectorRetriever(source, index, BootstrapEmbedding())
            reopened = ralf.RoutedVectorRetriever(source, {"first": target}, route="primary")
            assert await reopened.current_route(SCOPE, "docs") == receipt
            assert (
                await reopened.promote(
                    SCOPE, "docs", consumer="first", expected_revision=0, command_id="switch"
                )
                == receipt
            )
            with pytest.raises(ValidationError, match="receipt"):
                source.put(SCOPE, "docs", ralf.Document("a", "untracked"), expected_version=1)

    asyncio.run(run())


def test_postgres_cutover_serializes_feed_commit_and_competing_controllers(postgres_dsn):
    from relf_agent.postgres import _advisory_key

    async def run():
        scope = ralf.Scope("cutover-race-" + uuid.uuid4().hex, "owner")
        feed_key = _advisory_key(("knowledge-changes", scope.workspace, scope.principal, "docs"))
        wrote_event, allow_commit, promote_waiting = (
            asyncio.Event(),
            asyncio.Event(),
            asyncio.Event(),
        )

        class Writer(ralf.PostgresKnowledgeStore):
            async def _execute(self, statement, parameters=(), **kw):
                issued = await super()._execute(statement, parameters, **kw)
                if statement.startswith("INSERT INTO ralf_knowledge_changes "):
                    wrote_event.set()
                    await allow_commit.wait()
                return issued

        class Controller(ralf.PostgresKnowledgeStore):
            async def _execute(self, statement, parameters=(), **kw):
                if statement == "SELECT pg_advisory_xact_lock(%s)" and parameters == (feed_key,):
                    promote_waiting.set()
                return await super()._execute(statement, parameters, **kw)

        async with postgres(postgres_dsn, scope) as source:
            instance = source.backend_id
            writer = await Writer.connect(postgres_dsn, backend_id=instance)
            controller = await Controller.connect(postgres_dsn, backend_id=instance)
            pending_write = pending_promotion = None
            try:
                await ingest(source, scope, "a", "first", 0)
                first_index, second_index = (
                    ralf.InMemoryVectorIndex(dimensions=2),
                    ralf.InMemoryVectorIndex(dimensions=2),
                )
                a = ralf.VectorRetriever(source, first_index, BootstrapEmbedding())
                b = ralf.VectorRetriever(source, second_index, BootstrapEmbedding())
                await baseline(a, scope, "first")
                await baseline(b, scope, "second")
                local = ralf.RoutedVectorRetriever(source, {"first": a, "second": b})
                remote = ralf.RoutedVectorRetriever(
                    controller,
                    {
                        "first": ralf.VectorRetriever(
                            controller, first_index, BootstrapEmbedding()
                        ),
                        "second": ralf.VectorRetriever(
                            controller, second_index, BootstrapEmbedding()
                        ),
                    },
                )
                pending_write = asyncio.create_task(ingest(writer, scope, "b", "second", 0))
                await wrote_event.wait()
                pending_promotion = asyncio.create_task(
                    remote.promote(
                        scope, "docs", consumer="first", expected_revision=0, command_id="before"
                    )
                )
                await promote_waiting.wait()
                assert not pending_promotion.done()
                assert await local.current_route(scope, "docs") is None
                allow_commit.set()
                await pending_write
                with pytest.raises(ralf.KnowledgeIndexNotCaughtUp):
                    await pending_promotion
                await a.advance_knowledge_index(scope, "docs", consumer="first")
                await b.advance_knowledge_index(scope, "docs", consumer="second")
                contenders = await asyncio.gather(
                    local.promote(
                        scope, "docs", consumer="first", expected_revision=0, command_id="first"
                    ),
                    remote.promote(
                        scope, "docs", consumer="second", expected_revision=0, command_id="second"
                    ),
                    return_exceptions=True,
                )
                assert sum(isinstance(item, IdempotencyConflict) for item in contenders) == 1
                (winner,) = [
                    item for item in contenders if isinstance(item, ralf.KnowledgeIndexRoute)
                ]
                assert (winner.revision, winner.sequence) == (1, 2)
                assert (
                    await local.current_route(scope, "docs")
                    == await remote.current_route(scope, "docs")
                    == winner
                )
            finally:
                allow_commit.set()
                await asyncio.gather(
                    *(task for task in (pending_write, pending_promotion) if task is not None),
                    return_exceptions=True,
                )
                await controller.aclose()
                await writer.aclose()

    asyncio.run(asyncio.wait_for(run(), 20))
