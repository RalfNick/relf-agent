"""A retired route target releases the feed only after every active route leaves it."""

import asyncio
import uuid

import pytest

import relf_agent as ralf
from relf_agent.errors import (
    CoordinatorBusy,
    DefinitionMismatch,
    IdempotencyConflict,
    ValidationError,
)
from relf_agent.memory import memory_call

from .test_knowledge_changes import knowledge as _knowledge
from .test_knowledge_deletion import postgres
from .test_knowledge_deletion import postgres_dsn as _postgres_dsn
from .test_knowledge_index_bootstrap import BootstrapEmbedding, ingest
from .test_knowledge_index_routing import baseline

knowledge, postgres_dsn = _knowledge, _postgres_dsn
SCOPE = ralf.Scope("index-retirement", "owner")


def setup_targets(store):
    old_index = ralf.InMemoryVectorIndex(dimensions=2)
    old = ralf.VectorRetriever(store, old_index, BootstrapEmbedding())
    new = ralf.VectorRetriever(store, ralf.InMemoryVectorIndex(dimensions=2), BootstrapEmbedding())
    return old_index, old, new, {"old": old, "new": new}


async def check_retirement(store, scope):
    await ingest(store, scope, "a", "one", 0)
    await ingest(store, scope, "b", "two", 0)
    old_index, old, new, targets = setup_targets(store)
    await baseline(old, scope, "old")
    await baseline(new, scope, "new")
    main = ralf.RoutedVectorRetriever(store, targets, route="main")
    other = ralf.RoutedVectorRetriever(store, targets, route="other")
    first = await main.promote(
        scope, "docs", consumer="old", expected_revision=0, command_id="initial"
    )
    await other.promote(scope, "docs", consumer="old", expected_revision=0, command_id="initial")

    assert await main.retirement(scope, "docs", consumer="old") is None
    await main.promote(scope, "docs", consumer="new", expected_revision=1, command_id="switch")
    with pytest.raises(ValidationError, match="active route"):
        await main.retire(scope, "docs", consumer="old", expected_revision=2, command_id="retire")
    await other.promote(scope, "docs", consumer="new", expected_revision=1, command_id="switch")
    with pytest.raises(IdempotencyConflict, match="revision"):
        await main.retire(scope, "docs", consumer="old", expected_revision=1, command_id="retire")

    token = "a" * 32
    await memory_call(
        store.knowledge_index_lease,
        scope,
        "docs",
        "old",
        first.binding,
        operation="acquire",
        token=token,
    )
    try:
        with pytest.raises(CoordinatorBusy):
            await main.retire(
                scope, "docs", consumer="old", expected_revision=2, command_id="retire"
            )
    finally:
        await memory_call(
            store.knowledge_index_lease,
            scope,
            "docs",
            "old",
            first.binding,
            operation="release",
            token=token,
        )

    await ingest(store, scope, "c", "three", 0)
    await ingest(store, scope, "d", "four", 0)
    assert (await new.advance_knowledge_index(scope, "docs", consumer="new")).next_sequence == 4
    held = await memory_call(store.compact_knowledge_changes, scope, "docs", through=4)
    assert held.retained_after == 2
    final = await main.retire(
        scope, "docs", consumer="old", expected_revision=2, command_id="retire"
    )
    assert isinstance(final, ralf.KnowledgeIndexRetirement)
    assert (final.consumer, final.sequence, final.route_revision) == ("old", 2, 2)
    assert await main.retirement(scope, "docs", consumer="old") == final
    assert await other.retirement(scope, "docs", consumer="old") == final
    pruned_catalog = ralf.RoutedVectorRetriever(store, {"new": new}, route="main")
    assert await pruned_catalog.retirement(scope, "docs", consumer="old") == final
    assert (
        await main.retirement(ralf.Scope(scope.workspace, "other"), "docs", consumer="old") is None
    )
    assert (await main.current_route(scope, "docs")).revision == 2
    assert (
        await main.promote(scope, "docs", consumer="old", expected_revision=0, command_id="initial")
        == first
    )
    with pytest.raises(DefinitionMismatch):
        await main.promote(
            scope, "docs", consumer="old", expected_revision=2, command_id="rollback"
        )
    with pytest.raises(ralf.KnowledgeIndexRetired):
        await old.advance_knowledge_index(scope, "docs", consumer="old")
    with pytest.raises(DefinitionMismatch, match="reserved"):
        await old.advance_knowledge_index(scope, "docs", consumer="alias")
    stopped = await ralf.KnowledgeIndexWorker(old, scope, "docs", consumer="old").run()
    assert (stopped.state, stopped.position) == ("retired", 2)
    assert {
        hit.document_id for hit in old_index.search(scope, old.index_namespace("docs"), [1, 0])
    } == {"a", "b"}

    await main.promote(scope, "docs", consumer="new", expected_revision=2, command_id="confirmed")
    assert (
        await main.retire(scope, "docs", consumer="old", expected_revision=2, command_id="retire")
        == final
    )
    with pytest.raises(IdempotencyConflict):
        await main.retire(scope, "docs", consumer="old", expected_revision=3, command_id="retire")
    released = await memory_call(store.compact_knowledge_changes, scope, "docs", through=4)
    assert released.retained_after == 3


def test_retirement_respects_every_alias_and_preserves_replay(knowledge):
    asyncio.run(check_retirement(knowledge, SCOPE))


def test_postgres_retirement_releases_feed_without_removing_route_history(postgres_dsn):
    async def run():
        scope = ralf.Scope("retire-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as store:
            await check_retirement(store, scope)

    asyncio.run(asyncio.wait_for(run(), 20))


def test_postgres_retirement_and_rollback_cannot_both_win(postgres_dsn):
    async def run():
        scope = ralf.Scope("retire-race-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as store:
            await ingest(store, scope, "a", "one", 0)
            old_index, old, new, targets = setup_targets(store)
            await baseline(old, scope, "old")
            await baseline(new, scope, "new")
            controller = ralf.RoutedVectorRetriever(store, targets, route="main")
            await controller.promote(
                scope, "docs", consumer="old", expected_revision=0, command_id="init"
            )
            await controller.promote(
                scope, "docs", consumer="new", expected_revision=1, command_id="switch"
            )
            rival_store = await ralf.PostgresKnowledgeStore.connect(
                postgres_dsn, backend_id=store.backend_id
            )
            try:
                # Each process or connection binds its own source adapter to the same target.
                rival = ralf.RoutedVectorRetriever(
                    rival_store,
                    {"old": ralf.VectorRetriever(rival_store, old_index, BootstrapEmbedding())},
                    route="main",
                )
                retired, rollback = await asyncio.gather(
                    controller.retire(
                        scope, "docs", consumer="old", expected_revision=2, command_id="retire"
                    ),
                    rival.promote(
                        scope, "docs", consumer="old", expected_revision=2, command_id="back"
                    ),
                    return_exceptions=True,
                )
                active = await controller.current_route(scope, "docs")
                if isinstance(retired, ralf.KnowledgeIndexRetirement):
                    assert isinstance(rollback, DefinitionMismatch)
                    assert active.consumer == "new" and active.revision == 2
                    assert await rival.retirement(scope, "docs", consumer="old") == retired
                else:
                    assert isinstance(retired, IdempotencyConflict)
                    assert isinstance(rollback, ralf.KnowledgeIndexRoute)
                    assert active.consumer == "old" and active.revision == 3
                    assert await rival.retirement(scope, "docs", consumer="old") is None
            finally:
                await rival_store.aclose()

    asyncio.run(asyncio.wait_for(run(), 20))
