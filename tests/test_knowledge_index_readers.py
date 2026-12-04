"""A guarded route checks the exact live reader catalogs at cutover."""

import asyncio
import uuid

import pytest

import relf_agent as ralf
from relf_agent.errors import AuthorizationDenied, CoordinatorBusy, DefinitionMismatch

from .test_knowledge_changes import knowledge as _knowledge
from .test_knowledge_deletion import postgres
from .test_knowledge_deletion import postgres_dsn as _postgres_dsn
from .test_knowledge_index_bootstrap import BootstrapEmbedding, ingest
from .test_knowledge_index_routing import baseline

knowledge, postgres_dsn = _knowledge, _postgres_dsn
SCOPE = ralf.Scope("guarded-index-routing", "owner")
QUERY = ralf.RetrievalQuery("runbook")


def catalog(store):
    a = ralf.VectorRetriever(store, ralf.InMemoryVectorIndex(dimensions=2), BootstrapEmbedding())
    b = ralf.VectorRetriever(store, ralf.InMemoryVectorIndex(dimensions=2), BootstrapEmbedding())
    return a, b, {"blue": a, "green": b}


async def check_guarded_cutover(store, scope):
    await ingest(store, scope, "guide", "initial", 0)
    blue, green, targets = catalog(store)
    await baseline(blue, scope, "blue")
    await baseline(green, scope, "green")

    controller = ralf.RoutedVectorRetriever(store, targets, route="search")
    old_reader = ralf.RoutedVectorRetriever(store, {"blue": blue}, route="search")
    assert await controller.configure_readers(scope, "docs", readers=["west", "east"]) == (
        "east",
        "west",
    )
    assert await old_reader.configure_readers(scope, "docs", readers=["east", "west"]) == (
        "east",
        "west",
    )
    ungated_controller = ralf.RoutedVectorRetriever(store, targets, route="search")
    with pytest.raises(ralf.KnowledgeIndexReadersNotReady) as missing:
        await ungated_controller.promote(
            scope, "docs", consumer="blue", expected_revision=0, command_id="initial"
        )
    assert missing.value.readers == ("east", "west")

    async with (
        controller.reader(scope, "docs", reader_id="east") as east,
        old_reader.reader(scope, "docs", reader_id="west"),
    ):
        return_first = await controller.promote(
            scope, "docs", consumer="blue", expected_revision=0, command_id="initial"
        )
        assert return_first.consumer == "blue"
        assert (await east.retrieve(scope, "docs", QUERY)).items
        with pytest.raises(AuthorizationDenied):
            await controller.retrieve(scope, "docs", QUERY)
        with pytest.raises(AuthorizationDenied):
            async with controller.reader(scope, "docs", reader_id="unlisted"):
                pytest.fail("An undeclared reader obtained a lease")
        with pytest.raises(CoordinatorBusy):
            async with controller.reader(scope, "docs", reader_id="west"):
                pytest.fail("A second process obtained the same live slot")
        with pytest.raises(ralf.KnowledgeIndexReadersNotReady) as mismatch:
            await ungated_controller.promote(
                scope, "docs", consumer="green", expected_revision=1, command_id="switch"
            )
        assert mismatch.value.readers == ("west",)

    with pytest.raises(CoordinatorBusy):
        await east.retrieve(scope, "docs", QUERY)

    async with (
        controller.reader(scope, "docs", reader_id="east"),
        controller.reader(scope, "docs", reader_id="west") as upgraded,
    ):
        promoted = await controller.promote(
            scope, "docs", consumer="green", expected_revision=1, command_id="switch"
        )
        assert (await upgraded.retrieve(scope, "docs", QUERY)).items
        assert promoted.consumer == "green"

    assert (
        await controller.promote(
            scope, "docs", consumer="green", expected_revision=1, command_id="switch"
        )
        == promoted
    )
    with pytest.raises(DefinitionMismatch, match="active"):
        async with old_reader.reader(scope, "docs", reader_id="west"):
            pytest.fail("Old catalog registered after cutover")


def test_guarded_promotion_requires_current_binding_from_each_reader(knowledge):
    asyncio.run(check_guarded_cutover(knowledge, SCOPE))


def test_postgres_guarded_promotion_requires_every_reader(postgres_dsn):
    async def run():
        scope = ralf.Scope("guarded-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as store:
            await check_guarded_cutover(store, scope)

    asyncio.run(asyncio.wait_for(run(), 20))


def test_expired_owner_cannot_read_or_release_its_replacement(monkeypatch):
    from relf_agent import knowledge_index_readers as readers_module

    clock = [100.0]
    monkeypatch.setattr(readers_module, "monotonic", lambda: clock[0])

    async def run():
        source = ralf.InMemoryKnowledgeStore()
        await ingest(source, SCOPE, "guide", "initial", 0)
        blue, _, targets = catalog(source)
        await baseline(blue, SCOPE, "blue")
        router = ralf.RoutedVectorRetriever(source, targets)
        await router.configure_readers(SCOPE, "docs", readers=["api"])

        old_cm = router.reader(SCOPE, "docs", reader_id="api", lease_seconds=9)
        old = await old_cm.__aenter__()
        try:
            await router.promote(
                SCOPE, "docs", consumer="blue", expected_revision=0, command_id="initial"
            )
            clock[0] += 9
            with pytest.raises(CoordinatorBusy):
                await old.retrieve(SCOPE, "docs", QUERY)
            async with router.reader(
                SCOPE, "docs", reader_id="api", lease_seconds=9
            ) as replacement:
                await old_cm.__aexit__(None, None, None)
                assert (await replacement.retrieve(SCOPE, "docs", QUERY)).items
        finally:
            await old_cm.__aexit__(None, None, None)

    asyncio.run(asyncio.wait_for(run(), 10))


def test_upgrade_live_route_requires_reader_calibration_and_policy_is_stable():
    async def run():
        store = ralf.InMemoryKnowledgeStore()
        await ingest(store, SCOPE, "one", "initial", 0)
        blue, _, targets = catalog(store)
        await baseline(blue, SCOPE, "blue")
        router = ralf.RoutedVectorRetriever(store, targets)
        await router.promote(SCOPE, "docs", consumer="blue", expected_revision=0, command_id="init")
        with pytest.raises(ralf.KnowledgeIndexReadersNotReady):
            await router.configure_readers(SCOPE, "docs", readers=["api"])
        assert (await router.retrieve(SCOPE, "docs", QUERY)).items
        async with router.reader(SCOPE, "docs", reader_id="api") as reader:
            assert await router.configure_readers(SCOPE, "docs", readers=["api"]) == ("api",)
            with pytest.raises(DefinitionMismatch, match="already configured"):
                await router.configure_readers(SCOPE, "docs", readers=["replacement"])
            assert (await reader.retrieve(SCOPE, "docs", QUERY)).items
        with pytest.raises(AuthorizationDenied):
            await router.retrieve(SCOPE, "docs", QUERY)

    asyncio.run(run())


def test_postgres_reader_exit_and_promotion_are_serialized(postgres_dsn):
    from relf_agent.postgres import _advisory_key

    async def run():
        scope = ralf.Scope("reader-release-race-" + uuid.uuid4().hex, "owner")
        key = _advisory_key(("knowledge-changes", scope.workspace, scope.principal, "docs"))
        released, allow_release, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()

        class LeavingStore(ralf.PostgresKnowledgeStore):
            async def _execute(self, statement, parameters=(), **options):
                result = await super()._execute(statement, parameters, **options)
                if statement.startswith("DELETE FROM ralf_knowledge_index_reader_leases "):
                    released.set()
                    await allow_release.wait()
                return result

        class PromotionStore(ralf.PostgresKnowledgeStore):
            async def _execute(self, statement, parameters=(), **options):
                if (statement, parameters) == ("SELECT pg_advisory_xact_lock(%s)", (key,)):
                    waiting.set()
                return await super()._execute(statement, parameters, **options)

        async with postgres(postgres_dsn, scope) as source:
            await ingest(source, scope, "a", "initial", 0)
            blue, green, targets = catalog(source)
            await baseline(blue, scope, "blue")
            await baseline(green, scope, "green")
            main = ralf.RoutedVectorRetriever(source, targets)
            await main.configure_readers(scope, "docs", readers=["east", "west"])
            leaving = await LeavingStore.connect(postgres_dsn, backend_id=source.backend_id)
            promotion = await PromotionStore.connect(postgres_dsn, backend_id=source.backend_id)

            def controller(store):
                return ralf.RoutedVectorRetriever(
                    store,
                    {
                        name: ralf.VectorRetriever(store, r.index, BootstrapEmbedding())
                        for name, r in targets.items()
                    },
                )

            leave_task = promote_task = None
            try:
                async with main.reader(scope, "docs", reader_id="east"):
                    context = controller(leaving).reader(scope, "docs", reader_id="west")
                    await context.__aenter__()
                    original = await main.promote(
                        scope, "docs", consumer="blue", expected_revision=0, command_id="init"
                    )
                    leave_task = asyncio.create_task(context.__aexit__(None, None, None))
                    await released.wait()
                    promote_task = asyncio.create_task(
                        controller(promotion).promote(
                            scope,
                            "docs",
                            consumer="green",
                            expected_revision=1,
                            command_id="switch",
                        )
                    )
                    await waiting.wait()
                    assert not promote_task.done()
                    assert await main.current_route(scope, "docs") == original
                    allow_release.set()
                    await leave_task
                    with pytest.raises(ralf.KnowledgeIndexReadersNotReady) as expired:
                        await promote_task
                    assert expired.value.readers == ("west",)
                    assert await main.current_route(scope, "docs") == original
            finally:
                allow_release.set()
                await asyncio.gather(
                    *(task for task in (leave_task, promote_task) if task is not None),
                    return_exceptions=True,
                )
                await promotion.aclose()
                await leaving.aclose()

    asyncio.run(asyncio.wait_for(run(), 20))
