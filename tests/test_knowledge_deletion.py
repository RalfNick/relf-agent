"""Deletion receipts settle in the same authority as the original tombstone."""

import asyncio
import os
import subprocess
import sys
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from relf_agent import (
    Document,
    HashEmbeddingProvider,
    InMemoryKnowledgeStore,
    InMemoryVectorIndex,
    PostgresKnowledgeStore,
    RetrievalQuery,
    Scope,
    SQLiteKnowledgeStore,
    VectorRetriever,
)
from relf_agent.errors import BudgetExceeded, IdempotencyConflict, ValidationError
from relf_agent.memory import memory_call
from relf_agent.retrieval import KnowledgeVersionConflict

from .test_postgres_adapter import postgres_dsn as _postgres_dsn

postgres_dsn = _postgres_dsn
DOC = "guide"
CONTENT = "timeout recovery blue"
SCOPE = Scope("knowledge-test", "owner")


@pytest.fixture(params=["memory", "sqlite"])
def local(request, tmp_path):
    store = (
        InMemoryKnowledgeStore()
        if request.param == "memory"
        else SQLiteKnowledgeStore(tmp_path / "knowledge.sqlite")
    )
    with store:
        yield store


def test_replay_is_scoped_and_keeps_a_new_revision(local):
    assert local.put(SCOPE, "docs", Document(DOC, CONTENT), expected_version=0) == 1
    assert local.deletion_receipt(SCOPE, "docs", "delete") is None
    assert local.delete(SCOPE, "docs", DOC, command_id="delete", expected_version=1) == 2
    assert local.get(SCOPE, "docs", DOC) is None
    assert local.lexical(SCOPE, "docs", RetrievalQuery("timeout")).items == ()
    receipt = local.deletion_receipt(SCOPE, "docs", "delete")
    assert (receipt.document_id, receipt.document_version) == (DOC, 2)
    assert local.deletion_receipt(SCOPE, "other", "delete") is None
    assert local.deletion_receipt(Scope(SCOPE.workspace, "other"), "docs", "delete") is None

    with pytest.raises(IdempotencyConflict):
        local.delete(SCOPE, "docs", "another", command_id="delete", expected_version=1)
    with pytest.raises(KnowledgeVersionConflict):
        local.delete(SCOPE, "docs", DOC, command_id="absent", expected_version=1)
    assert local.deletion_receipt(SCOPE, "docs", "absent") is None

    assert local.put(SCOPE, "docs", Document(DOC, "updated"), expected_version=2) == 3
    assert local.delete(SCOPE, "docs", DOC, command_id="delete", expected_version=1) == 2
    with pytest.raises(IdempotencyConflict):
        local.delete(SCOPE, "docs", DOC, command_id="delete", expected_version=3)
    assert local.get(SCOPE, "docs", DOC).text == "updated"


def test_capacity_preserves_replay_and_rejects_new_deletes(local, monkeypatch):
    monkeypatch.setattr("relf_agent.retrieval._DELETION_CAPACITY", 1)
    local.put(SCOPE, "docs", Document(DOC, CONTENT), expected_version=0)
    local.delete(SCOPE, "docs", DOC, command_id="first", expected_version=1)
    assert local.delete(SCOPE, "docs", DOC, command_id="first", expected_version=1) == 2
    local.put(SCOPE, "docs", Document(DOC, "updated"), expected_version=2)
    with pytest.raises(BudgetExceeded):
        local.delete(SCOPE, "docs", DOC, command_id="second", expected_version=3)
    assert local.get(SCOPE, "docs", DOC).version == 3
    assert local.deletion_receipt(SCOPE, "docs", "second") is None


def test_stale_vector_hit_is_hidden_after_delete(local):
    async def run():
        embedding = HashEmbeddingProvider(dimensions=16)
        index = InMemoryVectorIndex(dimensions=16)
        retriever = VectorRetriever(local, index, embedding)
        await memory_call(local.put, SCOPE, "docs", Document(DOC, CONTENT), expected_version=0)
        await retriever.index_document(SCOPE, "docs", DOC)
        query = RetrievalQuery("timeout")
        assert (await retriever.retrieve(SCOPE, "docs", query)).items
        await memory_call(local.delete, SCOPE, "docs", DOC, command_id="delete", expected_version=1)
        assert (await retriever.retrieve(SCOPE, "docs", query)).items == ()
        await memory_call(
            local.put, SCOPE, "docs", Document(DOC, "timeout revised"), expected_version=2
        )
        assert (await retriever.retrieve(SCOPE, "docs", query)).items == ()
        await retriever.index_document(SCOPE, "docs", DOC)
        (item,) = (await retriever.retrieve(SCOPE, "docs", query)).items
        assert item.version == 3

    asyncio.run(run())


def test_sqlite_commanded_delete_requires_a_committed_transaction(tmp_path):
    with SQLiteKnowledgeStore(tmp_path / "knowledge.sqlite") as store:
        store.put(SCOPE, "docs", Document(DOC, CONTENT), expected_version=0)
        with store.store.transaction(), pytest.raises(ValidationError, match="transaction"):
            store.delete(SCOPE, "docs", DOC, command_id="delete", expected_version=1)
        assert store.deletion_receipt(SCOPE, "docs", "delete") is None
        assert store.get(SCOPE, "docs", DOC).version == 1


@asynccontextmanager
async def postgres(dsn, scope):
    store = await PostgresKnowledgeStore.connect(dsn, backend_id="deletion-pg")
    await store.initialize()
    try:
        yield store
    finally:
        for table in (
            "ralf_knowledge_deletions",
            "ralf_knowledge_changes",
            "ralf_knowledge_terms",
            "ralf_knowledge_chunks",
            "ralf_knowledge_documents",
        ):
            await store.connection.execute(
                f"DELETE FROM {table} WHERE workspace=%s", (scope.workspace,)
            )
        await store.aclose()


def test_postgres_independent_connections_share_same_command(postgres_dsn):
    async def run():
        scope = Scope("delete-race-" + uuid.uuid4().hex, "owner")
        async with postgres(postgres_dsn, scope) as first:
            second = await PostgresKnowledgeStore.connect(postgres_dsn, backend_id="deletion-pg")
            try:
                for document in (DOC, "other"):
                    await first.put(scope, "docs", Document(document, CONTENT), expected_version=0)
                assert await asyncio.gather(
                    first.delete(scope, "docs", DOC, command_id="delete", expected_version=1),
                    second.delete(scope, "docs", DOC, command_id="delete", expected_version=1),
                ) == [2, 2]
                with pytest.raises(IdempotencyConflict):
                    await second.delete(
                        scope, "docs", "other", command_id="delete", expected_version=1
                    )
                assert (await second.get(scope, "docs", "other")).version == 1
                assert (await second.deletion_receipt(scope, "docs", "delete")).document_id == DOC

                for document in ("left", "right"):
                    await first.put(scope, "docs", Document(document, CONTENT), expected_version=0)
                outcomes = await asyncio.gather(
                    first.delete(scope, "docs", "left", command_id="race", expected_version=1),
                    second.delete(scope, "docs", "right", command_id="race", expected_version=1),
                    return_exceptions=True,
                )
                assert outcomes.count(2) == 1
                assert sum(isinstance(item, IdempotencyConflict) for item in outcomes) == 1
                winner, loser = ("left", "right") if outcomes[0] == 2 else ("right", "left")
                assert (await first.deletion_receipt(scope, "docs", "race")).document_id == winner
                assert (await second.get(scope, "docs", loser)).version == 1
            finally:
                await second.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres"])
@pytest.mark.parametrize("mode", ["before", "after"])
def test_worker_exit_around_delete_commit(tmp_path, backend, mode):
    dsn = os.environ.get("RALF_TEST_POSTGRES_DSN")
    if backend == "postgres" and not dsn:
        pytest.skip("Set RALF_TEST_POSTGRES_DSN for actual PostgreSQL crash tests")
    scope = Scope("delete-crash-" + uuid.uuid4().hex, "owner")
    path = tmp_path / "knowledge.sqlite"
    env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(Path(__file__).parents[1] / "src")}
    if dsn:
        env["RALF_TEST_POSTGRES_DSN"] = dsn

    async def exercise(reopen):
        async with reopen() as store:
            await memory_call(store.put, scope, "docs", Document(DOC, CONTENT), expected_version=0)
        child = await asyncio.to_thread(
            subprocess.run,
            [
                sys.executable,
                "-m",
                "tests.knowledge_deletion_crash_fixture",
                backend,
                mode,
                str(path),
                scope.workspace,
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert child.returncode == 79 and "crash-window-reached" in child.stdout, child.stderr
        async with reopen() as store:
            receipt = await memory_call(store.deletion_receipt, scope, "docs", "delete")
            changes = await memory_call(store.knowledge_changes, scope, "docs")
            if mode == "before":
                assert changes == ()
            else:
                (change,) = changes
                assert (change.sequence, change.kind, change.command_id) == (1, "delete", "delete")
            record = await memory_call(store.get, scope, "docs", DOC)
            chunks = await memory_call(store.chunks, scope, "docs", DOC)
            if mode == "before":
                assert receipt is None and record.version == 1 and chunks
            else:
                assert record is None and chunks == []
                assert receipt.document_version == 2
            assert (
                await memory_call(
                    store.delete, scope, "docs", DOC, command_id="delete", expected_version=1
                )
                == 2
            )
            assert await memory_call(store.get, scope, "docs", DOC) is None

    @asynccontextmanager
    async def reopen():
        if backend == "sqlite":
            with SQLiteKnowledgeStore(path) as store:
                yield store
        else:
            store = await PostgresKnowledgeStore.connect(dsn, backend_id="deletion-pg")
            try:
                await store.initialize()
                yield store
            finally:
                await store.aclose()

    async def run():
        try:
            await exercise(reopen)
        finally:
            if backend == "postgres":
                async with postgres(dsn, scope):
                    pass

    asyncio.run(run())
