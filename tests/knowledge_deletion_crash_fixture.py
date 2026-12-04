"""Terminate a process immediately before or after a real delete commits."""

import asyncio
import os
import sys
from contextlib import contextmanager

from relf_agent import PostgresKnowledgeStore, Scope, SQLiteKnowledgeStore
from relf_agent.memory import memory_call

from .ingestion_crash_fixture import crash


async def run():
    backend, mode, path, workspace = sys.argv[1:]

    class PostgreSQL(PostgresKnowledgeStore):
        async def _execute(self, statement, *args, **kwargs):
            result = await super()._execute(statement, *args, **kwargs)
            if mode == "before" and statement.startswith("INSERT INTO ralf_knowledge_deletions "):
                crash()
            return result

    if backend == "sqlite":
        store = SQLiteKnowledgeStore(path)
        if mode == "before":
            original = store.store.transaction

            @contextmanager
            def transaction():
                with original():
                    yield
                    assert store.deletion_receipt(Scope(workspace, "owner"), "docs", "delete")
                    crash()

            store.store.transaction = transaction
    else:
        store = await PostgreSQL.connect(
            os.environ["RALF_TEST_POSTGRES_DSN"], backend_id="deletion-pg"
        )
        await store.initialize()
    await memory_call(
        store.delete,
        Scope(workspace, "owner"),
        "docs",
        "guide",
        command_id="delete",
        expected_version=1,
    )
    if mode == "after":
        crash()
    raise AssertionError("Expected process loss")


if __name__ == "__main__":
    asyncio.run(run())
