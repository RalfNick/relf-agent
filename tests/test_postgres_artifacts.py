"""PostgreSQL uses the same scoped Artifact port across independent connections."""

import asyncio
import json
import os
import uuid
from contextlib import AsyncExitStack

import pytest

import relf_agent as r
from relf_agent.errors import (
    AuthorizationDenied,
    BudgetExceeded,
    DefinitionMismatch,
    NotFound,
    ValidationError,
)

from .test_artifact_binding_configuration import declaration, profile
from .test_artifact_binding_execution import Reader, references


def _backend(**overrides):
    return {
        "adapter": "postgres",
        "config": {"dsn_env": "RALF_TEST_POSTGRES_DSN", "backend_id": "evidence", **overrides},
    }


@pytest.fixture
def dsn():
    if not (value := os.getenv("RALF_TEST_POSTGRES_DSN")):
        pytest.skip("requires PostgreSQL through RALF_TEST_POSTGRES_DSN")
    pytest.importorskip("psycopg")
    return value


def test_postgres_artifact_profile_preflight_is_async_and_requires_valid_limits(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("RALF_TEST_POSTGRES_DSN", "host=unused")
    builder = r.RuntimeBuilder()
    selected = profile([declaration({"backend": _backend()})])
    builder.validate_profile(selected)
    database = tmp_path / "runs.sqlite"
    with pytest.raises(ValidationError, match="async|abuild"):
        builder.build(selected, database)
    assert not database.exists()
    for invalid in (_backend(capacity=True), _backend(max_bytes=1_048_577), _backend(initialize=1)):
        with pytest.raises(ValidationError):
            builder.validate_profile(profile([declaration({"backend": invalid})]))


def test_postgres_artifacts_share_atomic_capacity_and_reference_integrity(dsn):
    async def run():
        scope = r.Scope("artifact-" + uuid.uuid4().hex, "owner")
        async with AsyncExitStack() as stack:
            first = await stack.enter_async_context(
                await r.PostgresArtifactStore.connect(dsn, backend_id="evidence", capacity=2)
            )
            with pytest.raises(ValidationError, match="Initialize"):
                await first.put(scope, "shared", {})
            await first.initialize()
            other = await stack.enter_async_context(
                await r.PostgresArtifactStore.connect(dsn, backend_id="evidence", capacity=2)
            )
            await other.initialize(create=False)
            try:
                assert first.identity == other.identity
                payload = {"text": "工单", "items": [1, None, True]}
                same = await asyncio.gather(
                    *(store.put(scope, "shared", payload) for store in (first, other) * 4)
                )
                ref = same[0]
                assert all(item == ref for item in same)
                winners = await asyncio.gather(
                    first.put(scope, "shared", {"winner": 1}),
                    other.put(scope, "shared", {"winner": 2}),
                    return_exceptions=True,
                )
                assert sum(isinstance(item, BudgetExceeded) for item in winners) == 1
                assert sum(isinstance(item, r.ArtifactReference) for item in winners) == 1
                assert await other.put(scope, "shared", payload) == ref
                assert await other.get(scope, ref, max_bytes=ref.byte_length) == payload
                with pytest.raises(ValidationError, match="read limit"):
                    await first.get(scope, ref, max_bytes=ref.byte_length - 1)
                with pytest.raises(AuthorizationDenied):
                    await first.get(r.Scope(scope.workspace, "other"), ref)
                with pytest.raises(AuthorizationDenied):
                    await first.delete(r.Scope(scope.workspace, "other"), ref)
                foreign = r.InMemoryArtifactStore(backend_id="other").put(scope, "other", payload)
                with pytest.raises(DefinitionMismatch):
                    await first.get(scope, foreign)
                expires = await other.put(scope, "expiry", payload, expires_at=1)
                with pytest.raises(NotFound, match="expired"):
                    await first.get(scope, expires)
                assert await first.delete(scope, expires)
                await first.connection.execute(
                    "UPDATE ralf_context_artifacts SET payload=%s WHERE artifact_id=%s",
                    (b"{}" * 2048, ref.artifact_id),
                )
                with pytest.raises(ValidationError, match="integrity|invalid"):
                    await other.get(scope, ref)
                with pytest.raises(ValidationError, match="identity"):
                    await first.put(scope, "shared", payload)
                assert await other.delete(scope, ref)
                assert not await first.delete(scope, ref)
                with pytest.raises(NotFound):
                    await other.get(scope, ref)
                assert await first.put(scope, "shared", payload) == ref
            finally:
                await first.connection.execute(
                    "DELETE FROM ralf_context_artifacts WHERE workspace=%s", (scope.workspace,)
                )

    asyncio.run(asyncio.wait_for(run(), 20))


def test_postgres_artifact_declaration_reopens_the_same_scope_and_namespace(tmp_path, dsn):
    async def run():
        scope = r.Scope("artifact-" + uuid.uuid4().hex, "owner")
        builder = r.RuntimeBuilder()
        selection = r.BindingSelection.ref("evidence", "1")
        path = tmp_path / "runs.sqlite"
        async with await builder.abuild(
            profile([declaration({"backend": _backend(initialize=True)})]), path, scope=scope
        ) as runtime:
            view, _ = runtime.binding_catalog.resolve("artifacts", selection, scope)
            store = view._target._backend
            assert isinstance(store, r.PostgresArtifactStore) and not store.connection.closed
            ref = await view.put(scope, "evidence", {"source": "remote"}, expires_at=4_000_000_000)
        assert store.connection.closed
        selected = profile([declaration({"backend": _backend(initialize=False)})])
        async with await builder.abuild(selected, path, scope=scope) as runtime:
            view, _ = runtime.binding_catalog.resolve("artifacts", selection, scope)
            store = view._target._backend
            try:
                assert await view.get(scope, ref) == {"source": "remote"}
                assert (
                    await view.put(
                        scope, "evidence", {"source": "remote"}, expires_at=4_000_000_000
                    )
                    == ref
                )
            finally:
                assert await store.delete(scope, ref)
        assert store.connection.closed

    asyncio.run(asyncio.wait_for(run(), 20))


def test_local_managed_context_offloads_after_approval_and_reopen(tmp_path, dsn):
    calls = []
    scope = r.Scope("artifact-" + uuid.uuid4().hex, "owner")

    def lookup(arguments, context):
        calls.append(context.run_id)
        return "工单 evidence" * 1000

    def tools(config, context):
        registry = r.ToolRegistry()
        registry.register(
            r.ToolSpec("lookup", "Look up", {"type": "object"}, requires_approval=True),
            lookup,
        )
        return registry

    adapters = r.ComponentRegistry()
    adapters.register("provider", "artifact-reader", lambda *_: Reader())
    adapters.register("tools", "artifact-test-tools", tools)
    builder = r.RuntimeBuilder(adapters)
    selected = r.RuntimeProfile(
        "artifact-local",
        "1",
        {"default": {"adapter": "artifact-reader"}},
        {
            "tools": {"adapter": "artifact-test-tools"},
            "context_assembler": {
                "adapter": "managed-data-async",
                "config": {
                    "artifacts": _backend(initialize=True),
                    "namespace": "evidence",
                    "tool_result_chars": 1024,
                    "preview_chars": 64,
                },
            },
        },
    )
    path = tmp_path / "runs.sqlite"
    spec = r.AgentSpec("lookup", "Read", tools=["lookup"], max_context_chars=4000)

    async def run():
        async with await builder.abuild(selected, path, scope=scope) as runtime:
            handle = runtime.submit(spec, "read", command_id="lookup", budget=16)
            waiting = await runtime.drive(handle.run_id)
            assert waiting.state == "waiting_approval" and not calls
            (pending,) = waiting.pending
        async with await builder.abuild(selected, path, scope=scope) as runtime:
            runtime.approve(
                handle.run_id, pending["action_id"], pending["digest"], command_id="approve"
            )
            done = await runtime.drive(handle.run_id)
            assert done.state == "succeeded" and calls == [handle.run_id], done
            (record,) = references(runtime, handle.run_id)
            assert record["status"] == "verified"
            ref = r.ArtifactReference.from_dict(record["intent"]["reference"])
        async with await r.PostgresArtifactStore.connect(dsn, backend_id="evidence") as reopened:
            await reopened.initialize(create=False)
            assert json.loads(await reopened.get(scope, ref)) == "工单 evidence" * 1000
            assert await reopened.delete(scope, ref)

    asyncio.run(asyncio.wait_for(run(), 20))


def test_postgres_artifacts_pin_original_schema_and_preserve_borrowed_connection(dsn):
    from psycopg import AsyncConnection, sql

    async def run():
        scope = r.Scope("artifact-" + uuid.uuid4().hex, "owner")
        schema = "artifacts_" + uuid.uuid4().hex
        async with await AsyncConnection.connect(dsn, autocommit=True) as connection:
            await connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            try:
                await connection.execute(
                    sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
                )
                async with r.PostgresArtifactStore(connection, backend_id="evidence") as store:
                    await store.initialize()
                    assert store.identity["schema"] == schema
                    ref = await store.put(scope, "private", {"fixed": True})
                    await connection.execute("SET search_path TO pg_catalog")
                    assert await store.get(scope, ref) == {"fixed": True}
                    assert await store.delete(scope, ref)
                assert not connection.closed
                await connection.execute("SELECT 1")
            finally:
                await connection.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
                )

    asyncio.run(asyncio.wait_for(run(), 20))
