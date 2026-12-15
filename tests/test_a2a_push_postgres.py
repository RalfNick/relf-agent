"""Cross-host A2A Webhook ownership and recovery against PostgreSQL."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.handoff import HandoffError

from .test_a2a_push import TARGET
from .test_a2a_v1 import make_app, message, rpc


@asynccontextmanager
async def postgres_schema():
    dsn = os.getenv("RALF_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires real PostgreSQL")
    from psycopg import AsyncConnection, sql

    schema = f"push_{uuid.uuid4().hex}"
    async with await AsyncConnection.connect(dsn, autocommit=True) as conn:
        await conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            yield dsn, schema, conn
        finally:
            await conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


@pytest.mark.parametrize("interrupt", ["delete", "cancel", "disconnect"])
def test_postgres_push_handoff_preserves_pending_delivery(tmp_path, interrupt):
    async def run():
        async with postgres_schema() as (dsn, schema, admin):
            started, release = asyncio.Event(), asyncio.Event()
            deliveries = []
            effects = {}

            async def receive(request, *, first=False):
                key = request.headers["idempotency-key"]
                deliveries.append((key, request.content))
                effects.setdefault(key, request.content)
                if first:
                    started.set()
                    await release.wait()
                return httpx.Response(204)

            async def first_receiver(request):
                return await receive(request, first=True)

            async def open_push(receiver):
                return await r.A2APushNotifications.connect_postgres(
                    dsn,
                    schema=schema,
                    targets={r.Scope(): {TARGET: None}},
                    transport=httpx.MockTransport(receiver),
                    poll_interval=0.01,
                )

            async with await open_push(first_receiver) as first, await open_push(receive) as second:
                app, engine, inbox = make_app(
                    tmp_path,
                    [r.ModelResponse(output="finished")],
                    task_push=first,
                    enable_v1_jsonrpc=True,
                )
                other = r.A2AApplication(
                    engine_for_scope=lambda _: engine,
                    spec=app._spec,
                    inbox=inbox,
                    authenticate=app._authenticate,
                    url="http://test/rpc",
                    task_push=second,
                    enable_v1_jsonrpc=True,
                )
                try:
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=other)) as http:
                        result = (await rpc(http, "SendMessage", message("order"))).json()
                        task_id = result["result"]["task"]["id"]
                        params = {"taskId": task_id, "id": "config"}
                        registration = await rpc(
                            http, "CreateTaskPushNotificationConfig", {**params, "url": TARGET}
                        )
                        assert registration.json()["result"]["id"] == "config"
                        pending = asyncio.create_task(first.dispatch_once(app))
                        try:
                            await started.wait()
                            assert await second.dispatch_once(other) == 0
                            if interrupt == "delete":
                                deleting = asyncio.create_task(
                                    rpc(http, "DeleteTaskPushNotificationConfig", params)
                                )
                                try:
                                    while not deleting.done():
                                        result = await admin.execute(
                                            "SELECT 1 FROM pg_locks WHERE locktype='advisory' "
                                            "AND pid=%s AND NOT granted",
                                            (second._store._connection.info.backend_pid,),
                                        )
                                        if await result.fetchone() is not None:
                                            break
                                        await asyncio.sleep(0.01)
                                    else:
                                        pytest.fail("DELETE did not wait for ownership")
                                finally:
                                    release.set()
                                    await deleting
                                assert deleting.result().json()["result"] == {}
                                assert await pending == 1
                            elif interrupt == "cancel":
                                pending.cancel()
                                with pytest.raises(asyncio.CancelledError):
                                    await pending
                                assert await second.dispatch_once(other) == 1
                            else:
                                pid = first._store._connection.info.backend_pid
                                await admin.execute("SELECT pg_terminate_backend(%s, 2000)", (pid,))
                                assert await second.dispatch_once(other) == 1
                                release.set()
                                with pytest.raises(
                                    HandoffError, match="PostgreSQL push operation failed"
                                ):
                                    await pending
                        finally:
                            release.set()
                            await asyncio.gather(pending, return_exceptions=True)
                        assert await second.dispatch_once(other) == 0
                        assert len(effects) == 1
                        assert len(deliveries) == (1 if interrupt == "delete" else 2)
                        assert deliveries[-1] == deliveries[0]
                finally:
                    engine.close()
                    inbox.close()

    async def bounded():
        async with asyncio.timeout(15):
            await run()

    asyncio.run(bounded())


def test_postgres_registration_serializes_shared_capacity():
    async def run():
        async with postgres_schema() as (dsn, schema, _):
            options = {"schema": schema, "targets": {r.Scope(): {TARGET: None}}, "max_configs": 1}
            first, second = await asyncio.gather(
                r.A2APushNotifications.connect_postgres(dsn, **options),
                r.A2APushNotifications.connect_postgres(dsn, **options),
            )
            async with first, second:
                scope = r.Scope()
                configs = [
                    push.prepare(scope, {"id": name, "url": TARGET})
                    for push, name in ((first, "one"), (second, "two"))
                ]
                results = await asyncio.gather(
                    first.register(scope, "task", configs[0]),
                    second.register(scope, "task", configs[1]),
                    return_exceptions=True,
                )
                assert sum(isinstance(result, dict) for result in results) == 1
                (rejected,) = [result for result in results if isinstance(result, ValidationError)]
                assert str(rejected) == "Push configuration capacity reached"
                accepted = next(
                    index for index, result in enumerate(results) if isinstance(result, dict)
                )
                other_host = (second, first)[accepted]
                assert (
                    await other_host.register(scope, "task", configs[accepted]) == results[accepted]
                )

    asyncio.run(run())
