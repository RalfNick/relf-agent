"""Tree Webhook recovery with original lineage and per-Run event positions."""

import asyncio
import json
import os
import sqlite3
from contextlib import AsyncExitStack, closing

import httpx
import pytest

import relf_agent as r

from .test_a2a_push import TARGET, _dispatch_until
from .test_a2a_push_events import _approval_host
from .test_a2a_push_postgres import postgres_schema
from .test_a2a_tree_events import client_for
from .test_a2a_v1 import message, rpc

LOCATOR = "push-tree-fixture"


@pytest.mark.parametrize(
    ("authority", "storage"),
    [("local", "sqlite"), ("temporal", "sqlite"), ("local", "postgres"), ("temporal", "postgres")],
)
def test_nested_approval_push_parks_and_recovers_original_child_frame(tmp_path, authority, storage):
    if authority == "temporal" and not all(
        os.environ.get(name) for name in ("RALF_TEST_TEMPORAL_ADDRESS", "RALF_TEST_POSTGRES_DSN")
    ):
        pytest.skip("requires real Temporal and PostgreSQL")

    async def run():
        attempts, effects = [], []
        lose_reply = True
        path = tmp_path / "tree-push.sqlite"

        async def receiver(request):
            nonlocal lose_reply
            frame = json.loads(request.content)
            attempts.append((request.headers["idempotency-key"], request.content, frame))
            event = frame.get("artifactUpdate", {}).get("metadata", {}).get("ralf", {})
            if event.get("eventKind") == "approval_requested" and lose_reply:
                lose_reply = False
                raise httpx.ReadTimeout("callback reached but receipt was lost", request=request)
            return httpx.Response(204)

        leaf = r.AgentSpec("operator", "Apply approved change", ("change",))
        inner = r.TeamSpec("review", {"operator": leaf}, child_budget=8)
        outer = r.TeamSpec("pipeline", {"review": inner}, child_budget=16)

        async with AsyncExitStack() as stack:
            if storage == "postgres":
                dsn, schema, database = await stack.enter_async_context(postgres_schema())
            scope, engine, inbox = await stack.enter_async_context(
                _approval_host(tmp_path, authority, effects, composite=True)
            )

            async def authenticate(headers):
                return scope

            async def open_dispatcher(mode):
                options = {
                    "targets": {scope: {TARGET: None}},
                    "transport": httpx.MockTransport(receiver),
                    "poll_interval": 0.01,
                    "delivery_mode": mode,
                }
                if storage == "postgres":
                    return await r.A2APushNotifications.connect_postgres(
                        dsn, schema=schema, **options
                    )
                return r.A2APushNotifications(path, **options)

            def application(push, locator=LOCATOR):
                return r.A2AApplication(
                    engine_for_scope=lambda _: engine,
                    spec=outer,
                    inbox=inbox,
                    authenticate=authenticate,
                    url="http://test/rpc",
                    enable_v1_jsonrpc=True,
                    task_push=push,
                    run_tree_authority_locator=locator,
                    timeout=20,
                )

            async with await open_dispatcher("tree-transitions") as push:
                app = application(push)
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    params = message("order")
                    params["configuration"]["taskPushNotificationConfig"] = {"url": TARGET}
                    root = (await rpc(http, "SendMessage", params)).json()["result"]["task"]
                    root_id = root["id"]
                    assert (await engine.drive(root_id)).state == "waiting_approval"
                    page = await client_for(http).get_tree_events(root_id, scope=scope)
                    (request,) = [
                        event
                        for event in page.events
                        if event.event.source_kind == "approval_requested"
                    ]
                    leaf_id = request.path[-1]
                    assert len(request.path) == 3
                (approval,) = (await app._engine(scope).status(leaf_id)).pending
                controls = app._engine(scope)
                controls.require_run_control("approve")
                await controls.approve(
                    leaf_id,
                    approval["action_id"],
                    approval["digest"],
                    command_id="accept-change",
                )
                await engine.drive(root_id)
                async with asyncio.timeout(12):
                    while (await controls.status(root_id)).state != "succeeded":  # noqa: ASYNC110
                        await asyncio.sleep(0.05)
                assert not attempts
                async with asyncio.timeout(15):
                    while lose_reply:  # noqa: ASYNC110
                        await push.dispatch_once(app)
                        await asyncio.sleep(0.02)

                where = "WHERE done=1 AND event_cursor IS NULL"
                if storage == "postgres":
                    from psycopg import sql

                    result = await database.execute(
                        sql.SQL(
                            "SELECT COUNT(*),MAX(pending_tree_cursor) FROM {}.relf_a2a_push_v1 "
                            + where
                        ).format(sql.Identifier(schema))
                    )
                    parked, raw = await result.fetchone()
                else:
                    with closing(sqlite3.connect(path)) as db:
                        parked, raw = db.execute(
                            "SELECT COUNT(*),MAX(pending_tree_cursor) FROM a2a_push " + where
                        ).fetchone()
                assert parked == 1
                pending = r.RunTreeCursor.from_dict(json.loads(raw))
                assert pending.root.run_id == root_id
                assert (
                    next(item.after for item in pending.positions if item.run_id == leaf_id)
                    == request.event.cursor.after
                )

            lost = attempts[-1]
            async with await open_dispatcher("snapshots") as push:
                wrong = application(push, locator="another-tree-authority")
                await asyncio.sleep(0.05)
                before = len(attempts)
                assert await push.dispatch_once(wrong) == 0
                assert len(attempts) == before
                app = application(push)
                await _dispatch_until(push, app)
                assert attempts[-1] == lost
                async with asyncio.timeout(15):
                    while "task" not in attempts[-1][2]:  # noqa: ASYNC110
                        await _dispatch_until(push, app)
                assert await push.dispatch_once(app) == 0

            frames = [frame for _, _, frame in attempts]
            assert frames[-1]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
            assert frames[-1]["task"]["id"] == root_id
            children = [frame["artifactUpdate"] for frame in frames if "artifactUpdate" in frame]
            assert all(item["taskId"] == root_id for item in children)
            assert all(item["contextId"] == root["contextId"] for item in children)
            leaf_updates = [
                item
                for item in children
                if item["metadata"]["ralf"]["runPath"] == list(request.path)
            ]
            assert leaf_updates
            data = [item["artifact"]["parts"][0]["data"] for item in leaf_updates]
            assert all(
                item.keys() == {"runId", "state"} and item["runId"] == leaf_id for item in data
            )
            names = [item["metadata"]["ralf"]["eventKind"] for item in leaf_updates]
            assert names.count("approval_requested") == 2
            assert names.index("approval_applied") > names.index("approval_requested")
            assert data[-1]["state"] == "TASK_STATE_COMPLETED"
            for current in {tuple(item["metadata"]["ralf"]["runPath"]) for item in children}:
                order = [
                    item["metadata"]["ralf"]["eventSequence"]
                    for item in children
                    if tuple(item["metadata"]["ralf"]["runPath"]) == current
                ]
                assert order == sorted(order)
            assert len(effects) == 1

            if authority == "temporal":
                for index, run_id in enumerate(request.path):
                    history = await engine.client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"a2a-push-tree-{storage}-history-{index}.json").write_text(
                        history.to_json()
                    )
                    await r.replay_temporal_history(history, namespace=engine.client.namespace)

    asyncio.run(asyncio.wait_for(run(), 95))


def test_tree_push_requires_a_locator_before_admitting_a_task(tmp_path):
    from .test_a2a_v1 import make_app

    async def run():
        async with r.A2APushNotifications(
            tmp_path / "push.sqlite",
            targets={r.Scope(): {TARGET: None}},
            delivery_mode="tree-transitions",
        ) as push:
            app, engine, inbox = make_app(tmp_path, task_push=push, enable_v1_jsonrpc=True)
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    request = message("order")
                    request["configuration"]["taskPushNotificationConfig"] = {"url": TARGET}
                    reply = (await rpc(http, "SendMessage", request)).json()
                    assert reply["error"]["code"] == -32602
                    assert inbox.pending(engine.scope) == []
                    assert engine.providers["default"].calls == 0
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())
