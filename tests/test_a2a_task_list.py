"""Native task catalog uses an indexed read of the active execution authority."""

import asyncio

import httpx

from relf_agent import ModelResponse
from relf_agent.run_listing import STATUS_TIMESTAMP_KEY
from relf_agent.types import canonical

from .test_a2a import make_app
from .test_a2a_scope_isolation import SCOPES, hosted
from .test_a2a_v1 import message, rpc


async def submit(http, name, *, headers=None):
    params = message(name)
    params["message"]["messageId"] = name
    options = {"headers": headers} if headers is not None else {}
    response = await rpc(http, "SendMessage", params, **options)
    return response.json()["result"]["task"]["id"]


async def list_tasks(http, params, **options):
    response = await rpc(http, "ListTasks", params, **options)
    return response.json()["result"]


def test_native_task_list_filters_and_orders_committed_status(tmp_path):
    async def scenario():
        app, engine, inbox = make_app(
            tmp_path,
            [ModelResponse(output="result")],
            enable_v1_jsonrpc=True,
            enable_task_listing=True,
        )
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                oldest = await submit(http, "oldest")
                middle = await submit(http, "middle")
                newest = await submit(http, "newest")
                assert (await engine.drive(oldest)).state == "succeeded"
                first = await list_tasks(http, {"pageSize": 2})
                assert [row["id"] for row in first["tasks"]] == [oldest, newest]
                assert first["pageSize"] == 2 and first["totalSize"] == 3
                assert "artifacts" not in first["tasks"][0]
                timestamp = first["tasks"][0]["status"]["timestamp"]
                assert timestamp >= first["tasks"][1]["status"]["timestamp"]
                second = await list_tasks(
                    http, {"pageSize": 2, "pageToken": first["nextPageToken"]}
                )
                assert [row["id"] for row in second["tasks"]] == [middle]
                assert second["totalSize"] == 3 and second["nextPageToken"] == ""
                filtered = await list_tasks(
                    http,
                    {
                        "status": "TASK_STATE_COMPLETED",
                        "contextId": oldest,
                        "statusTimestampAfter": timestamp,
                        "includeArtifacts": True,
                        "historyLength": 0,
                    },
                )
                assert filtered["totalSize"] == 1
                assert filtered["tasks"][0]["artifacts"][0]["parts"] == [
                    {"data": {"result": "result"}}
                ]
                future = await list_tasks(http, {"statusTimestampAfter": "2199-03-01T00:00:00Z"})
                assert future["tasks"] == [] and future["totalSize"] == 0
                changed = await rpc(
                    http,
                    "ListTasks",
                    {"status": "TASK_STATE_COMPLETED", "pageToken": first["nextPageToken"]},
                )
                assert changed.json()["error"]["code"] == -32602
                assert engine.providers["default"].calls == 1
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())


def test_native_task_list_scope_and_cursor_survive_reopen(tmp_path):
    async def scenario():
        alice, bob = ({"Authorization": "Bearer " + user} for user in ("alice", "bob"))
        with hosted(tmp_path, enable_v1_jsonrpc=True, enable_task_listing=True) as (app, engine):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                first = await submit(http, "alice-first", headers=alice)
                second = await submit(http, "alice-second", headers=alice)
                page = await list_tasks(http, {"pageSize": 1}, headers=alice)
                assert [row["id"] for row in page["tasks"]] == [second]
                token = page["nextPageToken"]
                foreign = await submit(http, "bob-task", headers=bob)
                # Routing Bob closes Alice's engine and reopens the same SQLite database.
                assert engine(SCOPES["bob"]).status(foreign).run_id == foreign
                view = await list_tasks(http, {}, headers=bob)
                assert [row["id"] for row in view["tasks"]] == [foreign]
                assert view["totalSize"] == 1
                denied = await rpc(http, "ListTasks", {"pageToken": token}, headers=bob)
                assert denied.json()["error"]["code"] == -32602
                resumed = await list_tasks(http, {"pageSize": 1, "pageToken": token}, headers=alice)
                assert [row["id"] for row in resumed["tasks"]] == [first]

    asyncio.run(scenario())


def test_task_pages_respect_response_budget_without_skipping_entries(tmp_path):
    async def scenario():
        app, engine, inbox = make_app(
            tmp_path,
            [ModelResponse(output="中" * 120), ModelResponse(output="中" * 120)],
            enable_v1_jsonrpc=True,
            enable_task_listing=True,
            max_response_bytes=1024,
        )
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                first = await submit(http, "first")
                assert (await engine.drive(first)).state == "succeeded"
                second = await submit(http, "second")
                assert (await engine.drive(second)).state == "succeeded"
                params = {"pageSize": 10, "includeArtifacts": True}
                response = await rpc(http, "ListTasks", params)
                assert len(response.content) <= 1024
                page = response.json()["result"]
                assert [row["id"] for row in page["tasks"]] == [second]
                assert page["nextPageToken"]
                continued = await list_tasks(http, {**params, "pageToken": page["nextPageToken"]})
                assert [row["id"] for row in continued["tasks"]] == [first]
                assert continued["nextPageToken"] == ""
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())


def test_task_list_reads_legacy_roots_and_excludes_managed_children(tmp_path):
    async def scenario():
        app, engine, inbox = make_app(tmp_path, enable_v1_jsonrpc=True, enable_task_listing=True)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                parent = await submit(http, "parent")
                child = await submit(http, "child")
                with engine.store.transaction():
                    original = engine.store.run(parent)
                    original.pop(STATUS_TIMESTAMP_KEY)
                    engine.store.conn.execute(
                        "UPDATE runs SET data=? WHERE id=?", (canonical(original), parent)
                    )
                    managed = {**engine.store.run(child), "parent_id": parent}
                    engine.store.conn.execute(
                        "UPDATE runs SET data=? WHERE id=?", (canonical(managed), child)
                    )
                result = await list_tasks(http, {})
                assert result["totalSize"] == 1
                assert [row["id"] for row in result["tasks"]] == [parent]
                assert result["tasks"][0]["status"]["timestamp"].endswith("Z")
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())
