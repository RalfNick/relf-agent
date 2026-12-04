"""Remote observation of the original Run tree and its per-Run checkpoints."""

import asyncio
from contextlib import aclosing

import httpx
import pytest

import relf_agent as r
from relf_agent.a2a import A2AApplication, A2AClient, A2AError
from relf_agent.errors import AuthorizationDenied
from relf_agent.handoff import SQLiteInbox

from .test_run_tree_stream import Provider, collect, definition, key, open_local
from .test_workflow_async_cancellation import nodes

URL = "http://test/rpc"
LOCATOR = "tree-service"


def app_for(engine, inbox, *, locator=LOCATOR, **options):
    async def auth(headers):
        if headers.get("authorization") != "Bearer reader":
            raise AuthorizationDenied("No reader")
        return engine.scope

    return A2AApplication(
        engine_for_scope=lambda _: engine,
        authenticate=auth,
        inbox=inbox,
        spec=definition(),
        url=URL,
        run_tree_authority_locator=locator,
        **options,
    )


def client_for(http):
    return A2AClient(URL, client=http, headers={"Authorization": "Bearer reader"})


def test_remote_tree_pagination_reconnects_after_authority_reopen(tmp_path):
    async def run():
        path = tmp_path / "runs.sqlite"
        inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
        try:
            async with open_local(path, Provider()) as runtime:
                handle = await runtime.create_agent(definition()).submit("q", command_id="one")
                await handle.wait(wait_timeout=5, terminal_only=True)
                task_id = handle.ref.run_id
                scope = runtime.scope
                app = app_for(runtime.engine, inbox)
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    client = client_for(http)
                    card = await client.discover()
                    assert any(
                        ext["uri"] == "urn:ralf:a2a:run-tree-events:v1"
                        for ext in card["capabilities"]["extensions"]
                    )
                    prefix = []
                    async with aclosing(
                        client.stream_tree_updates(task_id, scope=scope, page_size=1)
                    ) as stream:
                        async for row in stream:
                            prefix.append(row)
                            if row.event.kind == "model_delta":
                                break
                    cursor = r.RunTreeCursor.from_dict(prefix[-1].cursor.to_dict())
                    assert len(prefix[-1].path) == 3
            async with open_local(path, Provider()) as runtime:
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app_for(runtime.engine, inbox))
                ) as http:
                    client = client_for(http)
                    rest = await collect(
                        client.stream_tree_updates(task_id, scope=scope, after=cursor)
                    )
                    handle = await runtime.aattach(await runtime.areference(task_id))
                    full = await collect(handle.stream_tree_updates(follow=False))
                    assert set(map(key, prefix + rest)) == set(map(key, full))
                    assert len(prefix + rest) == len(full)
                    assert any(row.event.kind == "model_end" for row in rest)
                    end = await client.get_tree_events(task_id, scope=scope, after=rest[-1].cursor)
                    assert end.terminal and end.events == () and end.cursor == rest[-1].cursor
                    forged = cursor.to_dict()
                    forged["positions"][-1]["run_id"] = "unrelated"
                    with pytest.raises(A2AError):
                        await client.get_tree_events(
                            task_id, scope=scope, after=r.RunTreeCursor.from_dict(forged)
                        )
                    with pytest.raises(AuthorizationDenied):
                        await client.get_tree_events(task_id, scope=r.Scope("foreign", "reader"))
        finally:
            inbox.close()

    asyncio.run(run())


@pytest.mark.parametrize("remote", [False, True], ids=["local", "a2a"])
def test_tree_drains_active_sibling_after_parallel_failure(tmp_path, remote):
    async def run():
        entered, failed, finish = (asyncio.Event() for _ in range(3))

        class Store(r.SQLiteStore):
            def emit(self, run_id, kind, data=None):
                super().emit(run_id, kind, data)
                if kind == "run_failed":
                    failed.set()

        class Component:
            identity = {"kind": "tree-parallel-node", "version": "1"}

            async def execute(self, input, config, context):
                if input == "bad":
                    await entered.wait()
                    return "invalid-output"
                entered.set()
                await finish.wait()
                return input

        plan = r.GraphWorkflowSpec(
            "parallel",
            [
                r.GraphNode(
                    "bad",
                    executor="business",
                    input=r.Literal("bad"),
                    output_schema={"type": "integer"},
                ),
                r.GraphNode("slow", executor="business", input=r.Literal(None)),
            ],
            max_concurrency=2,
        )
        engine = r.LocalEngine(
            Store(tmp_path / "tree.sqlite"),
            providers={},
            tools=r.ToolRegistry(),
            workflow_executors=nodes(Component()),
        )
        inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
        try:
            async with r.Runtime(engine, owned=True) as runtime:
                handle = await runtime.create_agent(plan).submit("q", command_id="one")
                reading = None
                try:
                    await asyncio.wait_for(failed.wait(), 5)
                    assert (await handle.status()).state == "failed"
                    if remote:
                        transport = httpx.ASGITransport(app=app_for(engine, inbox))
                        async with httpx.AsyncClient(transport=transport) as http:
                            client = client_for(http)
                            run_id, scope = handle.ref.run_id, runtime.scope
                            page = await client.get_tree_events(run_id, scope=scope, limit=128)
                            assert any(row.event.source_kind == "run_failed" for row in page.events)
                            assert not page.terminal
                            finish.set()
                            stream = client.stream_tree_updates(
                                run_id, scope=scope, after=page.cursor, poll_interval=0.01
                            )
                            tail = await asyncio.wait_for(collect(stream), 5)
                    else:
                        stream = handle.stream_tree_updates(poll_interval=0.01)
                        reading = asyncio.create_task(collect(stream))
                        with pytest.raises(TimeoutError):
                            await asyncio.wait_for(asyncio.shield(reading), 0.05)
                        finish.set()
                        tail = await asyncio.wait_for(reading, 5)
                    assert stream.terminal
                    kinds = [row.event.source_kind for row in tail]
                    assert "tool_receipt_recorded" in kinds
                    assert kinds[-1] == "workflow_quiesced"
                finally:
                    finish.set()
                    if reading is not None:
                        await asyncio.gather(reading, return_exceptions=True)
        finally:
            inbox.close()

    asyncio.run(run())


def test_remote_tree_is_opt_in_and_rejects_another_locator(tmp_path):
    async def run():
        inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
        try:
            async with open_local(tmp_path / "runs.sqlite", Provider()) as runtime:
                handle = await runtime.create_agent(definition()).submit("q", command_id="one")
                await handle.wait(wait_timeout=5, terminal_only=True)
                before = await handle.status()
                run_id = handle.ref.run_id
                params = {"id": run_id}

                async def request(locator, *, authorized=True):
                    app = app_for(runtime.engine, inbox, locator=locator)
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                        reply = await http.post(
                            URL,
                            headers={"Authorization": "Bearer reader"} if authorized else {},
                            json={
                                "jsonrpc": "2.0",
                                "id": 1,
                                "method": "tasks/treeEvents",
                                "params": params,
                            },
                        )
                    return app.agent_card(), reply

                card, response = await request(None)
                assert response.json()["error"]["code"] == -32601
                assert not any(
                    "run-tree-events" in item["uri"] for item in card["capabilities"]["extensions"]
                )
                _, response = await request(LOCATOR)
                params["after"] = response.json()["result"]["cursor"]
                for locator, authorized in [("unrelated-service", True), (LOCATOR, False)]:
                    _, response = await request(locator, authorized=authorized)
                    assert response.status_code == 401
                params["after"]["root"]["workspace"] = "other"
                _, response = await request(LOCATOR)
                assert response.status_code == 401
                assert await handle.status() == before
        finally:
            inbox.close()

    asyncio.run(run())


def test_remote_tree_cancelling_idle_follow_does_not_cancel_the_run(tmp_path):
    async def run():
        release = asyncio.Event()
        inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
        try:
            async with open_local(tmp_path / "runs.sqlite", Provider(release)) as runtime:
                handle = await runtime.create_agent(definition()).submit("q", command_id="one")
                try:
                    transport = httpx.ASGITransport(app=app_for(runtime.engine, inbox))
                    async with httpx.AsyncClient(transport=transport) as http:
                        client = client_for(http)
                        async with asyncio.timeout(5):
                            async with aclosing(
                                client.stream_tree_updates(
                                    handle.ref.run_id, scope=runtime.scope, poll_interval=0.01
                                )
                            ) as view:
                                async for row in view:
                                    if row.event.kind == "model_delta":
                                        break
                            unseen = await collect(
                                client.stream_tree_updates(
                                    handle.ref.run_id,
                                    scope=runtime.scope,
                                    after=row.cursor,
                                    follow=False,
                                )
                            )
                        checkpoint = unseen[-1].cursor if unseen else row.cursor
                        async with aclosing(
                            client.stream_tree_updates(
                                handle.ref.run_id,
                                scope=runtime.scope,
                                after=checkpoint,
                                poll_interval=0.01,
                            )
                        ) as view:
                            pending = asyncio.create_task(anext(view))
                            await asyncio.sleep(0.04)
                            assert not pending.done()
                            pending.cancel()
                            with pytest.raises(asyncio.CancelledError):
                                await pending
                        assert (await handle.status()).state == "running"
                        release.set()
                        async with asyncio.timeout(5):
                            tail = await collect(
                                client.stream_tree_updates(
                                    handle.ref.run_id,
                                    scope=runtime.scope,
                                    after=row.cursor,
                                )
                            )
                        assert any(event.event.kind == "model_end" for event in tail)
                        assert (await handle.status()).state == "succeeded"
                finally:
                    release.set()
        finally:
            inbox.close()

    asyncio.run(run())


@pytest.mark.parametrize("change", ["gap", "foreign_run", "wrong_end", "forged_link"])
def test_client_rejects_page_inconsistent_with_original_envelopes(tmp_path, change):
    async def run():
        inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
        try:
            async with open_local(tmp_path / "runs.sqlite", Provider()) as runtime:
                handle = await runtime.create_agent(definition()).submit("q", command_id="one")
                await handle.wait(wait_timeout=5, terminal_only=True)
                original = httpx.ASGITransport(app=app_for(runtime.engine, inbox))

                async def tamper(request):
                    response = await original.handle_async_request(request)
                    reply = await response.aread()
                    import json

                    wire = json.loads(reply)
                    result = wire["result"]
                    events = result["events"]
                    if change == "gap":
                        events.pop(0)
                    elif change == "foreign_run":
                        events[0]["event"]["run_id"] = "not-in-tree"
                    elif change == "wrong_end":
                        result["cursor"]["positions"][0]["after"] += 1
                    else:
                        link = next(
                            row for row in events if row["event"]["kind"] == "child_submitted"
                        )
                        link["event"]["data"]["run_id"] = "not-the-child"
                    return httpx.Response(200, json=wire)

                async with httpx.AsyncClient(transport=httpx.MockTransport(tamper)) as http:
                    with pytest.raises(A2AError, match="invalid Run tree event page"):
                        await client_for(http).get_tree_events(
                            handle.ref.run_id, scope=runtime.scope, limit=128
                        )
        finally:
            inbox.close()

    asyncio.run(run())


def test_remote_page_byte_limit_preserves_last_delivered_checkpoint(tmp_path):
    async def run():
        inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
        try:
            async with open_local(tmp_path / "runs.sqlite", Provider()) as runtime:
                handle = await runtime.create_agent(definition()).submit("q", command_id="one")
                await handle.wait(wait_timeout=5, terminal_only=True)

                async def read(after=None, max_bytes=262144):
                    app = app_for(runtime.engine, inbox, max_response_bytes=max_bytes)
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                        return await client_for(http).get_tree_events(
                            handle.ref.run_id, scope=runtime.scope, after=after
                        )

                full = await read()
                short = await read(max_bytes=1200)
                assert 0 < len(short.events) < len(full.events)
                assert not short.terminal
                assert short.events == full.events[: len(short.events)]
                suffix = await read(after=short.cursor)
                assert set(map(key, short.events + suffix.events)) == set(map(key, full.events))
                assert len(short.events + suffix.events) == len(full.events)
                assert suffix.terminal
        finally:
            inbox.close()

    asyncio.run(run())
