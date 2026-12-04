"""A2A Webhook delivery of retained original Task transition facts."""

import asyncio
import json
import os
import sqlite3
import uuid
from contextlib import asynccontextmanager, closing

import httpx
import pytest

import relf_agent as r

from .helpers import ScriptedProvider, tool_response
from .test_a2a_push import TARGET, _dispatch_until
from .test_a2a_v1 import message, rpc


@asynccontextmanager
async def _approval_host(tmp_path, authority, effects, *, composite=False):
    scope = r.Scope("push-events", uuid.uuid4().hex)
    tools = r.ToolRegistry()

    async def write(arguments, context):
        effects.append(context.effect_key)
        return {"value": arguments["value"]}

    tools.register(
        r.ToolSpec(
            "change",
            "Apply once",
            {"type": "object"},
            effect="idempotent_write",
            requires_approval=True,
        ),
        write,
    )

    if authority == "local":
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            scope=scope,
            tools=tools,
            providers={
                "default": ScriptedProvider([tool_response(), r.ModelResponse(output="done")])
            },
        )
        try:
            with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
                yield scope, engine, inbox
        finally:
            engine.close()
        return

    from temporalio.client import Client

    class Provider:
        identity = {"kind": "a2a-push-durable-events-test", "version": "1"}

        async def complete(self, messages, tools):
            return (
                r.ModelResponse(output="done")
                if any(item["role"] == "tool" for item in messages)
                else tool_response()
            )

    client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
    dsn = os.environ["RALF_TEST_POSTGRES_DSN"]
    async with (
        await r.PostgresInbox.connect(dsn, backend_id="push-events-inbox") as inbox,
        await r.PostgresEffectJournal.connect(dsn, backend_id="push-events-journal") as journal,
    ):
        await inbox.initialize()
        await journal.initialize()
        runtime = r.TemporalRuntime(providers={"default": Provider()}, tools=tools, journal=journal)
        engine = r.TemporalEngine(
            client,
            scope=scope,
            task_queue=scope.principal,
            release=runtime.orchestration_release if composite else runtime.manifest,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=scope.principal, runtime=runtime):
                yield scope, engine, inbox
        finally:
            await engine.aclose()


@pytest.mark.parametrize("authority", ["local", "temporal"])
def test_offline_approval_transitions_are_replayed_and_retry_keeps_same_delivery(
    tmp_path,
    authority,
):
    if authority == "temporal" and not all(
        os.environ.get(name) for name in ("RALF_TEST_TEMPORAL_ADDRESS", "RALF_TEST_POSTGRES_DSN")
    ):
        pytest.skip("requires real Temporal and PostgreSQL")

    async def run():
        attempts, effects = [], []
        lose_approval_reply = True
        path = tmp_path / "push.sqlite"

        async def receiver(request):
            nonlocal lose_approval_reply
            frame = json.loads(request.content)
            event = frame.get("statusUpdate", {}).get("metadata", {}).get("ralf", {})
            attempts.append((request.headers["idempotency-key"], request.content, frame))
            if event.get("eventKind") == "approval_requested" and lose_approval_reply:
                lose_approval_reply = False
                raise httpx.ReadTimeout("acknowledgement lost", request=request)
            return httpx.Response(204)

        async with _approval_host(tmp_path, authority, effects) as (scope, engine, inbox):

            async def authenticate(headers):
                return scope

            def open_dispatcher(mode):
                return r.A2APushNotifications(
                    path,
                    targets={scope: {TARGET: None}},
                    transport=httpx.MockTransport(receiver),
                    poll_interval=0.01,
                    delivery_mode=mode,
                )

            def application(push):
                return r.A2AApplication(
                    engine_for_scope=lambda _: engine,
                    spec=r.AgentSpec("approve", "Apply the change", ("change",)),
                    inbox=inbox,
                    authenticate=authenticate,
                    url="http://test/rpc",
                    enable_v1_jsonrpc=True,
                    task_push=push,
                    timeout=15,
                )

            async with open_dispatcher("transitions") as push:
                app = application(push)
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    params = message("order")
                    params["configuration"]["taskPushNotificationConfig"] = {"url": TARGET}
                    reply = (await rpc(http, "SendMessage", params)).json()
                    task_id = reply["result"]["task"]["id"]
                if authority == "local":
                    with engine.store.transaction():
                        for _ in range(70):
                            engine.store.emit(
                                task_id, "fixture_unprojected", {"internal": "private-fixture"}
                            )
                waiting = await engine.drive(task_id)
                assert waiting.state == "waiting_approval"
                (approval,) = waiting.pending
                controls = app._engine(scope)
                controls.require_run_control("approve")
                await controls.approve(
                    task_id,
                    approval["action_id"],
                    approval["digest"],
                    command_id="approve-original",
                )
                assert (await engine.drive(task_id)).state == "succeeded"
                assert not attempts
                with closing(sqlite3.connect(path)) as db:
                    assert db.execute("SELECT COUNT(*) FROM a2a_push WHERE done=0").fetchone() == (
                        0,
                    )

                async with asyncio.timeout(8):
                    while lose_approval_reply:  # noqa: ASYNC110 -- drive one durable push per pass
                        await push.dispatch_once(app)
                        await asyncio.sleep(0.02)

            previous = attempts[-1]
            async with open_dispatcher("snapshots") as push:
                app = application(push)
                await _dispatch_until(push, app)
                assert attempts[-1] == previous
                async with asyncio.timeout(8):
                    while "task" not in attempts[-1][2]:  # noqa: ASYNC110
                        await _dispatch_until(push, app)
                assert await push.dispatch_once(app) == 0

            assert all(b"private-fixture" not in raw for _, raw, _ in attempts)
            frames = [frame for _, _, frame in attempts]
            assert frames[-1]["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
            assert frames[-1]["task"]["id"] == task_id
            assert frames[-1]["task"]["artifacts"][0]["parts"] == [{"data": {"result": "done"}}]
            updates = [frame["statusUpdate"] for frame in frames[:-1]]
            facts = [item["metadata"]["ralf"] for item in updates]
            assert all(set(item) == {"eventSequence", "eventKind"} for item in facts)
            seq = [item["eventSequence"] for item in facts]
            assert seq == sorted(seq) and len(seq) == len(set(seq)) + 1
            delivered = [item["status"]["state"] for item in updates]
            assert delivered[0] == "TASK_STATE_SUBMITTED"
            blocked = delivered.index("TASK_STATE_INPUT_REQUIRED")
            assert "TASK_STATE_WORKING" in delivered[:blocked]
            assert "TASK_STATE_WORKING" in delivered[blocked + 1 :]
            names = [item["eventKind"] for item in facts]
            assert names.count("approval_requested") == 2 and "approval_applied" in names
            assert len(effects) == 1

            if authority == "temporal":
                history = await engine.client.get_workflow_handle(task_id).fetch_history()
                (tmp_path / "a2a-push-events-history.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=engine.client.namespace)

    asyncio.run(asyncio.wait_for(run(), 85))


def test_transition_page_rejects_a_gap_before_it_can_send_or_advance(tmp_path, monkeypatch):
    from .test_a2a_v1 import make_app

    async def run():
        attempted = []

        async def receiver(request):
            attempted.append(json.loads(request.content))
            return httpx.Response(204)

        path = tmp_path / "push.sqlite"
        async with r.A2APushNotifications(
            path,
            targets={r.Scope(): {TARGET: None}},
            transport=httpx.MockTransport(receiver),
            delivery_mode="transitions",
            poll_interval=0.01,
        ) as push:
            app, engine, inbox = make_app(tmp_path, enable_v1_jsonrpc=True, task_push=push)
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    params = message("order")
                    params["configuration"]["taskPushNotificationConfig"] = {"url": TARGET}
                    task = (await rpc(http, "SendMessage", params)).json()["result"]["task"]

                def gap(run_id, *, after=0, limit=1000):
                    return [r.RunEvent(run_id, after + 2, "approval_requested", {})]

                with monkeypatch.context() as patch:
                    patch.setattr(engine, "events", gap)
                    assert await push.dispatch_once(app) == 0
                with closing(sqlite3.connect(path)) as db:
                    assert db.execute(
                        "SELECT event_cursor,payload FROM a2a_push WHERE task=?", (task["id"],)
                    ).fetchone() == (0, None)
                assert not attempted
                await _dispatch_until(push, app)
                event = attempted[0]["statusUpdate"]
                assert event["status"]["state"] == "TASK_STATE_SUBMITTED"
                assert event["metadata"]["ralf"]["eventSequence"] == 1
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())


def test_legacy_snapshot_store_migrates_without_switching_existing_subscriptions(tmp_path):
    from .test_a2a_v1 import make_app

    async def run():
        attempts = []
        path = tmp_path / "push.sqlite"

        async def receiver(request):
            attempts.append((request.headers["idempotency-key"], request.content))
            if len(attempts) == 1:
                raise httpx.ReadTimeout("old snapshot sent but not confirmed", request=request)
            return httpx.Response(204)

        def store(mode):
            return r.A2APushNotifications(
                path,
                targets={r.Scope(): {TARGET: None}},
                transport=httpx.MockTransport(receiver),
                delivery_mode=mode,
                poll_interval=0.01,
            )

        async with store("snapshots") as push:
            app, engine, inbox = make_app(tmp_path, enable_v1_jsonrpc=True, task_push=push)
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    params = message("order")
                    params["configuration"]["taskPushNotificationConfig"] = {"url": TARGET}
                    assert "result" in (await rpc(http, "SendMessage", params)).json()
                    assert await push.dispatch_once(app) == 0
            finally:
                engine.close()
                inbox.close()

        # Keep the original .76 column layout and its unconfirmed snapshot.
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("""
                ALTER TABLE a2a_push RENAME TO fixture_current;
                CREATE TABLE a2a_push (
                  scope TEXT NOT NULL, task TEXT NOT NULL, id TEXT NOT NULL,
                  identity TEXT NOT NULL, url TEXT NOT NULL, token TEXT, bearer INTEGER NOT NULL,
                  next_at REAL NOT NULL DEFAULT 0, acknowledged INTEGER NOT NULL DEFAULT -1,
                  payload TEXT, pending_revision INTEGER, terminal INTEGER NOT NULL DEFAULT 0,
                  attempts INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0,
                  deleted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(scope,task,id)
                );
                INSERT INTO a2a_push SELECT scope,task,id,identity,url,token,bearer,next_at,
                    acknowledged,payload,pending_revision,terminal,attempts,done,deleted
                    FROM fixture_current;
                DROP TABLE fixture_current;
            """)

        async with store("transitions") as push:
            app, engine, inbox = make_app(tmp_path, enable_v1_jsonrpc=True, task_push=push)
            try:
                await _dispatch_until(push, app)
                assert len(attempts) == 2 and attempts[0] == attempts[1]
                assert "task" in json.loads(attempts[1][1])
                with closing(sqlite3.connect(path)) as db:
                    assert db.execute("SELECT event_cursor FROM a2a_push").fetchone() == (None,)
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())


def test_transition_registration_requires_original_event_reader_before_submit(
    tmp_path, monkeypatch
):
    from .test_a2a_v1 import make_app

    async def run():
        async with r.A2APushNotifications(
            tmp_path / "push.sqlite",
            targets={r.Scope(): {TARGET: None}},
            delivery_mode="transitions",
        ) as push:
            app, engine, inbox = make_app(tmp_path, enable_v1_jsonrpc=True, task_push=push)
            try:
                monkeypatch.setattr(engine, "events", None)
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    request = message("order")
                    request["configuration"]["taskPushNotificationConfig"] = {"url": TARGET}
                    error = (await rpc(http, "SendMessage", request)).json()["error"]
                    assert error["code"] == -32602
                    assert inbox.pending(engine.scope) == []
                    assert engine.providers["default"].calls == 0
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())
