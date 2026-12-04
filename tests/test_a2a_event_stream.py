"""HTTP observers resume the original Run without controlling execution."""

import asyncio
import json
from dataclasses import asdict

import httpx
import pytest

from relf_agent import AgentSpec, EventCursor, ModelResponse, Scope, ServiceAudit
from relf_agent.a2a import A2AApplication
from relf_agent.errors import ValidationError

from .test_a2a import make_app

AUTH = {"Authorization": "Bearer trusted"}
PATH = "/rpc/events"
EXTENSION = "urn:relf:a2a:run-event-stream:v1"


def decode_events(body):
    rows = []
    for frame in body.split("\n\n"):
        if frame:
            token, event, data = frame.split("\n")
            assert event == "event: ralf.run"
            row = json.loads(data.removeprefix("data: "))
            assert token == "id: " + row["cursor_token"]
            rows.append(row)
    return rows


def application(original, engine, inbox, **options):
    return A2AApplication(
        engine_for_scope=lambda scope: engine,
        spec=AgentSpec("agent", "Answer"),
        inbox=inbox,
        authenticate=original._authenticate,
        url="http://test/rpc",
        **options,
    )


def test_stream_is_opt_in_and_rejects_nonboolean_selection(tmp_path):
    async def check():
        app, engine, inbox = make_app(tmp_path)
        try:
            assert EXTENSION not in str(app.agent_card())
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as http:
                assert (await http.get(PATH, params={"id": "run"}, headers=AUTH)).status_code == 404
            with pytest.raises(ValidationError, match="stream"):
                application(app, engine, inbox, enable_run_event_stream=1)
        finally:
            inbox.close()
            engine.close()

    asyncio.run(check())


def test_stream_resumes_original_rows_and_audit_contains_no_cursor_or_payload(tmp_path):
    async def check():
        legacy, engine, inbox = make_app(tmp_path, [ModelResponse(output="result-secret")])
        audit = ServiceAudit()
        app = application(legacy, engine, inbox, enable_run_event_stream=True, audit=audit)
        try:
            card = app.agent_card()["capabilities"]
            assert card["streaming"] is False
            assert [x for x in card["extensions"] if x["uri"] == EXTENSION][0]["params"] == {
                "path": PATH
            }
            handle = engine.submit(AgentSpec("agent", "Answer"), "query-secret", command_id="first")
            assert (await engine.drive(handle.run_id)).state == "succeeded"
            expected = engine.events(handle.run_id)
            params = {"id": handle.run_id}
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as http:
                first = await http.get(PATH, params=params, headers=AUTH)
                assert first.status_code == 200
                assert first.headers["content-type"] == "text/event-stream; charset=utf-8"
                assert first.headers["cache-control"] == "no-store"
                rows = decode_events(first.text)
                assert [row["event"] for row in rows] == [asdict(row) for row in expected]
                cursor = rows[1]["cursor_token"]
                repeat = await http.get(
                    PATH, params=params, headers={**AUTH, "Last-Event-ID": cursor}
                )
                assert decode_events(repeat.text) == rows[2:]
                tail = await http.get(
                    PATH, params=params, headers={**AUTH, "Last-Event-ID": rows[-1]["cursor_token"]}
                )
                assert tail.status_code == 200 and tail.content == b""
                other_run = EventCursor(engine.scope, "other-run").token
                other_scope = EventCursor(Scope("foreign", "principal"), handle.run_id).token
                for invalid in (other_run, other_scope):
                    denied = await http.get(
                        PATH, params=params, headers={**AUTH, "Last-Event-ID": invalid}
                    )
                    assert denied.status_code == 401 and denied.json() == {"error": "unauthorized"}
                assert (await http.get(PATH, params=params)).status_code == 401
                assert (
                    await http.get(PATH, params={"id": "unknown"}, headers=AUTH)
                ).status_code == 404
                for query, headers in [
                    ([], AUTH),
                    ([("id", handle.run_id), ("id", "duplicate")], AUTH),
                    (params, {**AUTH, "Last-Event-ID": ""}),
                    (params, [*AUTH.items(), ("Last-Event-ID", cursor), ("Last-Event-ID", cursor)]),
                ]:
                    assert (await http.get(PATH, params=query, headers=headers)).status_code == 400
            records = [asdict(row) for row in audit.sink.records]
            assert {row["operation"] for row in records} == {"tasks/streamEvents"}
            assert records[0]["task_ref"] == records[1]["task_ref"]
            serialized = json.dumps(records)
            for private in ("query-secret", "result-secret", "trusted", handle.run_id, cursor):
                assert private not in serialized
        finally:
            inbox.close()
            engine.close()

    asyncio.run(check())


def test_http_stream_byte_cap_never_skips_an_oversized_durable_event(tmp_path):
    async def check():
        orig, engine, inbox = make_app(tmp_path, [ModelResponse(output="done")])
        app = application(
            orig, engine, inbox, enable_run_event_stream=True, max_response_bytes=1024
        )
        try:
            handle = engine.submit(AgentSpec("agent", "Answer"), "q", command_id="first")
            assert (await engine.drive(handle.run_id)).state == "succeeded"
            with engine.store.transaction():
                engine.store.emit(handle.run_id, "fixture", {"data": "large-" + "x" * 3500})
            last = 0
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as http:
                for _ in range(len(engine.events(handle.run_id))):
                    response = await http.get(
                        PATH,
                        params={"id": handle.run_id},
                        headers={
                            **AUTH,
                            "Last-Event-ID": EventCursor(engine.scope, handle.run_id, last).token,
                        },
                    )
                    assert response.status_code == 200 and len(response.content) <= 1024
                    prefix, marker, error = response.text.partition("event: ralf.error\n")
                    for row in decode_events(prefix):
                        last += 1
                        assert row["event"]["seq"] == last
                    if marker:
                        assert last > 0 and "large-" not in response.text
                        assert error == 'data: {"code":"event_too_large"}\n\n'
                        break
                else:
                    pytest.fail("An oversized event was skipped or closed without diagnostics")
        finally:
            inbox.close()
            engine.close()

    asyncio.run(check())


def test_idle_stream_times_out_without_driving_or_cancelling_the_queued_run(tmp_path):
    async def check():
        original, engine, inbox = make_app(tmp_path)
        audit = ServiceAudit()
        app = application(
            original, engine, inbox, enable_run_event_stream=True, timeout=0.1, audit=audit
        )
        try:
            handle = engine.submit(AgentSpec("agent", "Answer"), "q", command_id="first")
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as http:
                async with asyncio.timeout(3):
                    observed = await http.get(PATH, params={"id": handle.run_id}, headers=AUTH)
            assert observed.status_code == 200 and decode_events(observed.text)
            assert audit.sink.records[-1].outcome == "timeout"
            assert engine.status(handle.run_id).state == "queued"
            assert engine.providers["default"].calls == 0
            assert asyncio.all_tasks() == {asyncio.current_task()}
        finally:
            inbox.close()
            engine.close()

    asyncio.run(check())


def test_transport_disconnect_joins_an_inflight_async_event_read(tmp_path):
    async def check():
        original, engine, inbox = make_app(tmp_path)
        audit = ServiceAudit()
        messages = asyncio.Queue()
        reading, stopped = asyncio.Event(), asyncio.Event()
        sent = []

        class ReadOnly:
            scope = engine.scope

            async def status(self, run_id):
                return engine.status(run_id)

            async def events(self, run_id, *, after=0, limit=1000):
                reading.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    stopped.set()

            async def submit(self, *args, **options):
                pytest.fail("An observer cannot submit")

            async def cancel(self, *args, **options):
                pytest.fail("An observer cannot cancel")

        async def send(message):
            sent.append(message)

        try:
            run = engine.submit(AgentSpec("agent", "Answer"), "q", command_id="original")
            authority = ReadOnly()
            app = application(original, authority, inbox, enable_run_event_stream=True, audit=audit)
            request = {
                "type": "http",
                "method": "GET",
                "path": PATH,
                "headers": [(b"authorization", b"Bearer trusted")],
                "query_string": ("id=" + run.run_id).encode(),
            }
            messages.put_nowait({"type": "http.request", "body": b""})
            async with asyncio.TaskGroup() as pending:
                server = pending.create_task(app(request, messages.get, send))
                try:
                    async with asyncio.timeout(3):
                        await reading.wait()
                finally:
                    messages.put_nowait({"type": "http.disconnect"})
                async with asyncio.timeout(3):
                    await server
            assert stopped.is_set() and len(sent) == 1 and sent[0]["status"] == 200
            assert audit.sink.records[-1].outcome == "disconnected"
            assert asyncio.all_tasks() == {asyncio.current_task()}
        finally:
            inbox.close()
            engine.close()

    asyncio.run(check())
