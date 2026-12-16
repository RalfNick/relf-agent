"""Test A2A JSON-RPC streaming over the original durable Task."""

import asyncio
import json
from contextlib import aclosing

import httpx
import pytest

from relf_agent import ModelResponse
from relf_agent.a2a import A2AClient, A2AError, A2ARemoteError

from .test_a2a import make_app
from .test_a2a_scope_isolation import SCOPES, hosted
from .test_a2a_stream_client import Frames

HEADERS = {"authorization": "Bearer trusted"}
URL = "http://test/rpc"


def message(command="order"):
    return {
        "message": {
            "kind": "message",
            "role": "user",
            "messageId": command,
            "parts": [{"kind": "text", "text": "check the order"}],
        }
    }


def rpc(method, params):
    return {"jsonrpc": "2.0", "id": "original", "method": method, "params": params}


def assert_optional_progress(updates, task_id):
    # Polling can observe the running Task before its result is available.
    assert len(updates) <= 1
    for update in updates:
        assert update["kind"] == "status-update" and update["taskId"] == task_id
        assert update["status"]["state"] == "working" and update["final"] is False


@pytest.mark.parametrize("blocking", [False, True])
def test_standard_message_stream_and_resubscribe_share_the_original_run(tmp_path, blocking):
    async def scenario():
        drives = set()

        async def wakeup(scope, run_id):
            async def finish():
                await asyncio.sleep(0.02)
                await engine.drive(run_id)

            drives.add(asyncio.create_task(finish()))

        app, engine, inbox = make_app(
            tmp_path,
            [ModelResponse(output={"approved": True})],
            wakeup=wakeup,
            enable_task_streaming=True,
        )
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                client = A2AClient(URL, client=http, headers=HEADERS)
                assert (await client.discover())["capabilities"]["streaming"] is True
                params = {**message(), "configuration": {"blocking": blocking}}
                result = await http.post(
                    URL,
                    json=rpc("message/stream", params),
                    headers=HEADERS,
                )
                assert result.headers["content-type"].split(";")[0] == "text/event-stream"
                envelopes = [
                    json.loads(line[6:])
                    for line in result.text.splitlines()
                    if line.startswith("data: ")
                ]
                assert {item["id"] for item in envelopes} == {"original"}
                first, *updates, artifact, last = [item["result"] for item in envelopes]
                assert first["kind"] == "task" and first["status"]["state"] == "submitted"
                ident = first["id"]
                assert_optional_progress(updates, ident)
                assert artifact["kind"] == "artifact-update" and artifact["taskId"] == ident
                assert artifact["artifact"]["parts"][0]["data"] == {"result": {"approved": True}}
                assert last["kind"] == "status-update" and last["taskId"] == ident
                assert last["final"] is True and last["status"]["state"] == "completed"
                repeated = await http.post(
                    URL,
                    json=rpc("message/send", params),
                    headers=HEADERS,
                )
                if blocking:
                    assert repeated.json()["error"]["code"] == -32004
                else:
                    assert repeated.json()["result"]["id"] == ident
                async with aclosing(client.resubscribe_task(ident)) as stream:
                    reopened = [event async for event in stream]
                assert reopened == [await client.get_task(ident)]
                assert engine.providers["default"].calls == 1
                await client.aclose()
        finally:
            await asyncio.gather(*drives)
            engine.close()
            inbox.close()

    asyncio.run(scenario())


def test_paused_task_stream_and_scope_boundary(tmp_path):
    async def scenario():
        from relf_agent.service_audit import ServiceAudit

        audit = ServiceAudit()
        with hosted(tmp_path, audit=audit, enable_task_streaming=True) as (app, engine_for_scope):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                alice = A2AClient(URL, client=http, headers={"authorization": "Bearer alice"})
                original = await alice.send_message("order", {"order": "private"})
                run_id = original["id"]
                assert (
                    await engine_for_scope(SCOPES["alice"]).drive(run_id)
                ).state == "waiting_approval"
                async with aclosing(alice.resubscribe_task(run_id)) as stream:
                    (paused,) = [item async for item in stream]
                assert paused["status"]["state"] == "input-required"
                assert paused["metadata"]["ralf"]["pending"]
                denied = await http.post(
                    URL,
                    json=rpc("tasks/resubscribe", {"id": run_id}),
                    headers={"authorization": "Bearer bob"},
                )
                assert denied.status_code == 401 and denied.json() == {"error": "unauthorized"}
                assert (await alice.get_task(run_id)) == paused
                await alice.aclose()
        records = [item for item in audit.sink.records if item.operation == "tasks/resubscribe"]
        assert [item.outcome for item in records] == ["rpc_ok", "unauthorized"]
        assert all(item.task_ref and item.task_ref != run_id for item in records)

    asyncio.run(scenario())


@pytest.mark.parametrize("mismatch", ["task", "context", "request"])
def test_stream_client_refuses_foreign_update_and_closes_transport(mismatch):
    async def scenario():
        initial = {"kind": "task", "id": "r", "contextId": "c", "status": {"state": "working"}}
        update = {
            "kind": "status-update",
            "taskId": "r",
            "contextId": "c",
            "final": True,
            "status": {"state": "completed"},
        }
        if mismatch == "task":
            update["taskId"] = "foreign"
        if mismatch == "context":
            update["contextId"] = "foreign"

        async def reply(request):
            request_id = json.loads(request.content)["id"]
            return httpx.Response(
                200, headers={"content-type": "text/event-stream"}, stream=make_frames(request_id)
            )

        def make_frames(request_id):
            first = {"jsonrpc": "2.0", "id": request_id, "result": initial}
            second = {
                "jsonrpc": "2.0",
                "id": request_id + int(mismatch == "request"),
                "result": update,
            }
            body = (
                ": heartbeat\r\n\r\ndata: "
                + json.dumps(first)
                + "\r\n\r\ndata: "
                + json.dumps(second)
                + "\r\n\r\n"
            ).encode()
            if mismatch == "request":
                body = b"\xef\xbb\xbf" + body.replace(b"\r\n", b"\r")
            transport = Frames(bytes([byte]) for byte in body)
            streams.append(transport)
            return transport

        streams = []
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http:
            client = A2AClient(URL, client=http)
            async with aclosing(client.resubscribe_task("r")) as stream:
                assert await anext(stream) == initial
                with pytest.raises(A2AError, match="(identity|request)"):
                    await anext(stream)
            assert streams[0].closes == 1
            await client.aclose()

    asyncio.run(scenario())


def test_disconnect_detaches_stream_and_original_submission_can_finish(tmp_path):
    async def scenario():
        app, engine, inbox = make_app(
            tmp_path, [ModelResponse(output="done")], enable_task_streaming=True, timeout=3
        )
        messages = asyncio.Queue()
        await messages.put(
            {"type": "http.request", "body": json.dumps(rpc("message/stream", message())).encode()}
        )
        events = []

        async def send(event):
            events.append(event)
            if event["type"] == "http.response.body":
                await messages.put({"type": "http.disconnect"})

        try:
            await asyncio.wait_for(
                app(
                    {
                        "type": "http",
                        "path": "/rpc",
                        "method": "POST",
                        "headers": [(b"authorization", b"Bearer trusted")],
                    },
                    messages.get,
                    send,
                ),
                1,
            )
            first = json.loads(events[1]["body"].decode()[6:])["result"]
            run_id = first["id"]
            assert engine.status(run_id).state == "queued"
            assert (await engine.drive(run_id)).result == "done"
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                client = A2AClient(URL, client=http, headers=HEADERS)
                async with aclosing(client.resubscribe_task(run_id)) as stream:
                    (task,) = [event async for event in stream]
                assert task["id"] == run_id and task["status"]["state"] == "completed"
                assert (await client.get_by_message("order"))["id"] == run_id
                await client.aclose()
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())


def test_stream_errors_are_scoped_and_overt_truncation_is_retryable(tmp_path):
    async def scenario():
        app, engine, inbox = make_app(tmp_path, enable_task_streaming=True, timeout=0.08)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                denied = await http.post(URL, json=rpc("message/stream", message()))
                assert denied.status_code == 401
                missing_task = await http.post(
                    URL, json=rpc("tasks/resubscribe", {"id": "unknown"}), headers=HEADERS
                )
                assert missing_task.headers["content-type"].split(";")[0] == "text/event-stream"
                assert missing_task.headers["cache-control"] == "no-store"
                assert missing_task.text.endswith("\n\n")
                assert json.loads(missing_task.text.removeprefix("data: ")) == {
                    "jsonrpc": "2.0",
                    "id": "original",
                    "error": {"code": -32001, "message": "Task not found"},
                }
                client = A2AClient(URL, client=http, headers=HEADERS)
                async with aclosing(client.resubscribe_task("unknown")) as stream:
                    with pytest.raises(A2ARemoteError) as missing:
                        await anext(stream)
                assert missing.value.rpc_code == -32001
                async with aclosing(client.stream_message("retry", "hello")) as stream:
                    first = await anext(stream)
                    assert first["status"]["state"] == "submitted"
                    with pytest.raises(A2AError, match="before a final status"):
                        await anext(stream)
                assert (await client.get_by_message("retry"))["id"] == first["id"]
                assert engine.status(first["id"]).state == "queued"
                await client.aclose()
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())


def test_response_budget_truncates_stream_without_claiming_final_state(tmp_path):
    async def scenario():
        from relf_agent.service_audit import ServiceAudit

        drives = set()

        async def wakeup(scope, run_id):
            async def finish():
                await asyncio.sleep(0.02)
                await engine.drive(run_id)

            drives.add(asyncio.create_task(finish()))

        audit = ServiceAudit()
        app, engine, inbox = make_app(
            tmp_path,
            [ModelResponse(output="x" * 3000)],
            wakeup=wakeup,
            enable_task_streaming=True,
            max_response_bytes=1024,
            audit=audit,
        )
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                async with aclosing(A2AClient(URL, client=http, headers=HEADERS)) as client:
                    async with aclosing(client.stream_message("large", "hello")) as stream:
                        accepted = await anext(stream)
                        assert (
                            accepted["kind"] == "task"
                            and accepted["status"]["state"] == "submitted"
                        )
                        updates = []
                        with pytest.raises(A2AError, match="before a final status"):
                            async for update in stream:
                                updates.append(update)
                        assert_optional_progress(updates, accepted["id"])
                (record,) = audit.sink.records
                assert record.operation == "message/stream" and record.outcome == "rpc_error"
                assert engine.status(accepted["id"]).state == "succeeded"
                assert engine.providers["default"].calls == 1
        finally:
            await asyncio.gather(*drives)
            engine.close()
            inbox.close()

    asyncio.run(scenario())
