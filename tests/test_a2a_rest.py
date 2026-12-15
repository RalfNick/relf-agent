"""A2A HTTP+JSON uses the original authenticated Tasks and Inbox."""

import asyncio
import json

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_a2a import make_app
from .test_a2a_v1 import AUTH, message, rpc

BASE = "http://test/agents/orders"
HEADERS = {**AUTH, "A2A-Version": "1.0"}


def test_rest_url_does_not_claim_another_origin_or_the_rpc_route(tmp_path):
    from relf_agent.handoff import SQLiteInbox

    async def authenticate(headers):
        return r.Scope()

    with SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
        for url in ("https://untrusted.test", "http://test/%2e", "http://test/tasks/..", BASE):
            with pytest.raises(ValidationError, match="REST"):
                r.A2AApplication(
                    engine_for_scope=lambda scope: None,
                    authenticate=authenticate,
                    spec=r.AgentSpec("agent", "Answer"),
                    inbox=inbox,
                    url=BASE + "/message:send",
                    rest_url=url,
                )


def test_rest_discovery_admission_and_paging_use_the_same_task(tmp_path):
    async def run():
        app, engine, inbox = make_app(
            tmp_path,
            [r.ModelResponse(output={"receipt": 7})],
            rest_url=BASE,
            enable_v1_jsonrpc=True,
            enable_task_listing=True,
        )
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                card = await http.get("http://test/.well-known/agent-card.json", headers=HEADERS)
                assert {
                    "url": BASE,
                    "protocolBinding": "HTTP+JSON",
                    "protocolVersion": "1.0",
                } in card.json()["supportedInterfaces"]
                legacy = await http.get("http://test/.well-known/agent-card.json")
                assert legacy.json()["protocolVersion"] == "0.3.0"
                accepted = await http.post(
                    BASE + "/message:send", json=message("an order"), headers=HEADERS
                )
                assert accepted.status_code == 200
                assert accepted.headers["content-type"] == "application/a2a+json"
                task = accepted.json()["task"]
                task_id = task["id"]
                duplicate = await rpc(http, "SendMessage", message("an order"))
                assert duplicate.json()["result"]["task"] == task
                assert (await engine.drive(task_id)).state == "succeeded"
                fetched = await http.get(BASE + "/tasks/" + task_id, headers=HEADERS)
                assert fetched.json()["artifacts"][0]["parts"] == [
                    {"data": {"result": {"receipt": 7}}}
                ]
                listed = await http.get(
                    BASE + "/tasks",
                    headers=HEADERS,
                    params={
                        "pageSize": "1",
                        "includeArtifacts": "true",
                        "status": "TASK_STATE_COMPLETED",
                    },
                )
                assert listed.json()["tasks"][0]["id"] == task_id
                assert listed.json()["tasks"][0]["artifacts"] == fetched.json()["artifacts"]
                assert listed.json()["totalSize"] == 1
                assert engine.providers["default"].calls == 1
        finally:
            engine.close()
            inbox.close()

    asyncio.run(run())


def _reason(response):
    (detail,) = response.json()["error"]["details"]
    assert detail["@type"] == "type.googleapis.com/google.rpc.ErrorInfo"
    assert detail["domain"] == "a2a-protocol.org"
    return detail["reason"]


def test_rest_versions_types_and_auth_fail_before_admission(tmp_path):
    async def run():
        app, engine, inbox = make_app(tmp_path, rest_url=BASE, enable_task_listing=True)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                missing = await http.get(BASE + "/tasks/unknown", headers=HEADERS)
                assert missing.status_code == 404 and _reason(missing) == "TASK_NOT_FOUND"
                denied = await http.post(
                    BASE + "/message:send", json=message("private"), headers={"A2A-Version": "1.0"}
                )
                assert denied.status_code == 401 and "private-credential-secret" not in denied.text
                old = await http.post(BASE + "/message:send", json=message("private"), headers=AUTH)
                assert old.status_code == 400 and _reason(old) == "VERSION_NOT_SUPPORTED"
                for path in ("?pageSize=1&pageSize=2", "?includeArtifacts=True", "?tenant=other"):
                    malformed = await http.get(BASE + "/tasks" + path, headers=HEADERS)
                    assert malformed.status_code == 400
                wrong_target = await http.post(
                    BASE + "/tasks/original:cancel", json={"id": "wrong"}, headers=HEADERS
                )
                assert wrong_target.status_code == 400
                unsupported = await http.post(
                    BASE + "/message:stream", json=message("private"), headers=HEADERS
                )
                assert (
                    unsupported.status_code == 400
                    and _reason(unsupported) == "UNSUPPORTED_OPERATION"
                )
                assert inbox.pending(engine.scope) == []
        finally:
            engine.close()
            inbox.close()

    asyncio.run(run())


def test_rest_sse_has_native_frames_and_cancel_reuses_jsonrpc_receipt(tmp_path):
    async def run():
        tasks = set()
        engine = None
        observation_started = asyncio.Event()

        async def drive(run_id):
            await observation_started.wait()
            await engine.drive(run_id)

        async def wakeup(scope, run_id):
            task = asyncio.create_task(drive(run_id))
            tasks.add(task)

        app, engine, inbox = make_app(
            tmp_path,
            [r.ModelResponse(output="done")],
            rest_url=BASE,
            enable_v1_jsonrpc=True,
            enable_task_streaming=True,
            wakeup=wakeup,
        )

        async def hosted(scope, receive, send):
            async def consume(event):
                await send(event)
                if event.get("more_body"):
                    observation_started.set()

            await app(scope, receive, consume)

        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=hosted)) as http:
                exposed = await http.post(
                    BASE + "/message:stream", json=message("order"), headers=HEADERS
                )
                assert exposed.headers["content-type"].startswith("text/event-stream")
                frames = [
                    json.loads(line.removeprefix("data: "))
                    for line in exposed.text.splitlines()
                    if line.startswith("data: ")
                ]
                task_id = frames[0]["task"]["id"]
                assert all("jsonrpc" not in frame for frame in frames)
                assert frames[-1]["statusUpdate"]["status"]["state"] == "TASK_STATE_COMPLETED"
                forbidden = await http.post(BASE + f"/tasks/{task_id}:subscribe", headers=HEADERS)
                assert (
                    forbidden.status_code == 400 and _reason(forbidden) == "UNSUPPORTED_OPERATION"
                )
                pending = engine.submit(
                    r.AgentSpec("agent", "Answer"), "cancel", command_id="cancel"
                )
                target = pending.run_id
                ended = await http.post(
                    BASE + f"/tasks/{target}:cancel", json={"id": target}, headers=HEADERS
                )
                assert ended.json()["status"]["state"] == "TASK_STATE_CANCELED"
                native_repeat = await rpc(http, "CancelTask", {"id": target})
                assert native_repeat.json()["result"] == ended.json()
        finally:
            observation_started.set()
            await asyncio.gather(*tasks, return_exceptions=True)
            engine.close()
            inbox.close()

    asyncio.run(asyncio.wait_for(run(), 15))
