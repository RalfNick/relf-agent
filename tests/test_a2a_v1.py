"""Exercise native A2A negotiation and admission using the shared HTTP endpoint."""

import asyncio
import json

import httpx

from relf_agent import ModelResponse
from relf_agent.a2a import A2AClient

from .test_a2a import make_app

URL = "http://test/rpc"
AUTH = {"Authorization": "Bearer trusted"}


async def rpc(http, method, params, *, version="1.0", headers=AUTH):
    return await http.post(
        URL,
        headers={**headers, "A2A-Version": version},
        json={"jsonrpc": "2.0", "id": "request", "method": method, "params": params},
    )


def message(value, *, immediate=True):
    return {
        "message": {
            "messageId": "original",
            "role": "ROLE_USER",
            "parts": [{"data": {"input": value}}],
        },
        "configuration": {"returnImmediately": immediate},
    }


def test_native_and_legacy_admission_share_the_receipt_and_task(tmp_path):
    async def scenario():
        app, engine, inbox = make_app(
            tmp_path, [ModelResponse(output={"confirmed": True})], enable_v1_jsonrpc=True
        )
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                native = await rpc(http, "SendMessage", message("order"), version="1.0.0")
                task = native.json()["result"]["task"]
                run_id = task["id"]
                assert task["status"] == {"state": "TASK_STATE_SUBMITTED"}
                client = A2AClient(URL, client=http, headers=AUTH)
                try:
                    legacy = await client.send_message("original", "order")
                    assert legacy["id"] == run_id
                    assert (await client.get_by_message("original"))["id"] == run_id
                    assert (await engine.drive(run_id)).state == "succeeded"
                    terminal = await rpc(http, "SendMessage", message("order", immediate=False))
                    result = terminal.json()["result"]["task"]
                    assert result["id"] == run_id
                    assert result["status"] == {"state": "TASK_STATE_COMPLETED"}
                    assert result["artifacts"][0]["parts"] == [
                        {"data": {"result": {"confirmed": True}}}
                    ]
                    assert engine.providers["default"].calls == 1
                    conflicting = await rpc(http, "SendMessage", message("different"))
                    assert conflicting.json()["error"]["code"] == -32602
                finally:
                    await client.aclose()
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())


def test_native_version_and_unsupported_requests_stop_before_admission(tmp_path):
    async def scenario():
        app, engine, inbox = make_app(tmp_path, enable_v1_jsonrpc=True)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                card_url = "http://test/.well-known/agent-card.json"
                legacy = (await http.get(card_url)).json()
                assert legacy["protocolVersion"] == "0.3.0"
                assert "supportedInterfaces" not in legacy
                native = (await http.get(card_url, headers={"A2A-Version": "1.0"})).json()
                assert [i["protocolVersion"] for i in native["supportedInterfaces"]] == [
                    "1.0",
                    "0.3",
                ]
                assert native["capabilities"]["streaming"] is False
                assert "protocolVersion" not in native
                cases = [
                    ("SendMessage", message("order"), "9.0", -32009),
                    ("message/send", message("order"), "1.0", -32601),
                    ("SendMessage", {**message("order"), "tenant": "other"}, "1.0", -32602),
                    ("ListTasks", {}, "1.0", -32004),
                    ("GetExtendedAgentCard", {}, "1.0", -32004),
                    ("CreateTaskPushNotificationConfig", {}, "1.0", -32003),
                ]
                for method, params, version, code in cases:
                    error = await rpc(http, method, params, version=version)
                    assert error.json()["id"] == "request"
                    assert error.json()["error"]["code"] == code
                stream = await rpc(http, "SendStreamingMessage", message("order"))
                assert stream.headers["content-type"].startswith("text/event-stream")
                assert json.loads(stream.text.removeprefix("data: "))["error"]["code"] == -32004
                denied = await rpc(http, "SendMessage", message("order"), headers={})
                assert denied.status_code == 401
                assert inbox.result(engine.scope, "original") is None
                assert inbox.pending(engine.scope) == []
                assert engine.providers["default"].calls == 0
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())
