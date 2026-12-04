"""The built-in client selects native A2A and keeps the original Task identities."""

import asyncio
from contextlib import aclosing

import httpx
import pytest

from relf_agent import A2AClient, ModelResponse
from relf_agent.a2a import A2AError, A2ARemoteError
from relf_agent.handoff import SQLiteInbox

from .helpers import ScriptedProvider
from .test_a2a_native_input import host
from .test_a2a_v1 import AUTH, URL
from .test_local_user_input import make, question


def test_native_client_reopens_task_and_answers_with_the_original_message_ids(tmp_path):
    async def scenario():
        provider = ScriptedProvider([question("Which region?"), ModelResponse(output="accepted")])
        runs = tmp_path / "runs"
        mail = tmp_path / "inbox"

        with make(runs, provider) as engine, SQLiteInbox(mail) as inbox:
            async with (
                httpx.AsyncClient(transport=httpx.ASGITransport(app=host(engine, inbox))) as http,
                aclosing(
                    A2AClient(URL, client=http, headers=AUTH, protocol_version="1.0")
                ) as client,
            ):
                card = await client.discover()
                assert card["supportedInterfaces"][0]["protocolVersion"] == "1.0"
                task = await client.send_message("start", "diagnose", history_length=4)
                run = task["id"]
                assert task["kind"] == "task"
                assert task["status"]["state"] == "submitted"
                assert task["history"][0]["messageId"] == "start"
                assert (await engine.drive(run)).state == "waiting_input"

        with make(runs, provider) as engine, SQLiteInbox(mail) as inbox:
            async with (
                httpx.AsyncClient(transport=httpx.ASGITransport(app=host(engine, inbox))) as http,
                aclosing(
                    A2AClient(URL, client=http, headers=AUTH, protocol_version="1.0")
                ) as client,
            ):
                observed = await client.get_task(run, history_length=2)
                assert observed["status"]["message"]["parts"] == [
                    {"kind": "text", "text": "Which region?"}
                ]
                assert observed["history"][-1] == observed["status"]["message"]
                received = await client.send_message("eu-1", "eu", task_id=run)
                assert received["id"] == run
                assert (await engine.drive(run)).result == "accepted"
                duplicate = await client.send_message("eu-1", "eu", task_id=run, history_length=2)
                assert duplicate["history"][0]["messageId"] == "eu-1"
                page = await client.list_tasks(status="completed", page_size=1, history_length=2)
                assert page["tasks"][0]["id"] == run
                assert page["tasks"][0]["history"] == duplicate["history"]
                assert "artifacts" not in page["tasks"][0]
                legacy_receipt = await client.get_by_message("start")
                assert legacy_receipt["id"] == run

    asyncio.run(scenario())


def test_native_client_never_retries_submission_with_another_version():
    async def scenario():
        calls = []

        async def reject(request):
            import json

            body = json.loads(request.content)
            calls.append((request.headers["A2A-Version"], body["method"]))
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "error": {"code": -32009, "message": "version"},
                },
            )

        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(reject)) as http,
            aclosing(A2AClient(URL, client=http, headers=AUTH, protocol_version="1.0")) as client,
        ):
            with pytest.raises(A2ARemoteError) as caught:
                await client.send_message("possibly-accepted", "body")
            assert caught.value.rpc_code == -32009
            assert calls == [("1.0", "SendMessage")]

    asyncio.run(scenario())


def test_native_client_refuses_different_returned_task():
    async def scenario():
        async def wrong(request):
            import json

            body = json.loads(request.content)
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {
                        "task": {
                            "id": "other-task",
                            "contextId": "other-context",
                            "status": {"state": "TASK_STATE_WORKING"},
                        }
                    },
                },
            )

        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(wrong)) as http,
            aclosing(A2AClient(URL, client=http, headers=AUTH, protocol_version="1.0")) as client,
        ):
            with pytest.raises(A2AError, match="different Task identity"):
                await client.send_message("original-reply", "eu", task_id="original-task")

    asyncio.run(scenario())


def test_native_discovery_pins_the_endpoint_even_when_other_versions_are_advertised():
    async def scenario():
        interfaces = [
            {"url": URL, "protocolBinding": "JSONRPC", "protocolVersion": "2.0"},
            {"url": URL, "protocolBinding": "JSONRPC", "protocolVersion": "1.0"},
        ]

        async def discover(request):
            assert request.headers["A2A-Version"] == "1.0"
            return httpx.Response(
                200,
                json={
                    "name": "Peer",
                    "description": "Peer",
                    "version": "1",
                    "supportedInterfaces": interfaces,
                    "skills": [],
                    "capabilities": {},
                },
            )

        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(discover)) as http,
            aclosing(A2AClient(URL, client=http, headers=AUTH, protocol_version="1.0")) as client,
        ):
            assert (await client.discover())["supportedInterfaces"] == interfaces
            interfaces[1]["url"] = "http://unconfigured.test/rpc"
            with pytest.raises(A2AError, match="configured A2A 1.0 JSON-RPC endpoint"):
                await client.discover()

    asyncio.run(scenario())
