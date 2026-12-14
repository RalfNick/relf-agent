"""A2A native HTTP+JSON must keep the configured endpoint and original Task."""

import asyncio
import json
from contextlib import aclosing

import httpx
import pytest

from relf_agent import A2AClient, A2AError, A2ARemoteError, A2AToolSource
from relf_agent.errors import ValidationError

BASE = "https://agent.test/a2a"
JSON = {"content-type": "application/a2a+json"}
TASK_ID = "run:4/demo?scope=other"


def task(identifier=TASK_ID, state="WORKING"):
    return {
        "id": identifier,
        "contextId": "context",
        "status": {"state": "TASK_STATE_" + state},
    }


def card(binding="HTTP+JSON"):
    return {
        "supportedInterfaces": [
            {"url": BASE, "protocolBinding": binding, "protocolVersion": "1.0"}
        ],
        "name": "peer",
        "description": "Peer",
        "version": "1",
        "capabilities": {"streaming": True},
        "skills": [],
    }


def not_found(status=404):
    return {
        "error": {
            "code": status,
            "status": "NOT_FOUND",
            "message": "private peer error",
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "domain": "a2a-protocol.org",
                    "reason": "TASK_NOT_FOUND",
                }
            ],
        }
    }


def test_rest_client_pins_binding_and_routes_core_operations():
    async def run():
        calls = []

        async def peer(req):
            calls.append(req)
            assert req.headers["A2A-Version"] == "1.0"
            assert req.url.host == "agent.test"
            if req.url.path == "/.well-known/agent-card.json":
                return httpx.Response(200, json=card())
            if req.url.path == "/a2a/message:send":
                data = json.loads(req.content)
                assert data["message"]["messageId"] == "stable"
                assert data["message"]["role"] == "ROLE_USER"
                assert data["configuration"]["returnImmediately"] is True
                return httpx.Response(200, headers=JSON, json={"task": task()})
            if req.url.path == "/a2a/tasks":
                assert dict(req.url.params) == {"pageSize": "2", "includeArtifacts": "true"}
                return httpx.Response(
                    200,
                    headers=JSON,
                    json={
                        "tasks": [task()],
                        "totalSize": 1,
                        "pageSize": 2,
                        "nextPageToken": "",
                    },
                )
            assert req.url.raw_path.startswith(b"/a2a/tasks/run%3A4%2Fdemo%3Fscope%3Dother")
            if req.method == "GET":
                return httpx.Response(200, headers=JSON, json=task())
            assert req.url.raw_path.endswith(b":cancel")
            assert json.loads(req.content) == {"id": TASK_ID, "metadata": {"ralfCommandId": "stop"}}
            return httpx.Response(200, headers=JSON, json=task(state="CANCELED"))

        async with httpx.AsyncClient(
            params={"unrelated-default": "must-not-leak"}, transport=httpx.MockTransport(peer)
        ) as host:
            async with aclosing(
                A2AClient(BASE, client=host, protocol_version="1.0", transport="rest")
            ) as client:
                assert client.identity["protocolBinding"] == "HTTP+JSON"
                assert (await client.discover()) == card()
                assert (await client.send_message("stable", "question"))["id"] == TASK_ID
                assert (await client.get_task(TASK_ID))["id"] == TASK_ID
                assert (await client.list_tasks(page_size=2, include_artifacts=True))["tasks"][0][
                    "id"
                ] == TASK_ID
                assert (await client.cancel_task(TASK_ID, command_id="stop"))["status"][
                    "state"
                ] == "canceled"
                with pytest.raises(ValidationError, match="REST"):
                    await client.get_by_message("stable")
                with pytest.raises(ValidationError):
                    A2AToolSource(client)
                with pytest.raises(ValidationError):
                    await client.get_task("..")
                assert len(calls) == 5
                assert all("unrelated-default" not in request.url.params for request in calls)
            assert not host.is_closed

    asyncio.run(run())


def test_rest_client_rejects_wrong_card_and_unverified_error_code():
    async def run():
        statuses = iter([(404, 404), (404, 500)])

        async def peer(req):
            if req.url.path == "/.well-known/agent-card.json":
                return httpx.Response(200, json=card("JSONRPC"))
            status, reported = next(statuses)
            return httpx.Response(status, headers=JSON, json=not_found(reported))

        async with httpx.AsyncClient(transport=httpx.MockTransport(peer)) as host:
            async with aclosing(
                A2AClient(BASE, client=host, protocol_version="1.0", transport="rest")
            ) as client:
                with pytest.raises(A2AError, match=r"HTTP\+JSON"):
                    await client.discover()
                with pytest.raises(A2ARemoteError) as known:
                    await client.get_task("missing")
                assert known.value.rpc_code == -32001
                with pytest.raises(A2AError) as unverified:
                    await client.get_task("missing")
                assert not isinstance(unverified.value, A2ARemoteError)
                assert "private peer error" not in str(unverified.value)

    asyncio.run(run())


def test_rest_stream_closes_at_interruption_and_translates_pre_stream_http_failure():
    async def run():
        async def peer(req):
            if req.url.path.endswith(":subscribe"):
                assert req.url.path == "/a2a/tasks/missing:subscribe"
                return httpx.Response(404, headers=JSON, json=not_found())
            assert req.url.path == "/a2a/message:stream"
            data = [
                {"task": task("waiting")},
                {
                    "statusUpdate": {
                        "taskId": "waiting",
                        "contextId": "context",
                        "status": {"state": "TASK_STATE_INPUT_REQUIRED"},
                    },
                },
            ]
            content = "".join("data: " + json.dumps(value) + "\n\n" for value in data).encode()
            return httpx.Response(
                200, headers={"content-type": "text/event-stream"}, content=content
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(peer)) as host:
            async with aclosing(
                A2AClient(BASE, client=host, protocol_version="1.0", transport="rest")
            ) as client:
                async with aclosing(client.stream_message("request", "question")) as stream:
                    first, update = [event async for event in stream]
                assert first["id"] == "waiting" and update["taskId"] == "waiting"
                assert update["status"]["state"] == "input-required" and update["final"]
                async with aclosing(client.resubscribe_task("missing")) as stream:
                    with pytest.raises(A2ARemoteError) as missing:
                        await anext(stream)
                assert missing.value.rpc_code == -32001

    asyncio.run(run())
