"""Bounded MCP machine credentials, without publishing secrets or resending a tool."""

import asyncio
import base64
import json
import threading
from dataclasses import replace
from urllib.parse import parse_qs, quote_plus

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, ValidationError

from .mcp_http_fixture import descriptor, remote_tool
from .test_cli_tools import context
from .test_mcp_http_configuration import config

RESOURCE = "https://mcp.example/mcp"
TOKEN = "https://id.example/token"
ENV_NAME = "RELF_TEST_MCP_CLIENT_SECRET"
SECRET = "fixture+secret:%"
CLIENT = "fixture:id"
SCOPE = r.Scope("business", "svc-a")


def credentials(**options):
    return r.MCPClientCredentials(
        **{
            "token_url": TOKEN,
            "client_id": CLIENT,
            "client_secret_env": ENV_NAME,
            "scope": "tools.read tools.write",
            **options,
        }
    )


def json_reply(status, value, headers=None):
    return httpx.Response(
        status,
        headers={"Content-Type": "application/json", **(headers or {})},
        stream=httpx.ByteStream(json.dumps(value).encode()),
    )


class Peer:
    def __init__(self):
        self.tokens, self.calls, self.sessions = [], [], []
        self.response = {"access_token": "bearer-1", "token_type": "Bearer", "expires_in": 600}
        self.status = 200
        self.next_status = 200
        self.requests = []
        self.secrets = []

    def __call__(self, request):
        self.requests.append(str(request.url))
        if str(request.url) == TOKEN:
            self.tokens.append(parse_qs(request.content.decode()))
            kind, value = request.headers["Authorization"].split(" ")
            assert kind == "Basic"
            self.secrets.append(base64.b64decode(value).decode())
            assert "Mcp-Session-Id" not in request.headers
            return json_reply(self.status, self.response)
        assert str(request.url) == RESOURCE
        header = request.headers["Authorization"]
        assert header.startswith("Bearer ")
        if request.method == "DELETE":
            return httpx.Response(204)
        message = json.loads(request.content)
        method = message.get("method")
        if method == "initialize":
            sid = f"session-{len(self.sessions) + 1}"
            self.sessions.append(sid)
            return json_reply(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "result": {"protocolVersion": "2025-11-25", "capabilities": {"tools": {}}},
                },
                headers={"Mcp-Session-Id": sid},
            )
        if method == "notifications/initialized":
            return httpx.Response(202, stream=httpx.ByteStream(b""))
        if method == "tools/list":
            result = {"tools": [remote_tool()]}
        else:
            assert method == "tools/call"
            self.calls.append((message["params"]["arguments"], header))
            status, self.next_status = self.next_status, 200
            if status != 200:
                return json_reply(status, {"private": "invalid secret token"})
            result = {"content": [], "structuredContent": message["params"]["arguments"]}
        return json_reply(200, {"jsonrpc": "2.0", "id": message["id"], "result": result})


@pytest.fixture
def mock_peer(monkeypatch):
    peer = Peer()
    original = httpx.Client

    def client(**options):
        assert options["trust_env"] is False
        assert options["follow_redirects"] is False
        return original(**options, transport=httpx.MockTransport(peer))

    monkeypatch.setattr(httpx, "Client", client)
    monkeypatch.setenv(ENV_NAME, SECRET)
    return peer


@pytest.mark.parametrize("persistent", [False, True])
def test_client_credentials_uses_fixed_audience_and_refresh_next_operation(
    mock_peer, monkeypatch, persistent
):
    async def run():
        wire = r.MCPHTTPTransport(
            RESOURCE,
            version="oauth-test",
            oauth_client_credentials=credentials(),
            session_scope=SCOPE,
            persistent_session=persistent,
        )
        source = r.MCPToolSource(wire)
        allowed = replace(context(), scope=SCOPE)
        try:
            await source.list_tools()
            before = list(mock_peer.requests)
            with pytest.raises(AuthorizationDenied):
                await source.call_tool(descriptor(), {"value": 7}, context())
            assert before == mock_peer.requests
            one = await source.call_tool(descriptor(), {"value": 7}, allowed)
            assert one["structuredContent"] == {"value": 7}
            assert len(mock_peer.tokens) == 1
            mock_peer.next_status = 401
            with pytest.raises(r.ToolSourceError) as invalid:
                await source.call_tool(descriptor(), {"value": 8}, allowed)
            assert "secret" not in str(invalid.value)
            assert len(mock_peer.tokens) == 1 and len(mock_peer.calls) == 2
            monkeypatch.setenv(ENV_NAME, SECRET + "-new")
            mock_peer.response["access_token"] = "bearer-2"
            two = await source.call_tool(descriptor(), {"value": 9}, allowed)
            assert two["structuredContent"] == {"value": 9}
            identity = json.dumps(source.identity)
            assert all(secret not in identity for secret in ("bearer-1", "bearer-2", SECRET))
        finally:
            await wire.aclose()

    asyncio.run(run())
    form = {
        "grant_type": ["client_credentials"],
        "resource": [RESOURCE],
        "scope": ["tools.read tools.write"],
    }
    assert mock_peer.tokens == [form, form]
    assert mock_peer.secrets == [
        quote_plus(CLIENT) + ":" + quote_plus(value) for value in (SECRET, SECRET + "-new")
    ]
    assert mock_peer.calls == [
        ({"value": 7}, "Bearer bearer-1"),
        ({"value": 8}, "Bearer bearer-1"),
        ({"value": 9}, "Bearer bearer-2"),
    ]


@pytest.mark.parametrize(
    "bad",
    [
        {"token_type": "DPoP"},
        {"access_token": "unsafe token"},
        {"expires_in": True},
        {"expires_in": -1},
        {"expires_in": "60"},
        {"access_token": "x" * 65537},
    ],
)
def test_invalid_token_response_fails_before_the_mcp_request(mock_peer, bad):
    mock_peer.response.update(bad)

    async def run():
        wire = r.MCPHTTPTransport(
            RESOURCE, version="oauth-test", oauth_client_credentials=credentials()
        )
        try:
            with pytest.raises(r.ToolSourceError, match="OAuth"):
                await r.MCPToolSource(wire).list_tools()
        finally:
            await wire.aclose()

    asyncio.run(run())
    assert mock_peer.requests == [TOKEN]


@pytest.mark.parametrize("status", [301, 401, 500])
def test_token_endpoint_error_is_sanitized_and_does_not_follow_redirect(mock_peer, status):
    mock_peer.status = status
    mock_peer.response = {"error": SECRET}

    async def run():
        wire = r.MCPHTTPTransport(
            RESOURCE, version="oauth-test", oauth_client_credentials=credentials()
        )
        try:
            with pytest.raises(r.ToolSourceError) as invalid:
                await r.MCPToolSource(wire).list_tools()
            assert SECRET not in str(invalid.value)
        finally:
            await wire.aclose()

    asyncio.run(run())
    assert mock_peer.requests == [TOKEN]


def test_absent_expiry_keeps_token_for_just_one_operation(mock_peer):
    mock_peer.response.pop("expires_in")

    async def run():
        wire = r.MCPHTTPTransport(
            RESOURCE, version="oauth-test", oauth_client_credentials=credentials()
        )
        source = r.MCPToolSource(wire)
        try:
            await source.list_tools()
            await source.call_tool(descriptor(), {"value": 7}, context())
        finally:
            await wire.aclose()

    asyncio.run(run())
    assert len(mock_peer.tokens) == 2


def test_concurrent_cache_miss_exchanges_one_token(mock_peer, monkeypatch):
    original = mock_peer.__class__.__call__
    entered, release = threading.Event(), threading.Event()

    def paused(peer, request):
        if str(request.url) == TOKEN:
            entered.set()
            assert release.wait(4)
        return original(peer, request)

    # The MockTransport holds the Peer object, so special lookup still sees the override.
    monkeypatch.setattr(mock_peer.__class__, "__call__", paused)

    async def run():
        wire = r.MCPHTTPTransport(
            RESOURCE, version="oauth-test", oauth_client_credentials=credentials()
        )
        source = r.MCPToolSource(wire)
        tasks = []
        try:
            tasks = [asyncio.create_task(source.list_tools()) for _ in range(3)]
            assert await asyncio.to_thread(entered.wait, 3)
            release.set()
            assert await asyncio.gather(*tasks) == [(descriptor(),)] * 3
        finally:
            release.set()
            await asyncio.gather(*tasks, return_exceptions=True)
            await wire.aclose()

    asyncio.run(run())
    assert len(mock_peer.tokens) == 1


def test_oauth_configuration_is_pure_and_allows_only_fixed_https_endpoints(monkeypatch):
    monkeypatch.delenv(ENV_NAME, raising=False)
    declaration = config(RESOURCE)
    declaration["servers"][0]["oauth_client_credentials"] = {
        "token_url": TOKEN,
        "client_id": CLIENT,
        "client_secret_env": ENV_NAME,
    }
    r.ComponentRegistry().prepare("tools", {"adapter": "mcp-http", "config": declaration})
    with pytest.raises(ValidationError, match="HTTPS"):
        credentials(token_url="http://localhost/token")
    with pytest.raises(ValidationError, match="HTTPS"):
        r.MCPHTTPTransport(
            "http://localhost/mcp", version="oauth", oauth_client_credentials=credentials()
        )
    with pytest.raises(ValidationError, match="Authorization"):
        r.MCPHTTPTransport(
            RESOURCE,
            version="oauth",
            headers={"Authorization": "literal"},
            oauth_client_credentials=credentials(),
        )
    with pytest.raises(ValidationError, match="environment"):
        credentials(client_secret_env=SECRET)


def test_expiry_refreshes_the_token_at_next_operation_in_the_same_session(mock_peer, monkeypatch):
    from relf_agent import mcp_oauth

    original = mcp_oauth.monotonic
    offset = 0
    monkeypatch.setattr(mcp_oauth, "monotonic", lambda: original() + offset)
    mock_peer.response["expires_in"] = 1

    async def run():
        nonlocal offset
        wire = r.MCPHTTPTransport(
            RESOURCE,
            version="oauth-test",
            oauth_client_credentials=credentials(),
            persistent_session=True,
        )
        source = r.MCPToolSource(wire)
        try:
            await source.call_tool(descriptor(), {"value": 1}, context())
            offset = 2
            mock_peer.response["access_token"] = "bearer-2"
            await source.call_tool(descriptor(), {"value": 2}, context())
        finally:
            await wire.aclose()

    asyncio.run(run())
    assert len(mock_peer.sessions) == 1 and len(mock_peer.tokens) == 2
    assert mock_peer.calls == [({"value": 1}, "Bearer bearer-1"), ({"value": 2}, "Bearer bearer-2")]


def test_token_exchange_cancellation_drains_the_real_handler_without_sending_mcp(
    mock_peer, monkeypatch
):
    original = mock_peer.__class__.__call__
    entered, release = threading.Event(), threading.Event()

    def paused(peer, request):
        if str(request.url) == TOKEN:
            entered.set()
            assert release.wait(4)
        return original(peer, request)

    monkeypatch.setattr(mock_peer.__class__, "__call__", paused)

    async def run():
        wire = r.MCPHTTPTransport(
            RESOURCE, version="oauth-test", oauth_client_credentials=credentials()
        )
        task = asyncio.create_task(r.MCPToolSource(wire).list_tools())
        close = None
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            close = asyncio.create_task(wire.aclose())
            await asyncio.sleep(0)
            assert not close.done()
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
            if close is not None:
                await close
            await wire.aclose()

    asyncio.run(run())
    assert mock_peer.requests == [TOKEN]
