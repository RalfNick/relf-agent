"""MCP resource and prompt reads share the original transport and Run controls."""

import asyncio
import json
import os
import sys
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.tool_sources import ToolSourceError

from .mcp_content_fixture import OTHER_URI, URI, answer

ENTRIES = {
    "handbook": {"uri": URI},
    "review": {"prompt": "review", "arguments": ["topic"], "required": ["topic"]},
}


@contextmanager
def peer(**settings):
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append(request)
            if "id" not in request:
                self.send_response(202)
                self.end_headers()
                return
            response = {
                "jsonrpc": "2.0",
                "id": request["id"],
                "result": answer(request, **settings),
            }
            payload = json.dumps(response).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(payload)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/mcp", calls
        finally:
            server.shutdown()
            thread.join()


async def verify(source):
    assert [item["uri"] for item in await source.list_resources()] == [URI, OTHER_URI]
    assert [item["name"] for item in await source.list_prompts()] == ["review"]
    assert (await source.list_resource_templates())[0]["uriTemplate"] == "mcp://handbook/{section}"
    assert (await source.read_resource(URI))["contents"][0]["text"] == "Returns policy"
    result = await source.get_prompt("review", {"topic": "returns"})
    assert result["messages"][0] == {
        "role": "user",
        "content": {"type": "text", "text": "Review returns"},
    }


def test_stdio_accepts_content_only_server():
    fixture = Path(__file__).with_name("mcp_content_fixture.py")
    transport = r.MCPStdioTransport([sys.executable, str(fixture)], version="fixture")
    asyncio.run(verify(r.MCPContentSource(transport)))


def test_http_drains_opaque_pages_and_preserves_native_content():
    async def run():
        with peer() as (url, calls):
            transport = r.MCPHTTPTransport(url, version="fixture")
            try:
                await verify(r.MCPContentSource(transport))
            finally:
                await transport.aclose()
            methods = [call["method"] for call in calls]
            first = methods.index("resources/list")
            assert methods[first : first + 2] == ["resources/list", "resources/list"]
            assert calls[first + 1]["params"] == {"cursor": "opaque:+/2"}
            assert methods.count("initialize") == 5

    asyncio.run(run())


def test_http_content_requires_original_peer_capability_and_finite_cursor():
    async def run(settings, operation, match):
        with peer(**settings) as (url, calls):
            transport = r.MCPHTTPTransport(url, version="fixture")
            try:
                with pytest.raises(ToolSourceError, match=match):
                    await operation(r.MCPContentSource(transport))
            finally:
                await transport.aclose()
            return [call["method"] for call in calls]

    methods = asyncio.run(run({"capabilities": {}}, lambda s: s.list_resources(), "capability"))
    assert "resources/list" not in methods
    methods = asyncio.run(run({"repeat_cursor": True}, lambda s: s.list_resources(), "cursor"))
    assert methods.count("resources/list") == 2


def test_managed_resource_has_fixed_address_and_rejects_a_different_result_uri():
    async def run():
        with peer(wrong_uri=True) as (url, calls):
            transport = r.MCPHTTPTransport(url, version="fixture")
            source = r.MCPContentSource(transport, entries=ENTRIES)
            descriptors = {tool.name: tool for tool in await source.list_tools()}
            try:
                with pytest.raises(ValidationError, match="Schema"):
                    await source.call_tool(descriptors["handbook"], {"uri": OTHER_URI}, None)
                assert not calls
                with pytest.raises(ToolSourceError, match="configured URI"):
                    await source.call_tool(descriptors["handbook"], {}, None)
            finally:
                await transport.aclose()
            assert [call["params"] for call in calls if call["method"] == "resources/read"] == [
                {"uri": URI}
            ]

    asyncio.run(run())


def configuration(url):
    return {
        "tools": {
            "adapter": "mcp-http",
            "config": {
                "servers": [
                    {
                        "url": url,
                        "version": "content-fixture",
                        "content": ENTRIES,
                        "policies": {
                            "handbook": {"version": "1", "effect": "read_only"},
                            "review": {
                                "version": "1",
                                "effect": "read_only",
                                "requires_approval": False,
                            },
                        },
                    }
                ]
            },
        }
    }


def test_content_policy_must_be_explicit_and_read_only():
    content = configuration("http://127.0.0.1:1/mcp")["tools"]
    server = content["config"]["servers"][0]
    server["policies"]["review"]["effect"] = "unqueryable_write"
    registry = r.ComponentRegistry()
    with pytest.raises(ValidationError, match="read-only"):
        registry.prepare("tools", content)
    del server["policies"]["review"]
    with pytest.raises(ValidationError, match="explicit tool policies"):
        registry.prepare("tools", content)


def test_content_only_profile_reopens_original_approval_and_runs_a_prompt(tmp_path):
    async def run():
        with peer() as (url, calls):
            profile = r.RuntimeProfile("content", "1", {}, configuration(url))
            builder = r.RuntimeBuilder()
            db = tmp_path / "runs.sqlite"
            flow = r.GraphWorkflowSpec(
                "read",
                [
                    r.GraphNode("handbook", tool="handbook"),
                    r.GraphNode(
                        "review",
                        tool="review",
                        depends_on=("handbook",),
                        input=r.Literal({"topic": "returns"}),
                    ),
                ],
                output=r.ValueRef("review"),
            )
            async with await builder.abuild(profile, db) as host:
                original = host.submit(flow, {}, command_id="same")
                waiting = await host.drive(original.run_id)
                assert waiting.state == "waiting_approval"
                assert not calls
                [pending] = waiting.pending
            async with await builder.abuild(profile, db) as host:
                assert host.submit(flow, {}, command_id="same") == original
                args = (original.run_id, pending["action_id"], pending["digest"])
                assert host.approve(*args, command_id="approve") == host.approve(
                    *args, command_id="approve"
                )
                completed = await host.drive(original.run_id)
                assert completed.state == "succeeded", completed.error
                assert completed.result["messages"][0]["content"]["text"] == "Review returns"
            business = [
                call["method"] for call in calls if not call["method"].startswith("notifications")
            ]
            assert business == ["initialize", "resources/read", "initialize", "prompts/get"]

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_content_profile_reuses_original_approval_and_replays(tmp_path):
    from temporalio.client import Client

    class Provider:
        identity = {"kind": "mcp-content-fixture", "version": "1"}

        async def complete(self, messages, tools):
            output = next((item for item in reversed(messages) if item["role"] == "tool"), None)
            if output is not None:
                return r.ModelResponse(json.loads(output["content"])["contents"][0]["text"])
            return r.ModelResponse(tool_calls=(r.ToolCall("handbook", {}),))

    async def run():
        with peer() as (url, calls):
            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = f"mcp-content-{uuid4().hex}"
            registry = r.ComponentRegistry()
            registry.register("provider", "content-fixture", lambda *_: Provider())
            profile = r.TemporalProfile(
                "content", "1", {"default": {"adapter": "content-fixture"}}, configuration(url)
            )
            builder = r.TemporalRuntimeBuilder(registry)
            scope = r.Scope("content", queue)
            spec = r.AgentSpec("read", "Read the handbook.", ("handbook",))
            for resume in (False, True):
                assembly = await builder.abuild(profile, scope=scope)
                try:
                    await assembly.start_worker(client, task_queue=queue)
                    engine = assembly.create_engine(client, task_queue=queue, activity_timeout=10)
                    handle = await engine.submit(spec, {}, command_id="content")
                    if not resume:
                        original = handle
                        status = await engine.drive(handle.run_id, wait_seconds=20)
                        [pending] = status.pending
                        assert status.state == "waiting_approval" and not calls
                    else:
                        assert handle == original
                        args = handle.run_id, pending["action_id"], pending["digest"]
                        assert await engine.approve(
                            *args, command_id="continue"
                        ) == await engine.approve(*args, command_id="continue")
                        status = await engine.drive(handle.run_id, wait_seconds=20)
                        assert status.state == "succeeded", status.error
                        assert status.result == "Returns policy"
                finally:
                    await assembly.aclose()
            history = await client.get_workflow_handle(handle.run_id).fetch_history()
            (tmp_path / "content-history.json").write_text(history.to_json(), encoding="utf-8")
            await r.replay_temporal_history(history, namespace=client.namespace)
            assert [call["method"] for call in calls].count("resources/read") == 1

    asyncio.run(asyncio.wait_for(run(), 65))
