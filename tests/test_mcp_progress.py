"""MCP progress uses the original tool Attempt during live wire execution."""

import asyncio
import json
import os
import threading
from contextlib import contextmanager
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

import pytest

import relf_agent as r
from relf_agent.stream_reporting import attempt_scope


@contextmanager
def peer(*, resumed, modern=False):
    released = threading.Event()
    first_seen = threading.Event()
    calls = []
    fixed = {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, payload, media_type="application/json"):
            self.send_response(200)
            self.send_header("Content-Type", media_type)
            if not modern:
                self.send_header("MCP-Session-Id", "session-progress")
            self.end_headers()
            if payload:
                self.wfile.write(json.dumps(payload).encode())

        def sse(self, value, event_id):
            self.wfile.write(f"id: {event_id}\ndata: {json.dumps(value)}\n\n".encode())
            self.wfile.flush()

        def progress(self, token, value, event_id):
            self.sse(
                {
                    "jsonrpc": "2.0",
                    "method": "notifications/progress",
                    "params": {
                        "progressToken": token,
                        "progress": value,
                        "total": 5,
                        "message": "peer text",
                    },
                },
                event_id,
            )

        def send_result(self):
            released.wait(8)
            self.sse(
                {
                    "jsonrpc": "2.0",
                    "id": fixed["id"],
                    "result": {
                        **({"resultType": "complete"} if modern else {}),
                        "content": [{"type": "text", "text": "done"}],
                    },
                },
                "event-4",
            )

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            method, params = request["method"], request.get("params", {})
            calls.append(method)
            if modern:
                assert self.headers["Mcp-Method"] == method
                assert params["_meta"]["io.modelcontextprotocol/protocolVersion"] == "2026-07-28"
            if method == "initialize":
                self.reply(
                    {
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "result": {"protocolVersion": "2025-11-25", "capabilities": {"tools": {}}},
                    }
                )
            elif method == "notifications/initialized":
                self.send_response(202)
                self.end_headers()
            elif method == "tools/list":
                self.reply(
                    {
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "result": {
                            **({"resultType": "complete"} if modern else {}),
                            "tools": [{"name": "read", "inputSchema": {"type": "object"}}],
                        },
                    }
                )
            else:
                assert method == "tools/call"
                fixed.update(id=request["id"], token=params.get("_meta", {}).get("progressToken"))
                self.reply(None, "text/event-stream")
                self.progress("unrelated", 4, "event-0")
                self.progress(fixed["token"], 1, "event-1")
                if resumed:
                    first_seen.wait(8)
                else:
                    self.send_result()

        def do_GET(self):
            calls.append("GET")
            assert self.headers["Last-Event-ID"] == "event-1"
            self.reply(None, "text/event-stream")
            self.progress(fixed["token"], 1, "event-2")
            self.progress(fixed["token"], 2, "event-3")
            self.send_result()

        def do_DELETE(self):
            self.send_response(204)
            self.end_headers()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/mcp", calls, released, fixed, first_seen
        finally:
            released.set()
            first_seen.set()
            server.shutdown()
            thread.join()


@pytest.mark.parametrize(("resumed", "modern"), [(False, False), (True, False), (False, True)])
def test_http_reports_only_matching_progress_before_receipt(resumed, modern):
    async def run():
        with peer(resumed=resumed, modern=modern) as (url, calls, released, fixed, first_seen):
            transport = r.MCPHTTPTransport(
                url,
                version="mcp-progress",
                report_progress=True,
                resume_streams=resumed,
                protocol_version="2026-07-28" if modern else None,
            )
            source = r.MCPToolSource(transport)
            [descriptor] = await source.list_tools()
            seen = []

            async def publish(value):
                seen.append(value["payload"])
                first_seen.set()
                if len(seen) == (2 if resumed else 1):
                    released.set()

            try:
                with attempt_scope(r.StreamUpdatePolicy().identity, "tool", "a", "a:1", publish):
                    result = await source.call_tool(descriptor, {}, None)
                assert result["content"][0]["text"] == "done"
                assert seen == [{"progress": n, "total": 5} for n in ([1, 2] if resumed else [1])]
                assert isinstance(fixed["token"], str)
                assert calls.count("tools/call") == 1
                assert calls.count("GET") == int(resumed)
            finally:
                await transport.aclose()

    asyncio.run(run())


def test_disabled_or_unmanaged_progress_does_not_request_a_token():
    async def run():
        with peer(resumed=False) as (url, _, released, fixed, _):
            released.set()
            transport = r.MCPHTTPTransport(url, version="mcp-progress", report_progress=True)
            source = r.MCPToolSource(transport)
            try:
                [descriptor] = await source.list_tools()
                assert (await source.call_tool(descriptor, {}, None))["content"][0][
                    "text"
                ] == "done"
                assert fixed["token"] is None
            finally:
                await transport.aclose()

    asyncio.run(run())


def test_slow_progress_publication_can_be_cancelled_without_losing_the_receipt():
    async def run():
        with peer(resumed=False) as (url, calls, released, _, _):
            transport = r.MCPHTTPTransport(url, version="mcp-progress", report_progress=True)
            source = r.MCPToolSource(transport)
            cancelled = asyncio.Event()

            async def publish(value):
                assert value["payload"] == {"progress": 1, "total": 5}
                released.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()

            try:
                [descriptor] = await source.list_tools()
                with attempt_scope(
                    r.StreamUpdatePolicy(publish_timeout=2).identity, "tool", "a", "a:1", publish
                ):
                    receipt = await asyncio.wait_for(source.call_tool(descriptor, {}, None), 5)
                assert receipt["content"][0]["text"] == "done"
                assert cancelled.is_set() and calls.count("tools/call") == 1
            finally:
                await transport.aclose()

    asyncio.run(run())


def configuration(url):
    return {
        "tools": {
            "adapter": "mcp-http",
            "config": {
                "servers": [
                    {
                        "url": url,
                        "version": "mcp-progress",
                        "report_progress": True,
                        "policies": {"read": {"version": "1", "effect": "read_only"}},
                    }
                ]
            },
        },
        "stream_updates": {"adapter": "bounded"},
    }


async def release_when_visible(events, released):
    async with asyncio.timeout(6):
        while True:
            if any(
                event.kind == "agent_update"
                and event.data["kind"] == "tool_delta"
                and event.data["payload"] == {"progress": 1, "total": 5}
                for event in await events()
            ):
                released.set()
                return
            await asyncio.sleep(0.01)


def test_local_profile_publishes_mcp_progress_in_original_run(tmp_path):
    async def run():
        with peer(resumed=False) as (url, calls, released, _, _):
            profile = r.RuntimeProfile("progress", "1", {}, configuration(url))
            builder = r.RuntimeBuilder()
            db = tmp_path / "progress.sqlite"
            flow = r.GraphWorkflowSpec(
                "progress", [r.GraphNode("read", tool="read")], output=r.ValueRef("read")
            )
            async with await builder.abuild(profile, db) as host:
                handle = host.submit(flow, {}, command_id="same")
                waiting = await host.drive(handle.run_id)
                assert waiting.state == "waiting_approval"
                assert calls.count("tools/call") == 0
                [pending] = waiting.pending
            async with await builder.abuild(profile, db) as host:
                assert host.submit(flow, {}, command_id="same") == handle
                host.approve(
                    handle.run_id, pending["action_id"], pending["digest"], command_id="approved"
                )

                async def events():
                    return host.events(handle.run_id)

                async with asyncio.TaskGroup() as group:
                    done = group.create_task(host.drive(handle.run_id))
                    group.create_task(release_when_visible(events, released))
                assert done.result().result["content"][0]["text"] == "done"
                assert done.result().state == "succeeded"
                assert calls.count("tools/call") == 1

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_original_approval_continues_with_live_progress_and_replay(tmp_path):
    from temporalio.client import Client

    class Provider:
        identity = {"kind": "mcp-progress-fixture", "version": "1"}

        async def complete(self, messages, tools):
            receipt = next((item for item in reversed(messages) if item["role"] == "tool"), None)
            if receipt is not None:
                return r.ModelResponse(json.loads(receipt["content"])["content"][0]["text"])
            return r.ModelResponse(tool_calls=(r.ToolCall("read", {}),))

    async def run():
        with peer(resumed=False) as (url, calls, released, _, _):
            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = f"mcp-progress-{uuid4().hex}"
            registry = r.ComponentRegistry()
            registry.register("provider", "progress-fixture", lambda *_: Provider())
            profile = r.TemporalProfile(
                "progress", "1", {"default": {"adapter": "progress-fixture"}}, configuration(url)
            )
            builder = r.TemporalRuntimeBuilder(registry)
            scope = r.Scope("progress", queue)
            spec = r.AgentSpec("read", "Read the operation.", ("read",))
            for resume in (False, True):
                assembly = await builder.abuild(profile, scope=scope)
                try:
                    await assembly.start_worker(client, task_queue=queue)
                    engine = assembly.create_engine(client, task_queue=queue, activity_timeout=15)
                    handle = await engine.submit(spec, {}, command_id="same")
                    if not resume:
                        original = handle
                        waiting = await engine.drive(handle.run_id, wait_seconds=20)
                        assert waiting.state == "waiting_approval"
                        assert calls.count("tools/call") == 0
                        [pending] = waiting.pending
                        continue
                    assert handle == original
                    args = handle.run_id, pending["action_id"], pending["digest"]
                    assert await engine.approve(
                        *args, command_id="approved"
                    ) == await engine.approve(*args, command_id="approved")

                    async with asyncio.TaskGroup() as group:
                        done = group.create_task(engine.drive(handle.run_id, wait_seconds=20))
                        group.create_task(
                            release_when_visible(partial(engine.events, handle.run_id), released)
                        )
                    assert done.result().state == "succeeded" and done.result().result == "done"
                finally:
                    await assembly.aclose()
            history = await client.get_workflow_handle(handle.run_id).fetch_history()
            (tmp_path / "progress-history.json").write_text(history.to_json(), encoding="utf-8")
            await r.replay_temporal_history(history, namespace=client.namespace)
            assert calls.count("tools/call") == 1

    asyncio.run(asyncio.wait_for(run(), 70))
