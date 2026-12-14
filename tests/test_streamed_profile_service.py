"""Load the built-in streaming and HTTP adapters from a file and recover approval."""

import asyncio
import json
import os
import threading
import uuid
from contextlib import aclosing, asynccontextmanager, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import pytest

import relf_agent as r
from relf_agent.runtime_config import load_catalog

from .test_model_chat import chunk, sse
from .test_model_tool_call_stream import (
    ANTHROPIC_PROVIDERS,
    SIGNATURE,
    expected,
    native_final,
    wire,
)
from .test_responses_provider import completed, frames, message

KEY = "RELF_TEST_STREAMED_PROFILE_KEY"
ADAPTER = {
    "chat": "chat-completions",
    "responses": "openai-responses",
    "anthropic": "anthropic-messages",
    "anthropic-thinking": "anthropic-thinking",
}


@contextmanager
def fixtures(protocol):
    models, tools = [], []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, content_type, data):
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            models.append(body)
            if len(models) == 1:
                data = b"".join(wire(protocol))
            elif protocol in ANTHROPIC_PROVIDERS:
                data = native_final()
            elif protocol == "chat":
                data = sse([chunk({"content": "done"}), chunk(finish="stop"), "[DONE]"])
            else:
                data = frames(
                    [{"type": "response.completed", "response": completed([message("done")])}]
                ).contents
            self.reply("text/event-stream", data)

        def do_GET(self):
            (value,) = parse_qs(urlsplit(self.path).query)["value"]
            tools.append(int(value))
            self.reply("application/json", json.dumps({"value": int(value)}).encode())

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", models, tools
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def write_profile(path, protocol, url, backend):
    thinking = protocol == "anthropic-thinking"
    if path.suffix == ".toml":
        kind = 'kind = "temporal-profiles"\n' if backend == "temporal" else ""
        continuation = (
            "\n[profiles.execution]\nmodel_continuation = true\n"
            if backend == "temporal"
            else '\n[profiles.components.model_continuation]\nadapter = "native"\n'
        )
        path.write_text(
            kind
            + f"""
schema_version = 1
[default]
name = "streamed"
version = "1"
[[profiles]]
name = "streamed"
version = "1"
[profiles.providers.default]
adapter = "streamed"
[profiles.providers.default.config]
chunk_chars = 24
[profiles.providers.default.config.provider]
adapter = "{ADAPTER[protocol]}"
[profiles.providers.default.config.provider.config]
model = "fixture"
base_url = "{url}/v1"
api_key_env = "{KEY}"
[profiles.components.stream_updates]
adapter = "bounded"
[profiles.components.stream_updates.config]
include_tool_arguments = true
[profiles.components.tools]
adapter = "http-json"
[[profiles.components.tools.config.tools]]
url = "{url}/lookup"
method = "GET"
version = "1"
query_parameters = {{ value = "value" }}
policy = {{version = "1", effect = "read_only", requires_approval = true}}
[profiles.components.tools.config.tools.descriptor]
name = "lookup"
description = "Look up an item"
input_schema = {{type = "object", properties = {{value = {{type = "integer"}}}}, required = ["value"]}}
output_schema = {{type = "object"}}
"""
            + (continuation if thinking else ""),
            encoding="utf-8",
        )
    else:
        config = {
            "schema_version": 1,
            "default": {"name": "streamed", "version": "1"},
            "profiles": [
                {
                    "name": "streamed",
                    "version": "1",
                    "providers": {
                        "default": {
                            "adapter": "streamed",
                            "config": {
                                "chunk_chars": 24,
                                "provider": {
                                    "adapter": ADAPTER[protocol],
                                    "config": {
                                        "model": "fixture",
                                        "base_url": url + "/v1",
                                        "api_key_env": KEY,
                                    },
                                },
                            },
                        }
                    },
                    "components": {
                        "stream_updates": {
                            "adapter": "bounded",
                            "config": {"include_tool_arguments": True},
                        },
                        "tools": {
                            "adapter": "http-json",
                            "config": {
                                "tools": [
                                    {
                                        "descriptor": {
                                            "name": "lookup",
                                            "description": "Look up an item",
                                            "input_schema": {
                                                "type": "object",
                                                "properties": {"value": {"type": "integer"}},
                                                "required": ["value"],
                                            },
                                            "output_schema": {"type": "object"},
                                        },
                                        "url": url + "/lookup",
                                        "method": "GET",
                                        "query_parameters": {"value": "value"},
                                        "version": "1",
                                        "policy": {
                                            "version": "1",
                                            "effect": "read_only",
                                            "requires_approval": True,
                                        },
                                    }
                                ]
                            },
                        },
                    },
                }
            ],
        }
        if backend == "temporal":
            config["kind"] = "temporal-profiles"
        if thinking:
            if backend == "temporal":
                config["profiles"][0]["execution"] = {"model_continuation": True}
            else:
                config["profiles"][0]["components"]["model_continuation"] = {"adapter": "native"}
        path.write_text(json.dumps(config), encoding="utf-8")


@pytest.mark.parametrize("backend", ["local", "temporal"])
@pytest.mark.parametrize(
    "extension,protocol",
    [
        ("toml", "chat"),
        ("json", "responses"),
        ("json", "anthropic"),
        ("toml", "anthropic-thinking"),
    ],
)
def test_configured_stream_reopens_at_original_cursor_and_approval(
    tmp_path, monkeypatch, backend, extension, protocol
):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires Temporal Service")
    monkeypatch.setenv(KEY, "fixture")
    queue = "streamed-profile-" + uuid.uuid4().hex
    path = tmp_path / f"stream.{extension}"

    @asynccontextmanager
    async def host():
        if backend == "local":
            selected = load_catalog(path).default
            async with await r.Runtime.afrom_profile(selected, tmp_path / "runs.sqlite") as runtime:
                yield runtime, None
            return
        from temporalio.api.taskqueue.v1 import TaskQueue
        from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest
        from temporalio.client import Client

        temporal = await Client.connect(address)
        selected = r.TemporalProfileCatalog.from_file(path).default_profile
        assembly = await r.TemporalRuntimeBuilder().abuild(
            selected, scope=r.Scope("streamed-profile", queue)
        )
        try:
            worker_identity = "streamed-profile-worker-" + uuid.uuid4().hex
            await assembly.start_worker(temporal, task_queue=queue, identity=worker_identity)
            request = DescribeTaskQueueRequest(
                namespace=temporal.namespace, task_queue=TaskQueue(name=queue)
            )
            # A started SDK Worker may not have reached the server on its first poll.
            # Wait for this Worker rather than accepting the previous Worker's identity.
            async with asyncio.timeout(12):
                while True:
                    state = await temporal.workflow_service.describe_task_queue(request)
                    if any(poller.identity == worker_identity for poller in state.pollers):
                        break
                    await asyncio.sleep(0.05)
            engine = assembly.create_engine(temporal, task_queue=queue)
            async with r.Runtime.from_temporal(engine) as runtime:
                yield runtime, temporal
        finally:
            await assembly.aclose()

    async def scenario(models, tools):
        async with host() as (runtime, _):
            agent = runtime.create_agent(r.AgentSpec("inventory", "Use lookup", ("lookup",)))
            run = await agent.submit("Read item 7", command_id="submit")
            ref = run.ref
            assert (await run.wait(wait_timeout=12)).snapshot.state == "waiting_approval"
            (approval,) = await run.pending()
            async with aclosing(run.stream_updates(follow=False)) as subscription:
                async for row in subscription:
                    if row.kind == "model_tool_call_delta":
                        first, cursor = row, subscription.cursor
                        break
                else:
                    pytest.fail("Configured stream did not report model tool parameters")
            assert first.data == expected(protocol)[0] and tools == []
            assert len(models) == 1 and models[0]["stream"] is True
        async with host() as (runtime, temporal):
            run = await runtime.aattach(ref)
            assert await run.pending() == [approval] and len(models) == 1
            async with aclosing(run.stream_updates(after=cursor, follow=False)) as subscription:
                assert [
                    r.data async for r in subscription if r.kind == "model_tool_call_delta"
                ] == expected(protocol)[1:]
            receipt = await run.approve(
                approval["action_id"], approval["digest"], command_id="approve"
            )
            assert receipt == await run.approve(
                approval["action_id"], approval["digest"], command_id="approve"
            )
            assert (await run.wait(wait_timeout=12, terminal_only=True)).snapshot.result == "done"
            assert len(models) == 2 and tools == [7]
            if protocol == "anthropic-thinking":
                assistant = next(m for m in models[-1]["messages"] if m["role"] == "assistant")
                assert assistant["content"][0]["signature"] == SIGNATURE
            if temporal is not None:
                history = await temporal.get_workflow_handle(ref.run_id).fetch_history()
                (tmp_path / f"{protocol}.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=temporal.namespace)

    with fixtures(protocol) as (url, models, tools):
        write_profile(path, protocol, url, backend)
        asyncio.run(scenario(models, tools))
