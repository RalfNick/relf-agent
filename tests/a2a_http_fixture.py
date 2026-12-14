"""Isolated loopback HTTP service using a real native SQLite Run authority."""

import asyncio
import json
import socket
import sys
from pathlib import Path

import uvicorn

from relf_agent import (
    AgentSpec,
    GraphNode,
    GraphWorkflowSpec,
    LocalEngine,
    ModelCapabilities,
    ModelResponse,
    ModelStreamEvent,
    Scope,
    StreamedModelProvider,
    StreamUpdatePolicy,
    TeamSpec,
    ToolCall,
    ToolRegistry,
    ValueRef,
)
from relf_agent.a2a import A2AApplication
from relf_agent.errors import AuthorizationDenied
from relf_agent.handoff import SQLiteInbox
from relf_agent.memory import SQLiteMemory
from relf_agent.storage import SQLiteStore
from relf_agent.user_input import register_user_input


class Provider:
    identity = {"kind": "loopback-test", "version": "1"}

    def __init__(self, directory, *, tree_events=False, contextual=False, clarifies=False):
        self.directory = directory
        self.tree_events = tree_events
        self.contextual = contextual
        self.clarifies = clarifies

    async def stream(self, messages, tools):
        yield ModelStreamEvent("text", text="live")
        yield ModelStreamEvent("response", response=await self.complete(messages, tools))

    async def complete(self, messages, tools):
        if self.clarifies:
            if messages[-1]["role"] == "tool":
                return ModelResponse(output={"confirmed": json.loads(messages[-1]["content"])})
            return ModelResponse(
                tool_calls=(ToolCall("request_input", {"prompt": "Confirm region?"}, "confirm"),)
            )
        if self.tree_events:
            return ModelResponse(output="nested result")
        if isinstance(messages[1]["content"], list):
            prompt, *images = messages[1]["content"]
            return ModelResponse(
                output={"prompt": prompt["text"], "formats": [p["mime_type"] for p in images]}
            )
        latest = messages[1] if self.contextual else messages[-1]
        request = json.loads(latest["content"])["a2a"]["message"]["parts"][0]["data"]["input"]
        if request.get("wait_for_cancel"):
            (self.directory / "provider-started").touch()
            try:
                async with asyncio.timeout(10):
                    while not (self.directory / "provider-release").exists():  # noqa: ASYNC110 -- signal from the independent HTTP test process
                        await asyncio.sleep(0.01)
            finally:
                (self.directory / "provider-ended").touch()
        if request.get("wait"):
            await asyncio.sleep(0.05)
        if self.contextual and request.get("recall"):
            return ModelResponse(output={"recalled": any("ZX-41" in str(m) for m in messages[2:])})
        return ModelResponse(output={"echo": request})


def main():
    directory, port, fd = Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
    mode = sys.argv[5] if len(sys.argv) > 5 else "legacy"
    rest = mode in {"native-rest", "native-rest-context", "native-rest-input"}
    contextual = mode in {"native-context", "managed-context", "native-rest-context"}
    clarifies = mode in {"native-input", "native-rest-input"}
    provider = Provider(
        directory, tree_events=mode == "tree-events", contextual=contextual, clarifies=clarifies
    )
    vision = mode in {"vision", "vision-graph"}
    streaming = vision or mode in {"stream", "tree-events"}
    if vision:
        provider.capabilities = ModelCapabilities(images=True)
    store = SQLiteStore(directory / "runs.db")
    tools = ToolRegistry()
    if clarifies:
        register_user_input(tools)
    runtime = LocalEngine(
        store,
        providers={
            "default": StreamedModelProvider(provider, chunk_chars=4) if streaming else provider
        },
        tools=tools,
        session_store=SQLiteMemory(store) if contextual else None,
        stream_updates=StreamUpdatePolicy() if streaming else None,
    )
    inbox = SQLiteInbox(
        directory / "inbox.db", max_entries=int(sys.argv[4]) if len(sys.argv) > 4 else 10000
    )
    active = set()

    async def authenticate(headers):
        if headers.get("authorization") != "Bearer test-owner":
            raise AuthorizationDenied("Rejected")
        return Scope()

    async def wakeup(scope, run_id):
        states = {"queued", "running"} if clarifies else {"queued"}
        if runtime.status(run_id).state in states:
            task = asyncio.create_task(runtime.drive(run_id))
            active.add(task)
            task.add_done_callback(active.discard)

    spec = AgentSpec("loopback", "Echo input", ("request_input",) if clarifies else ())
    if mode == "vision-graph":
        spec = GraphWorkflowSpec(
            "image-loopback",
            [GraphNode("view", spec, include_images=True)],
            output=ValueRef("view"),
        )
    if mode == "tree-events":
        spec = TeamSpec("root", {"reviewer": TeamSpec("review", {"lookup": spec})})
    if mode == "failure-trace":
        spec = GraphWorkflowSpec(
            "fail-binding",
            [GraphNode("check", transform="identity", input=ValueRef(path=("missing",)))],
        )
    app = A2AApplication(
        engine_for_scope=lambda scope: runtime,
        spec=spec,
        inbox=inbox,
        authenticate=authenticate,
        url=f"http://127.0.0.1:{port}/rpc",
        wakeup=wakeup,
        enable_run_events=mode == "events" or streaming,
        enable_run_event_stream=streaming,
        enable_task_streaming=mode in {"task-stream", "native-a2a"}
        or rest
        or contextual
        or clarifies,
        enable_v1_jsonrpc=mode == "native-a2a" or contextual or clarifies,
        rest_url=f"http://127.0.0.1:{port}/a2a" if rest else None,
        enable_task_listing=mode == "native-a2a" or rest or contextual,
        enable_task_contexts=contextual,
        enable_user_input=clarifies,
        enable_native_input_replies=clarifies,
        enable_native_receipts=mode in {"native-a2a", "managed-context"},
        enable_image_input=vision,
        enable_failure_trace=mode == "failure-trace",
        run_tree_authority_locator="loopback-tree" if mode == "tree-events" else None,
    )

    async def service(scope, receive, send):
        if scope["type"] != "lifespan":
            return await app(scope, receive, send)
        while True:
            event = await receive()
            if event["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif event["type"] == "lifespan.shutdown":
                for task in active:
                    task.cancel()
                await asyncio.gather(*active, return_exceptions=True)
                await runtime.wait_for_threads()
                inbox.close()
                runtime.close()
                await send({"type": "lifespan.shutdown.complete"})
                return

    server = uvicorn.Server(
        uvicorn.Config(service, access_log=False, log_level="warning", lifespan="on")
    )
    server.run(sockets=[socket.socket(fileno=fd)])


if __name__ == "__main__":
    main()
