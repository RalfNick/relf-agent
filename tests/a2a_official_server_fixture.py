"""Independent official A2A 1.0 HTTP peer for built-in client interoperability."""

import socket
import sys
from importlib.util import find_spec

import uvicorn
from a2a import types
from a2a.server.agent_execution import AgentExecutor
from a2a.server.request_handlers import DefaultRequestHandlerV2
from a2a.server.routes.agent_card_routes import create_agent_card_routes
from a2a.server.routes.jsonrpc_routes import create_jsonrpc_routes
from a2a.server.routes.rest_routes import create_rest_routes
from a2a.server.tasks import InMemoryTaskStore, TaskUpdater
from google.protobuf.struct_pb2 import Value
from starlette.applications import Starlette


class Executor(AgentExecutor):
    async def execute(self, context, event_queue):
        if context.message.message_id == "direct":
            await event_queue.enqueue_event(
                types.Message(
                    message_id="server-message",
                    context_id=context.context_id,
                    role=types.Role.ROLE_AGENT,
                    parts=[types.Part(text="Independent peer response")],
                )
            )
            return
        updater = TaskUpdater(event_queue, context.task_id, context.context_id)
        await event_queue.enqueue_event(
            types.Task(
                id=context.task_id,
                context_id=context.context_id,
                status=types.TaskStatus(state=types.TaskState.TASK_STATE_SUBMITTED),
            )
        )
        await updater.add_artifact(
            [types.Part(data=Value(string_value="scalar artifact"))],
            artifact_id="peer-original-artifact",
            last_chunk=True,
        )
        await updater.complete()

    async def cancel(self, context, event_queue):
        await TaskUpdater(event_queue, context.task_id, context.context_id).cancel()


def main():
    assert find_spec("relf_agent") is None
    port, fd = map(int, sys.argv[1:3])
    rest = sys.argv[3:] == ["rest"]
    path, binding = ("/a2a", "HTTP+JSON") if rest else ("/rpc", "JSONRPC")
    card = types.AgentCard(
        name="Independent A2A peer",
        description=f"Official SDK {binding} test server",
        version="0.1",
        supported_interfaces=[
            types.AgentInterface(
                url=f"http://127.0.0.1:{port}{path}",
                protocol_binding=binding,
                protocol_version="1.0",
            )
        ],
        capabilities=types.AgentCapabilities(streaming=True),
        default_input_modes=["application/json", "text/plain"],
        default_output_modes=["application/json", "text/plain"],
        skills=[
            types.AgentSkill(
                id="peer",
                name="Peer",
                description="Echo test observations",
                tags=["test"],
            )
        ],
    )
    handler = DefaultRequestHandlerV2(Executor(), InMemoryTaskStore(), card)
    transport_routes = (
        create_rest_routes(handler, path_prefix=path)
        if rest
        else create_jsonrpc_routes(handler, path)
    )
    routes = [*create_agent_card_routes(card), *transport_routes]
    app = Starlette(routes=routes)
    uvicorn.Server(uvicorn.Config(app, log_level="warning")).run(sockets=[socket.socket(fileno=fd)])


if __name__ == "__main__":
    main()
