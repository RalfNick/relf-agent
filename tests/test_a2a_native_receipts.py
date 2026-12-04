"""Managed delegation on 1.0 keeps the original remote Task and effect."""

import asyncio
import json
import os
from contextlib import aclosing, asynccontextmanager

import httpx
import pytest

from relf_agent import A2AClient, A2AToolSource, AgentSpec, LocalEngine, ModelResponse, Scope
from relf_agent.a2a import A2ARemoteError
from relf_agent.errors import DefinitionMismatch
from relf_agent.storage import SQLiteStore
from relf_agent.tool_sources import ToolPolicy, ToolSourceError, register_tool_source
from relf_agent.tools import ToolRegistry

from .helpers import ScriptedProvider, tool_response
from .test_a2a import make_app
from .test_a2a_v1 import AUTH, URL

RECEIPT_METHOD = "relf/GetTaskByMessage"
RECEIPT_URI = "urn:relf:a2a:message-receipts:v2"


class TraceTransport(httpx.AsyncBaseTransport):
    def __init__(self, app, *, lose_submission=False):
        self.delegate = httpx.ASGITransport(app=app)
        self.lose_submission = lose_submission
        self.posts = []

    async def handle_async_request(self, request):
        if request.method == "POST":
            method = json.loads(request.content)["method"]
            self.posts.append(
                (method, request.headers.get("A2A-Version"), request.headers.get("A2A-Extensions"))
            )
        else:
            method = None
        response = await self.delegate.handle_async_request(request)
        if method == "SendMessage" and self.lose_submission:
            self.lose_submission = False
            await response.aclose()
            raise httpx.ReadError("Injected delivery loss after remote response", request=request)
        return response


async def managed_registry(source):
    tools = ToolRegistry()
    await register_tool_source(
        tools,
        source,
        policies={
            "remote_agent": ToolPolicy(
                "1",
                effect="queryable_write",
                requires_approval=True,
                effect_key_argument="message_id",
                reconciler=source.reconcile,
            )
        },
    )
    return tools


def native_client(http):
    return A2AClient(URL, client=http, headers=AUTH, protocol_version="1.0", native_receipts=True)


@pytest.mark.parametrize(
    "inbox_completed", [False, True], ids=["before-complete", "after-complete"]
)
def test_native_delegation_reconciles_lost_response_across_restarts(tmp_path, inbox_completed):
    from relf_agent.handoff import SQLiteInbox

    class InterruptedInbox(SQLiteInbox):
        def complete(self, scope, envelope, result):
            raise RuntimeError("Lost response before the receiver completed its original Inbox")

    class PeerSource(A2AToolSource):
        remote_generation = "original"

        @property
        def identity(self):
            return {**super().identity, "remoteGeneration": self.remote_generation}

    async def scenario():
        parent_provider = ScriptedProvider(
            [
                tool_response("remote_agent", {"input": {"order": "A-18"}}),
                ModelResponse(output="heard"),
            ]
        )
        remote_responses = [ModelResponse(output={"reservation": "A-18"})]
        original = AgentSpec("caller", "Delegate once", ("remote_agent",))
        host_path = tmp_path / "host.db"

        app, remote, inbox = make_app(
            tmp_path,
            remote_responses,
            enable_v1_jsonrpc=True,
            enable_native_receipts=True,
            inbox_factory=None if inbox_completed else InterruptedInbox,
        )
        transport = TraceTransport(app, lose_submission=inbox_completed)
        with remote, inbox:
            async with (
                httpx.AsyncClient(transport=transport) as http,
                aclosing(native_client(http)) as client,
            ):
                source = PeerSource(client)
                with LocalEngine(
                    SQLiteStore(host_path),
                    providers={"default": parent_provider},
                    tools=await managed_registry(source),
                ) as host:
                    handle = host.submit(original, "reserve", command_id="parent")
                    first = await host.drive(handle.run_id)
                    assert first.state == "waiting_approval"
                    assert transport.posts == []
                    approval = first.pending[0]
                    host.approve(
                        handle.run_id,
                        approval["action_id"],
                        approval["digest"],
                        command_id="approve",
                    )
                    unknown = await host.drive(handle.run_id)
                    assert unknown.state == "waiting_reconciliation"
                    action = next(item for item in unknown.actions if item["kind"] == "tool")
                    effect_key = action["effect_key"]
                    assert (inbox.result(Scope(), effect_key) is not None) == inbox_completed
                    accepted = await client.get_by_message(effect_key)
                    assert accepted["status"]["state"] == "submitted"
                    assert transport.posts == [
                        ("SendMessage", "1.0", None),
                        (RECEIPT_METHOD, "1.0", RECEIPT_URI),
                    ]
                    original_task = accepted["id"]

        app, remote, inbox = make_app(
            tmp_path, remote_responses, enable_v1_jsonrpc=True, enable_native_receipts=True
        )
        transport = TraceTransport(app)
        with remote, inbox:
            assert (await remote.drive(original_task)).result == {"reservation": "A-18"}
            async with (
                httpx.AsyncClient(transport=transport) as http,
                aclosing(native_client(http)) as client,
            ):
                source = PeerSource(client)
                with LocalEngine(
                    SQLiteStore(host_path),
                    providers={"default": parent_provider},
                    tools=await managed_registry(source),
                ) as host:
                    source.remote_generation = "changed"
                    with pytest.raises(DefinitionMismatch, match="tool source changed"):
                        await host.drive(handle.run_id)
                    assert host.status(handle.run_id).state == "waiting_reconciliation"
                    assert transport.posts == []
                    source.remote_generation = "original"
                    recovered = await host.drive(handle.run_id)
                    assert recovered.state == "succeeded" and recovered.result == "heard"
                    assert any(
                        event.kind == "tool_receipt_recorded"
                        and event.data["source"] == "tool-reconciler"
                        for event in host.events(handle.run_id)
                    )
                    assert transport.posts == [(RECEIPT_METHOD, "1.0", RECEIPT_URI)]
                    assert [event.kind for event in remote.events(original_task)].count(
                        "run_submitted"
                    ) == 1
                    assert remote.providers["default"].calls == 1

    asyncio.run(scenario())


def test_native_managed_source_rejects_a_peer_without_the_receipt_contract(tmp_path):
    async def scenario():
        app, remote, inbox = make_app(tmp_path, enable_v1_jsonrpc=True)
        transport = TraceTransport(app)
        with remote, inbox:
            async with (
                httpx.AsyncClient(transport=transport) as http,
                aclosing(native_client(http)) as client,
            ):
                source = A2AToolSource(client)
                with pytest.raises(ToolSourceError, match="receipt extension"):
                    await managed_registry(source)
                assert transport.posts == []
                assert inbox.pending(Scope()) == []

    asyncio.run(scenario())


def test_context_tool_requires_explicit_context_discovery(tmp_path):
    from relf_agent import A2AContextToolSource

    async def scenario():
        app, remote, inbox = make_app(tmp_path, enable_v1_jsonrpc=True, enable_native_receipts=True)
        transport = TraceTransport(app)
        with remote, inbox:
            async with (
                httpx.AsyncClient(transport=transport) as http,
                aclosing(native_client(http)) as client,
            ):
                source = A2AContextToolSource(client)
                with pytest.raises(ToolSourceError, match="managed Context support"):
                    await managed_registry(source)
                assert transport.posts == []
                assert inbox.pending(remote.scope) == []

    asyncio.run(scenario())


@pytest.mark.parametrize("phase", ["submission", "poll", "receipt"])
def test_context_tool_declines_a_task_from_another_context(tmp_path, phase):
    from relf_agent import A2AContextToolSource, InvocationContext

    from .test_a2a import ComposedA2AClient
    from .test_a2a_context import host

    def task(context_id, *, completed):
        value = {
            "kind": "task",
            "id": "task",
            "contextId": context_id,
            "status": {"state": "completed" if completed else "working"},
        }
        if completed:
            value["artifacts"] = [
                {
                    "artifactId": "answer",
                    "parts": [{"kind": "data", "data": {"result": {"count": 1}}}],
                }
            ]
        return value

    class Peer(ComposedA2AClient):
        async def send_message(self, message_id, input, *, context_id=None):
            assert context_id == "expected"
            if phase == "poll":
                return task("expected", completed=False)
            return task("different", completed=True)

        async def get_task(self, task_id):
            return task("different", completed=True)

        async def get_by_message(self, message_id):
            assert message_id == "fixed"
            return task("different", completed=True)

    async def scenario():
        app, remote, inbox = host(tmp_path, ScriptedProvider([]), enable_native_receipts=True)
        with remote, inbox:
            async with (
                httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http,
                aclosing(native_client(http)) as client,
            ):
                source = A2AContextToolSource(Peer(client), poll_interval=0.001)
                (descriptor,) = await source.list_tools()
                ctx = InvocationContext(remote.scope, "run", "action", "attempt", "fixed", "epoch")
                arguments = {"input": {}, "context_id": "expected", "message_id": "fixed"}
                with pytest.raises(ToolSourceError, match="another Context"):
                    if phase == "receipt":
                        await source.reconcile(arguments, ctx)
                    else:
                        await source.call_tool(descriptor, arguments, ctx)

    asyncio.run(scenario())


def test_native_receipt_echo_must_match_original_message():
    async def scenario():
        async def wrong(request):
            envelope = json.loads(request.content)
            assert request.headers["A2A-Extensions"] == RECEIPT_URI
            assert envelope["method"] == RECEIPT_METHOD
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": envelope["id"],
                    "result": {"messageId": "other", "task": {}},
                },
            )

        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(wrong)) as http,
            aclosing(native_client(http)) as client,
        ):
            from relf_agent.a2a import A2AError

            with pytest.raises(A2AError, match="receipt identity"):
                await client.get_by_message("original-message")

    asyncio.run(scenario())


def test_native_receipt_scope_submission_kind_and_extension_selection(tmp_path):
    from relf_agent.handoff import SQLiteInbox
    from relf_agent.messaging import MessageEnvelope

    from .test_a2a_v1 import rpc

    async def scenario():
        class FailedCompletion(SQLiteInbox):
            def complete(self, scope, message, result):
                if message.message_id == "uncommitted-inbox":
                    raise RuntimeError("Lost acceptance response before Inbox completion")
                return super().complete(scope, message, result)

        app, remote, inbox = make_app(
            tmp_path,
            [ModelResponse(output="confirmed")],
            enable_v1_jsonrpc=True,
            enable_native_receipts=True,
            inbox_factory=FailedCompletion,
        )
        with remote, inbox:
            async with (
                httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http,
                aclosing(native_client(http)) as client,
            ):
                accepted = await client.send_message("submitted", "hello")
                foreign = MessageEnvelope("foreign", "a2a:submissions", {"input": "opaque"})
                inbox.complete(Scope("another", "owner"), foreign, {"run_id": accepted["id"]})
                wrong_kind = MessageEnvelope("answer", "a2a:native-input", {"input": "opaque"})
                inbox.complete(Scope(), wrong_kind, {"run_id": accepted["id"]})
                wrong_shape = MessageEnvelope("control", "a2a:submissions", {"input": "opaque"})
                inbox.complete(Scope(), wrong_shape, {"run_id": accepted["id"], "receipt": {}})
                for message_id in ("foreign", "answer", "control"):
                    with pytest.raises(A2ARemoteError) as missing:
                        await client.get_by_message(message_id)
                    assert missing.value.rpc_code == -32001
                activation = await rpc(http, RECEIPT_METHOD, {"messageId": "submitted"})
                assert activation.json()["error"]["code"] == -32008
                foreign_scope = await rpc(
                    http,
                    RECEIPT_METHOD,
                    {"messageId": "submitted"},
                    headers={**AUTH, "Authorization": "wrong", "A2A-Extensions": RECEIPT_URI},
                )
                assert foreign_scope.status_code == 401
                with pytest.raises(A2ARemoteError) as lost:
                    await client.send_message("uncommitted-inbox", "hello")
                assert lost.value.rpc_code == -32603
                recovered = await client.get_by_message("uncommitted-inbox")
                assert recovered["status"]["state"] == "submitted"
                assert recovered["id"] != accepted["id"]
                assert inbox.result(Scope(), "uncommitted-inbox") is None
                original = inbox.envelope(Scope(), "uncommitted-inbox")
                absent = original.payload
                absent["message"]["messageId"] = "inbox-only"
                inbox.accept(Scope(), MessageEnvelope("inbox-only", original.topic, absent))
                with pytest.raises(A2ARemoteError) as unknown:
                    await client.get_by_message("inbox-only")
                assert unknown.value.rpc_code == -32001
                assert [message.message_id for message in inbox.pending(Scope())] == [
                    "uncommitted-inbox",
                    "inbox-only",
                ]
                assert remote.providers["default"].calls == 0
                assert (await client.get_by_message("submitted"))["id"] == accepted["id"]
                assert remote.store.conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 2

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_native_receipt_preserves_public_temporal_run_after_worker_replacement(tmp_path):
    from relf_agent import A2AApplication, ToolCall, ToolSpec
    from relf_agent.errors import AuthorizationDenied
    from relf_agent.handoff import SQLiteInbox
    from relf_agent.types import InvocationContext

    from .test_temporal_deployment_public_service import public_system

    class Provider:
        identity = {"kind": "native-receipt-public-test", "version": "1"}

        async def complete(self, messages, tools):
            if messages[-1]["role"] == "tool":
                return ModelResponse(output={"handled": "original"})
            return ModelResponse(tool_calls=(ToolCall("confirm", {}, "original-call"),))

    async def confirm(arguments, context):
        return {"confirmed": True}

    async def scenario():
        tools = ToolRegistry()
        tools.register(
            ToolSpec(
                "confirm",
                "Confirm the original request",
                {"type": "object"},
                effect="read_only",
                requires_approval=True,
            ),
            confirm,
        )
        options = {"providers": {"default": Provider()}, "tools": tools}
        async with public_system(tmp_path, options=options) as system:
            database = tmp_path / "remote-inbox.sqlite"

            @asynccontextmanager
            async def application(engine, *, lose=False):
                async def auth(headers):
                    if headers.get("authorization") != AUTH["Authorization"]:
                        raise AuthorizationDenied("Rejected")
                    return system.scope

                with SQLiteInbox(database) as inbox:
                    app = A2AApplication(
                        engine_for_scope=lambda scope: engine,
                        spec=AgentSpec("peer", "Handle once", ("confirm",)),
                        inbox=inbox,
                        authenticate=auth,
                        url=URL,
                        enable_v1_jsonrpc=True,
                        enable_native_receipts=True,
                    )
                    transport = TraceTransport(app, lose_submission=lose)
                    async with (
                        httpx.AsyncClient(transport=transport) as http,
                        aclosing(native_client(http)) as client,
                    ):
                        yield client, transport

            context = InvocationContext(
                system.scope, "caller", "action", "attempt", "original-effect", "epoch"
            )
            async with (
                system.worker(),
                application(system.engine, lose=True) as (client, transport),
            ):
                source = A2AToolSource(client)
                (descriptor,) = await source.list_tools()
                with pytest.raises(ToolSourceError, match="effect outcome is unknown"):
                    await source.call_tool(
                        descriptor, {"message_id": context.effect_key, "input": {}}, context
                    )
                first = await client.get_by_message(context.effect_key)
                task_id = first["id"]
                system.targets.add(task_id)
                parked = await system.status(task_id, {"waiting_approval", "failed"})
                assert parked.state == "waiting_approval", parked
                (approval,) = parked.pending
                await system.count(1)
                assert transport.posts == [
                    ("SendMessage", "1.0", None),
                    (RECEIPT_METHOD, "1.0", RECEIPT_URI),
                ]

            replacement = system.facade()
            async with system.worker(), application(replacement) as (client, transport):
                source = A2AToolSource(client)
                await source.list_tools()
                assert await source.reconcile({}, context) is None
                approved = await replacement.approve(
                    task_id, approval["action_id"], approval["digest"], command_id="approve"
                )
                assert approved.apply_state == "applied"
                finished = await system.status(task_id, {"succeeded", "failed"})
                assert finished.state == "succeeded", finished
                assert await source.reconcile({}, context) == {
                    "task_id": task_id,
                    "state": "completed",
                    "result": {"handled": "original"},
                }
                assert transport.posts == [(RECEIPT_METHOD, "1.0", RECEIPT_URI)] * 2
                await system.count(0)
                assert await system.evidence(task_id) == 1

    asyncio.run(asyncio.wait_for(scenario(), 80))


@pytest.mark.parametrize("inbox_completed", [False, True], ids=["missing", "committed"])
@pytest.mark.parametrize("with_image", [False, True], ids=["text", "inline-image"])
def test_native_receipt_reads_original_postgres_inbox_from_another_connection(
    tmp_path, inbox_completed, with_image
):
    dsn = os.getenv("RALF_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("Set RALF_TEST_POSTGRES_DSN for real PostgreSQL")

    from relf_agent import A2AApplication, ModelCapabilities
    from relf_agent.a2a import A2AError
    from relf_agent.errors import AuthorizationDenied

    from .test_postgres_handoff import pair
    from .test_vision_inputs import vision

    class PictureProvider(ScriptedProvider):
        capabilities = ModelCapabilities(images=True)

    async def scenario():
        async with pair(dsn) as (first, second, scope):
            provider = PictureProvider([ModelResponse(output={"database": "original"})])
            request = vision() if with_image else {"input": "once"}
            with LocalEngine(
                SQLiteStore(tmp_path / "remote.db"),
                providers={"default": provider},
                tools=ToolRegistry(),
                scope=scope,
            ) as remote:

                async def auth(headers):
                    if headers.get("authorization") != AUTH["Authorization"]:
                        raise AuthorizationDenied("Rejected")
                    return scope

                def application(inbox):
                    return A2AApplication(
                        engine_for_scope=lambda scope: remote,
                        spec=AgentSpec("peer", "Handle once"),
                        inbox=inbox,
                        authenticate=auth,
                        url=URL,
                        enable_v1_jsonrpc=True,
                        enable_native_receipts=True,
                        enable_image_input=with_image,
                    )

                if not inbox_completed:

                    async def lost(scope, message, result):
                        raise RuntimeError("Lost response before the PostgreSQL Inbox completion")

                    first.complete = lost
                outgoing = TraceTransport(application(first), lose_submission=True)
                async with (
                    httpx.AsyncClient(transport=outgoing) as http,
                    aclosing(native_client(http)) as client,
                ):
                    with pytest.raises(A2AError, match="outcome may be unknown"):
                        await client.send_message("postgres-message", request)

                incoming = TraceTransport(application(second))
                async with (
                    httpx.AsyncClient(transport=incoming) as http,
                    aclosing(native_client(http)) as client,
                ):
                    assert (
                        await second.result(scope, "postgres-message") is not None
                    ) == inbox_completed
                    if with_image:
                        saved = await second.envelope(scope, "postgres-message")
                        assert set(saved.payload) == {"request_digest", "admission"}
                        assert request.images[0].data not in str(saved.payload)
                        assert request.text not in str(saved.payload)
                    initial = await client.get_by_message("postgres-message")
                    assert initial["status"]["state"] == "submitted"
                    assert (await remote.drive(initial["id"])).result == {"database": "original"}
                    completed = await client.get_by_message("postgres-message")
                    assert completed["id"] == initial["id"]
                    assert incoming.posts == [(RECEIPT_METHOD, "1.0", RECEIPT_URI)] * 2
                    assert provider.calls == 1

    asyncio.run(scenario())
