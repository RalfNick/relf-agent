"""Declared A2A tools use original approval and exact remote receipt recovery."""

import asyncio
import inspect
import json
from copy import deepcopy

import httpx
import pytest

from relf_agent import (
    A2AClient,
    ComponentRegistry,
    GraphNode,
    GraphWorkflowSpec,
    ModelResponse,
    RuntimeBuilder,
    RuntimeProfile,
    ValueRef,
)
from relf_agent.errors import DefinitionMismatch, ValidationError

from .test_a2a import make_app
from .test_a2a_native_receipts import RECEIPT_METHOD, RECEIPT_URI, TraceTransport

ENV = "RELF_TEST_DECLARED_A2A_TOKEN"


def declaration(**options):
    return {
        "adapter": "a2a",
        "config": {
            "peers": [
                {
                    "name": "inventory",
                    "url": "https://test/rpc",
                    "version": "1",
                    "bearer_token_env": ENV,
                    **options,
                }
            ]
        },
    }


def profile(tools=None):
    return RuntimeProfile(
        "inventory", "1", {}, {"tools": declaration() if tools is None else tools}
    )


def test_profile_declares_a2a_tools_as_owned_async_resources(monkeypatch, tmp_path):
    monkeypatch.setenv(ENV, "trusted")
    factory, _ = ComponentRegistry().prepare("tools", declaration())
    assert inspect.iscoroutinefunction(factory)
    database = tmp_path / "untouched.sqlite"
    with pytest.raises(ValidationError, match="abuild"):
        RuntimeBuilder().build(profile(), database)
    assert not database.exists()


def test_profile_a2a_delegation_recovers_original_task_after_cold_restart(monkeypatch, tmp_path):
    from relf_agent import a2a_tool_factories
    from relf_agent.handoff import SQLiteInbox

    class LostCompletion(SQLiteInbox):
        def complete(self, scope, envelope, result):
            accepted.append(result["run_id"])
            raise RuntimeError("Lost after original task admission")

    accepted, sockets = [], []
    responses = [ModelResponse(output={"available": 2})]
    flow = GraphWorkflowSpec(
        "inventory", [GraphNode("lookup", tool="inventory")], output=ValueRef("lookup")
    )
    monkeypatch.setenv(ENV, "trusted")
    caller_path, peer_path = tmp_path / "caller.sqlite", tmp_path / "peer"
    peer_path.mkdir()

    async def run():
        for first in (True, False):
            app, peer, inbox = make_app(
                peer_path,
                responses,
                enable_v1_jsonrpc=True,
                enable_native_receipts=True,
                inbox_factory=LostCompletion if first else None,
                url="https://test/rpc",
            )
            transport = TraceTransport(app)

            def connect(url, *, transport=transport, **options):
                connection = httpx.AsyncClient(transport=transport)
                sockets.append(connection)
                return A2AClient(url, client=connection, owns_client=True, **options)

            monkeypatch.setattr(a2a_tool_factories, "A2AClient", connect)
            with peer, inbox:
                async with await RuntimeBuilder().abuild(profile(), caller_path) as caller:
                    manifest = caller.tools.get("inventory").manifest
                    assert manifest["effect"] == "queryable_write"
                    assert manifest["requires_approval"]
                    assert "Bearer trusted" not in json.dumps(manifest)
                    if first:
                        handle = caller.submit(
                            flow, {"input": {"sku": "SKU-2"}}, command_id="start"
                        )
                        blocked = await caller.drive(handle.run_id)
                        assert blocked.state == "waiting_approval"
                        assert transport.posts == [] and peer.providers["default"].calls == 0
                        (approval,) = blocked.pending
                        caller.approve(
                            handle.run_id,
                            approval["action_id"],
                            approval["digest"],
                            command_id="approve",
                        )
                        pending = await caller.drive(handle.run_id)
                        assert pending.state == "waiting_reconciliation"
                        assert len(accepted) == 1
                        assert transport.posts == [("SendMessage", "1.0", None)]
                    else:
                        await peer.drive(accepted[0])
                        final = await caller.drive(handle.run_id)
                        assert final.state == "succeeded"
                        assert final.result == {
                            "task_id": accepted[0],
                            "state": "completed",
                            "result": {"available": 2},
                        }
                        assert transport.posts == [(RECEIPT_METHOD, "1.0", RECEIPT_URI)]
                        assert peer.providers["default"].calls == 1
                        assert (
                            peer.store.conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 1
                        )
                assert sockets[-1].is_closed

    asyncio.run(run())


@pytest.mark.parametrize(
    "change",
    [
        {"url": "file:///tmp/a2a"},
        {"url": "http://example.test/rpc"},
        {"url": "https://account@example.test/rpc"},
        {"bearer_token_env": "actual-secret-value"},
        {"bearer_token_env": "RELF_ABSENT_DECLARED_A2A_TOKEN"},
        {"version": ""},
        {"requires_approval": 1},
        {"contextual": "yes"},
        {"max_response_bytes": 512},
        {"headers": {"Authorization": "Bearer disallowed"}},
    ],
)
def test_bad_declarations_refuse_preflight_without_allocating(monkeypatch, change):
    monkeypatch.setenv(ENV, "trusted")
    monkeypatch.delenv("RELF_ABSENT_DECLARED_A2A_TOKEN", raising=False)
    with pytest.raises(ValidationError):
        ComponentRegistry().prepare("tools", declaration(**change))


def test_duplicate_peer_names_and_bundle_collisions_fail_before_discovery(monkeypatch):
    monkeypatch.setenv(ENV, "trusted")
    original = declaration()
    invalid = deepcopy(original)
    invalid["config"]["peers"].extend(original["config"]["peers"])
    registry = ComponentRegistry()
    with pytest.raises(ValidationError, match="duplicate"):
        registry.prepare("tools", invalid)
    with pytest.raises(DefinitionMismatch, match="already registered"):
        registry.prepare(
            "tools", {"adapter": "bundle", "config": {"sources": [original, original]}}
        )


def test_discovery_failure_closes_all_declared_clients(monkeypatch, tmp_path):
    from relf_agent import a2a_tool_factories
    from relf_agent.tool_sources import ToolSourceError

    monkeypatch.setenv(ENV, "trusted")
    sockets = []
    first = make_app(
        tmp_path, enable_v1_jsonrpc=True, enable_native_receipts=True, url="https://test/rpc"
    )
    other = tmp_path / "other"
    other.mkdir()
    second = make_app(other, enable_v1_jsonrpc=True, url="https://other/rpc")
    outgoing = {"https://test/rpc": first[0], "https://other/rpc": second[0]}

    def connect(url, **options):
        connection = httpx.AsyncClient(transport=httpx.ASGITransport(app=outgoing[url]))
        sockets.append(connection)
        return A2AClient(url, client=connection, owns_client=True, **options)

    monkeypatch.setattr(a2a_tool_factories, "A2AClient", connect)
    tools = declaration()
    tools["config"]["peers"].append(
        {**tools["config"]["peers"][0], "name": "other", "url": "https://other/rpc"}
    )

    async def run():
        with first[1], first[2], second[1], second[2]:
            with pytest.raises(ToolSourceError, match="receipt extension"):
                await RuntimeBuilder().abuild(profile(tools), tmp_path / "failed.sqlite")
            assert len(sockets) == 2 and all(connection.is_closed for connection in sockets)

    asyncio.run(run())


@pytest.mark.parametrize("window", ["before-completion", "after-completion"])
def test_context_tool_continues_original_turn_across_cold_restart(monkeypatch, tmp_path, window):
    from relf_agent import a2a_tool_factories
    from relf_agent.handoff import SQLiteInbox

    from .helpers import ScriptedProvider
    from .test_a2a_context import host

    class LostSecondInbox(SQLiteInbox):
        def complete(self, scope, envelope, result):
            if "contextId" in envelope.payload["message"]:
                original.append((envelope.message_id, result["run_id"]))
                raise RuntimeError("Lost before original Turn acknowledgement")
            return super().complete(scope, envelope, result)

    class Trace(TraceTransport):
        async def handle_async_request(self, request):
            if request.method == "POST":
                value = json.loads(request.content)
                if value["method"] == "SendMessage":
                    sent.append(value["params"]["message"])
            return await super().handle_async_request(request)

    original, sent = [], []
    peer_path = tmp_path / "peer"
    peer_path.mkdir()
    provider = ScriptedProvider(
        [ModelResponse(output={"saved": "SKU-42"}), ModelResponse(output={"matched": "SKU-42"})]
    )
    tool_profile = profile(declaration(url="http://127.0.0.1/rpc", contextual=True))
    definition = GraphWorkflowSpec(
        "inventory", [GraphNode("route", tool="inventory")], output=ValueRef("route")
    )
    monkeypatch.setenv(ENV, "trusted")

    async def run():
        async def wakeup(scope, run_id):
            await peer.drive(run_id)

        for first in (True, False):
            app, peer, inbox = host(
                peer_path,
                provider,
                inbox_factory=(
                    LostSecondInbox if first and window == "before-completion" else SQLiteInbox
                ),
                enable_native_receipts=True,
                wakeup=wakeup,
                url="http://127.0.0.1/rpc",
            )
            transport = Trace(app)

            def connect(url, *, transport=transport, **options):
                connection = httpx.AsyncClient(transport=transport)
                return A2AClient(url, client=connection, owns_client=True, **options)

            monkeypatch.setattr(a2a_tool_factories, "A2AClient", connect)
            with peer, inbox:
                async with await RuntimeBuilder().abuild(
                    tool_profile, tmp_path / "original.sqlite"
                ) as caller:
                    if first:

                        async def approve(command, input):
                            handle = caller.submit(definition, input, command_id=command)
                            paused = await caller.drive(handle.run_id)
                            assert paused.state == "waiting_approval"
                            (review,) = paused.pending
                            caller.approve(
                                handle.run_id,
                                review["action_id"],
                                review["digest"],
                                command_id=f"approve-{command}",
                            )
                            return handle

                        first_run = await approve("remember", {"input": "Remember SKU-42"})
                        initial = await caller.drive(first_run.run_id)
                        assert initial.state == "succeeded", initial
                        context = initial.result["context_id"]
                        assert context == initial.result["task_id"]
                        transport.posts.clear()
                        transport.lose_submission = window == "after-completion"
                        follow = await approve(
                            "recall", {"input": "What is it?", "context_id": context}
                        )
                        assert transport.posts == []
                        unknown = await caller.drive(follow.run_id)
                        assert unknown.state == "waiting_reconciliation", unknown
                        assert transport.posts == [("SendMessage", "1.0", None)]
                        assert sent[1]["contextId"] == context
                        if window == "after-completion":
                            message_id = sent[1]["messageId"]
                            original.append(
                                (message_id, inbox.result(peer.scope, message_id)["run_id"])
                            )
                    else:
                        ((message_id, task_id),) = original
                        assert (inbox.result(peer.scope, message_id) is not None) == (
                            window == "after-completion"
                        )
                        if window == "before-completion":
                            assert (await peer.drive(task_id)).state == "succeeded"
                        resumed = await caller.drive(follow.run_id)
                        assert resumed.state == "succeeded", resumed
                        assert resumed.result == {
                            "task_id": task_id,
                            "context_id": context,
                            "state": "completed",
                            "result": {"matched": "SKU-42"},
                        }
                        assert task_id != context
                        expected = {"run_id": task_id} if window == "after-completion" else None
                        assert inbox.result(peer.scope, message_id) == expected
                        assert transport.posts == [(RECEIPT_METHOD, "1.0", RECEIPT_URI)]
                        assert provider.calls == 2 and "SKU-42" in str(provider.messages[-1])
                        assert (
                            peer.store.conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 2
                        )
        assert len(sent) == 2 and "contextId" not in sent[0]

    asyncio.run(run())
