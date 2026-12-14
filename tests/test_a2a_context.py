"""A2A 1.0 context continuity uses original Session Turns and client-visible history."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import httpx
import pytest

from relf_agent import AgentSpec, LocalEngine, ModelResponse, Scope, ToolRegistry
from relf_agent.a2a import A2AApplication
from relf_agent.errors import AuthorizationDenied
from relf_agent.handoff import SQLiteInbox
from relf_agent.memory import SQLiteMemory
from relf_agent.storage import SQLiteStore

from .helpers import ScriptedProvider
from .test_a2a_v1 import message, rpc


def host(
    path, provider, *, inbox_factory=SQLiteInbox, scope=None, url="http://test/rpc", **options
):
    scope = scope or Scope()
    store = SQLiteStore(path / "runs.sqlite")
    engine = LocalEngine(
        store,
        providers={"default": provider},
        tools=ToolRegistry(),
        session_store=SQLiteMemory(store),
        scope=scope,
    )
    inbox = inbox_factory(path / "inbox.sqlite")

    async def authenticate(headers):
        if headers.get("authorization") != "Bearer trusted":
            raise AuthorizationDenied("Invalid test credential")
        return scope

    app = A2AApplication(
        engine_for_scope=lambda trusted: engine,
        inbox=inbox,
        authenticate=authenticate,
        spec=AgentSpec("context", "Retain the accepted order"),
        url=url,
        enable_v1_jsonrpc=True,
        enable_task_contexts=True,
        enable_task_listing=True,
        **options,
    )
    return app, engine, inbox


def request(command, text, *, context_id=None, history_length=None):
    params = message(text)
    params["message"]["messageId"] = command
    if context_id is not None:
        params["message"]["contextId"] = context_id
    if history_length is not None:
        params["configuration"]["historyLength"] = history_length
    return params


def test_context_continues_original_session_across_reopened_authorities(tmp_path):
    async def scenario():
        provider = ScriptedProvider(
            [ModelResponse(output="Saved order ZX-41"), ModelResponse(output="ZX-41")]
        )
        app, engine, inbox = host(tmp_path, provider)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                initial = await rpc(
                    http, "SendMessage", request("first", "My order is ZX-41", history_length=5)
                )
                first = initial.json()["result"]["task"]
                assert first["history"][0]["messageId"] == "first"
                assert first["history"][0]["role"] == "ROLE_USER"
                busy_params = request("blocked", "Not yet", context_id=first["contextId"])
                busy = await rpc(http, "SendMessage", busy_params)
                assert busy.json()["error"]["code"] == -32004
                assert (await engine.drive(first["id"])).state == "succeeded"
        finally:
            engine.close()
            inbox.close()

        app, engine, inbox = host(tmp_path, provider)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                blocked_again = await rpc(http, "SendMessage", busy_params)
                assert blocked_again.json() == busy.json()
                follow = request("second", "Which order?", context_id=first["contextId"])
                response = await rpc(http, "SendMessage", follow)
                second = response.json()["result"]["task"]
                assert second["contextId"] == first["contextId"] and second["id"] != first["id"]
                assert (await engine.drive(second["id"])).state == "succeeded"
                assert "ZX-41" in str(provider.messages[-1])
                assert provider.calls == 2
                follow["configuration"]["historyLength"] = 1
                replay = await rpc(http, "SendMessage", follow)
                original = replay.json()["result"]["task"]
                assert original["id"] == second["id"]
                assert [item["role"] for item in original["history"]] == ["ROLE_AGENT"]
                view = await rpc(http, "GetTask", {"id": second["id"], "historyLength": 8})
                task = view.json()["result"]
                assert [item["role"] for item in task["history"]] == ["ROLE_USER", "ROLE_AGENT"]
                assert {item["contextId"] for item in task["history"]} == {first["contextId"]}
                assert (
                    "history"
                    not in (
                        await rpc(http, "GetTask", {"id": second["id"], "historyLength": 0})
                    ).json()["result"]
                )
                page = await rpc(
                    http, "ListTasks", {"contextId": first["contextId"], "historyLength": 1}
                )
                assert [item["id"] for item in page.json()["result"]["tasks"]] == [
                    second["id"],
                    first["id"],
                ]
                assert all(
                    item["history"][0]["role"] == "ROLE_AGENT"
                    for item in page.json()["result"]["tasks"]
                )
                mismatch = await rpc(
                    http, "SendMessage", request("third", "Do more", context_id=second["id"])
                )
                assert mismatch.json()["error"]["code"] == -32001
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())


def test_context_recovers_original_turn_after_inbox_commit_response_is_lost(tmp_path):
    class LostInbox(SQLiteInbox):
        def complete(self, scope, message, result):
            self.accepted = result["run_id"]
            raise OSError("Simulated interruption before the original result reaches the Inbox")

    async def scenario():
        provider = ScriptedProvider([])
        params = request("original", "Remember this")
        app, engine, inbox = host(tmp_path, provider, inbox_factory=LostInbox)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                failed = await rpc(http, "SendMessage", params)
                assert failed.json()["error"]["code"] == -32603
            original = inbox.accepted
            assert engine.status(original).state == "queued"
        finally:
            engine.close()
            inbox.close()
        app, engine, inbox = host(tmp_path, provider)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                retry = await rpc(http, "SendMessage", params)
                task = retry.json()["result"]["task"]
                assert task["id"] == original and task["contextId"] == original
                assert engine.store.conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 1
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())


def test_context_id_never_routes_another_authenticated_scope(tmp_path):
    async def scenario():
        provider = ScriptedProvider([])
        app, engine, inbox = host(tmp_path, provider, scope=Scope("workspace", "owner"))
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                response = await rpc(http, "SendMessage", request("first", "Private matter"))
                context = response.json()["result"]["task"]["contextId"]
        finally:
            engine.close()
            inbox.close()
        foreign = Scope("workspace", "other")
        app, engine, inbox = host(tmp_path, provider, scope=foreign)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                denied = await rpc(
                    http, "SendMessage", request("foreign", "Try continuation", context_id=context)
                )
                assert denied.status_code == 401
                results = await rpc(http, "ListTasks", {"contextId": context, "historyLength": 2})
                assert results.json()["result"]["tasks"] == []
                assert inbox.pending(foreign) == []
        finally:
            engine.close()
            inbox.close()

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_context_continues_after_temporal_worker_restart(tmp_path):
    from temporalio.client import Client, WorkflowExecutionStatus

    from relf_agent import (
        SessionRef,
        TemporalEngine,
        TemporalRuntime,
        build_temporal_worker,
        replay_temporal_history,
    )
    from relf_agent.temporal_session_state import workflow_id

    class Provider:
        identity = {"kind": "a2a-context-probe", "version": "1"}

        async def complete(self, messages, tools):
            prompt = json.loads(messages[1]["content"])["a2a"]["message"]
            if prompt["messageId"] == "first":
                return ModelResponse(output="Saved Temporal order ZX-41")
            return ModelResponse(output={"recalled": any("ZX-41" in str(m) for m in messages[2:])})

    async def scenario():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "a2a-context-" + uuid.uuid4().hex
        scope = Scope("a2a-context", queue)
        execution = TemporalRuntime(
            providers={"default": Provider()}, tools=ToolRegistry(), enable_sessions=True
        )

        async def authenticate(headers):
            if headers.get("authorization") != "Bearer trusted":
                raise AuthorizationDenied("Rejected")
            return scope

        @asynccontextmanager
        async def application():
            engine = TemporalEngine(
                client, task_queue=queue, release=execution.manifest, scope=scope
            )
            inbox = SQLiteInbox(tmp_path / "temporal-inbox.sqlite")
            app = A2AApplication(
                engine_for_scope=lambda _: engine,
                inbox=inbox,
                authenticate=authenticate,
                spec=AgentSpec("context", "Retain the accepted order"),
                url="http://test/rpc",
                enable_v1_jsonrpc=True,
                enable_task_contexts=True,
                enable_task_listing=True,
                timeout=20,
            )
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    yield http, engine
            finally:
                inbox.close()
                await engine.aclose()

        targets = set()
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with application() as (http, engine):
                    targets.add(engine.command_registry_id)
                    initial = request("first", "My Temporal order is ZX-41")
                    initial["configuration"]["returnImmediately"] = False
                    response = await rpc(http, "SendMessage", initial)
                    assert "result" in response.json(), response.json()
                    first = response.json()["result"]["task"]
                    assert first["status"]["state"] == "TASK_STATE_COMPLETED"
                    targets.add(first["id"])
                    record = await engine.task_session_turn(first["id"])
                    ref = SessionRef.from_dict(record["session_ref"])
                    targets.add(workflow_id(ref.key))
                    session = await engine._task_session_client()
                    async with asyncio.timeout(10):
                        while (await session.status(ref)).busy:  # noqa: ASYNC110 -- original remote lane
                            await asyncio.sleep(0.05)

            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with application() as (http, engine):
                    session = await engine._task_session_client()
                    async with asyncio.timeout(10):
                        while (await session.status(ref)).busy:  # noqa: ASYNC110 -- original remote lane
                            await asyncio.sleep(0.05)
                    assert (await session.status(ref)).last_turn_seq == 1
                    follow = request("second", "Which order?", context_id=first["contextId"])
                    follow["configuration"].update(returnImmediately=False, historyLength=2)
                    response = await rpc(http, "SendMessage", follow)
                    assert "result" in response.json(), response.json()
                    second = response.json()["result"]["task"]
                    targets.add(second["id"])
                    assert second["contextId"] == first["contextId"] and second["id"] != first["id"]
                    assert second["history"][-1]["parts"] == [
                        {"data": {"result": {"recalled": True}}}
                    ]
                    page = await rpc(http, "ListTasks", {"contextId": first["contextId"]})
                    assert [item["id"] for item in page.json()["result"]["tasks"]] == [
                        second["id"],
                        first["id"],
                    ]
                    replay = await rpc(http, "SendMessage", follow)
                    assert replay.json()["result"]["task"]["id"] == second["id"]
                    for name, identity in (
                        ("session", workflow_id(ref.key)),
                        ("first", first["id"]),
                        ("second", second["id"]),
                    ):
                        original = await client.get_workflow_handle(identity).fetch_history()
                        await replay_temporal_history(original, namespace=client.namespace)
                        (tmp_path / f"{name}-history.json").write_text(original.to_json())
        finally:
            for identity in targets:
                handle = client.get_workflow_handle(identity)
                if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:
                    await handle.terminate(reason="Owned A2A Context test cleanup")

    asyncio.run(asyncio.wait_for(scenario(), 75))
