"""Scoped inspection of the original node adoption over HTTP."""

import asyncio
import json
import os
import uuid
from contextlib import aclosing, asynccontextmanager
from dataclasses import replace

import httpx
import pytest

import relf_agent as r
from relf_agent.a2a import A2AError, A2ARemoteError
from relf_agent.errors import AuthorizationDenied, ValidationError
from relf_agent.runtime_router import ProfiledEngine

from .test_a2a_workflow_progress import PRIVATE, URL, definition

METHOD = "tasks/nodeCheckpoint"
EXTENSION = "urn:ralf:a2a:node-checkpoint:v1"


@asynccontextmanager
async def remote(engine, graph, inbox, *, enabled=True, response_limit=2048):
    audit = r.ServiceAudit()

    async def authenticate(headers):
        identity = headers.get("authorization")
        if identity == "Bearer owner":
            return engine.scope
        if identity == "Bearer other":
            return r.Scope("other", "operator")
        raise AuthorizationDenied("Original Scope required")

    async def wakeup(*args):
        raise AssertionError("Observation must not wake the Run")

    app = r.A2AApplication(
        engine_for_scope=lambda scope: engine,
        inbox=inbox,
        spec=graph,
        authenticate=authenticate,
        wakeup=wakeup,
        url=URL,
        max_response_bytes=response_limit,
        enable_node_checkpoints=enabled,
        audit=audit,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
        async with aclosing(
            r.A2AClient(URL, client=http, headers={"Authorization": "Bearer owner"})
        ) as client:
            yield client, http, audit


async def raw(http, params, identity="owner"):
    return await http.post(
        URL,
        headers={"Authorization": f"Bearer {identity}"},
        json={"jsonrpc": "2.0", "id": 1, "method": METHOD, "params": params},
    )


def test_local_adoption_is_scoped_and_survives_reconnect(tmp_path, monkeypatch):
    async def scenario():
        calls = []
        graph, tools = definition(calls)
        database = tmp_path / "runs.sqlite"

        def local():
            return r.LocalEngine(r.SQLiteStore(database), providers={}, tools=tools)

        with local() as engine, r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            run_id = engine.submit(graph, {"private": PRIVATE}, command_id="go").run_id
            pending = (await engine.drive(run_id)).pending[0]
            async with remote(engine, graph, inbox) as (client, _, _):
                with pytest.raises(A2ARemoteError) as unavailable:
                    await client.get_node_checkpoint(run_id, "read")
                assert unavailable.value.rpc_code == -32001
            engine.approve(run_id, pending["action_id"], pending["digest"], command_id="approve")
            assert (await engine.drive(run_id)).result == 7
            expected = engine.node_checkpoint(run_id, "read")
            before = engine.events(run_id)
        with local() as engine, r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with remote(engine, graph, inbox, enabled=False) as (client, _, _):
                card = await client.discover()
                assert all(row["uri"] != EXTENSION for row in card["capabilities"]["extensions"])
                with pytest.raises(A2ARemoteError) as unsupported:
                    await client.get_node_checkpoint(run_id, "read")
                assert unsupported.value.rpc_code == -32601
            async with remote(engine, graph, inbox) as (client, http, audit):
                card = await client.discover()
                assert any(row["uri"] == EXTENSION for row in card["capabilities"]["extensions"])
                assert await client.get_node_checkpoint(run_id, "read") == expected
                params = {"id": run_id, "nodeId": "read"}
                reply = await raw(http, params)
                assert PRIVATE not in reply.text and "result" in reply.json()
                denied = await raw(http, params, "other")
                assert denied.status_code == 401 and run_id not in denied.text
                for updates in ({"scope": {}}, {"planRevision": None}, {"planRevision": True}):
                    assert (await raw(http, {**params, **updates})).json()["error"][
                        "code"
                    ] == -32602
                with pytest.raises(ValidationError):
                    await client.get_node_checkpoint(run_id, "../read")
                with pytest.raises(A2ARemoteError) as missing:
                    await client.get_node_checkpoint(run_id, "read", plan_revision=0)
                assert missing.value.rpc_code == -32001
                assert [(row.operation, row.outcome) for row in audit.sink.records][:3] == [
                    (METHOD, "rpc_ok"),
                    (METHOD, "rpc_ok"),
                    (METHOD, "unauthorized"),
                ]
                with monkeypatch.context() as patch:

                    def foreign(*args, **kwargs):
                        return replace(expected, run_id="foreign")

                    patch.setattr(engine, "node_checkpoint", foreign)
                    error = (await raw(http, params)).json()["error"]
                    assert error["code"] == -32602 and "foreign" not in error["message"]
            assert engine.events(run_id) == before and calls == ["read"]

    asyncio.run(scenario())


@pytest.mark.parametrize("foreign", ["task", "run", "node", "revision"])
def test_client_refuses_checkpoint_for_a_different_target(tmp_path, foreign):
    async def scenario():
        graph = r.GraphWorkflowSpec("echo", [r.GraphNode("echo", transform="identity")])
        with (
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"), providers={}, tools=r.ToolRegistry()
            ) as engine,
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
        ):
            run_id = engine.submit(graph, {}, command_id="go").run_id
            assert (await engine.drive(run_id)).state == "succeeded"
            async with remote(engine, graph, inbox) as (_, http, _):
                wire = (await raw(http, {"id": run_id, "nodeId": "echo"})).json()["result"]

        if foreign == "task":
            wire["taskId"] = "foreign"
        elif foreign == "run":
            wire["checkpoint"]["snapshot"]["progress"]["run_id"] = "foreign"
        elif foreign == "node":
            wire["checkpoint"]["changes"][0]["node_id"] = "foreign"
        else:
            wire["checkpoint"]["snapshot"]["progress"].update(kind="dynamic", plan_revision=0)
            wire["checkpoint"]["changes"][0]["plan_revision"] = 0

        def reply(request):
            request_id = json.loads(request.content)["id"]
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": request_id, "result": wire})

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http:
            async with aclosing(r.A2AClient(URL, client=http)) as client:
                with pytest.raises(A2AError, match="invalid Workflow node checkpoint"):
                    await client.get_node_checkpoint(run_id, "echo")

    asyncio.run(scenario())


def test_checkpoint_obeys_the_existing_response_limit(tmp_path):
    async def scenario():
        graph = r.GraphWorkflowSpec(
            "wide",
            [r.GraphNode(f"node_{index}", transform="identity") for index in range(24)],
        )
        with (
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"), providers={}, tools=r.ToolRegistry()
            ) as engine,
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
        ):
            run_id = engine.submit(graph, {}, command_id="go", budget=64).run_id
            assert (await engine.drive(run_id)).state == "succeeded"
            assert engine.node_checkpoint(run_id, "node_23").run_id == run_id
            async with remote(engine, graph, inbox) as (client, _, _):
                with pytest.raises(A2ARemoteError) as oversized:
                    await client.get_node_checkpoint(run_id, "node_23")
                assert oversized.value.rpc_code == -32603

    asyncio.run(scenario())


def test_profiled_reader_serves_dynamic_revision_without_building_runtime(tmp_path):
    async def scenario():
        graph = r.GraphWorkflowSpec(
            "echo", [r.GraphNode("echo", transform="identity")], output=r.ValueRef("echo")
        )
        flow = r.DynamicWorkflowSpec("dynamic-echo", {"echo": graph}, plan_mode="dag")
        database = tmp_path / "dynamic.sqlite"
        with r.LocalEngine(r.SQLiteStore(database), providers={}, tools=r.ToolRegistry()) as local:
            run_id = local.submit(flow, {"answer": 7}, command_id="submit").run_id
            assert (await local.drive(run_id)).result == {"answer": 7}
            expected = local.node_checkpoint(run_id, "step-0", plan_revision=0)

        class UnusedBuilder:
            def build(self, *args, **kwargs):
                raise AssertionError("Adopted checkpoints require no runtime construction")

        with (
            ProfiledEngine(r.RuntimeCatalog(), database, builder=UnusedBuilder()) as engine,
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
        ):
            async with remote(engine, flow, inbox) as (client, _, _):
                assert (
                    await client.get_node_checkpoint(run_id, "step-0", plan_revision=0) == expected
                )
                for revision in (None, 1):
                    with pytest.raises(A2ARemoteError) as missing:
                        await client.get_node_checkpoint(run_id, "step-0", plan_revision=revision)
                    assert missing.value.rpc_code == -32001

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_checkpoint_reconnect_reads_original_history(tmp_path, monkeypatch):
    from temporalio.client import Client

    async def scenario():
        calls = []
        graph, tools = definition(calls)
        flow = r.DynamicWorkflowSpec(
            "dynamic-read", {"read": graph}, plan_mode="dag", child_budget=10
        )
        execution = r.TemporalRuntime(providers={}, tools=tools, enable_workflow_tools=True)
        temporal = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "a2a-node-checkpoint-" + uuid.uuid4().hex
        scope = r.Scope("a2a-node-checkpoint", queue)
        engine = r.TemporalEngine(
            temporal, task_queue=queue, release=execution.orchestration_release, scope=scope
        )
        try:
            async with r.build_temporal_worker(temporal, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.submit(flow, {}, command_id="submit", budget=24)
                    (control,) = (await handle.wait_for_control(wait_timeout=20)).controls
                    owner = await host.aattach(r.RunRef.from_dict(control["ref"]))
                    await owner.approve(
                        control["action_id"], control["digest"], command_id="approve"
                    )
                    result = await handle.wait(wait_timeout=20, terminal_only=True)
                    assert result.snapshot.result == 7
                    expected = await handle.node_checkpoint("step-0", plan_revision=0)
                    ref = handle.ref
            async with r.build_temporal_worker(temporal, task_queue=queue, runtime=execution):
                seen = []
                query = engine._view

                async def track(run_id, kind, **options):
                    seen.append((run_id, kind))
                    return await query(run_id, kind, **options)

                with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
                    async with remote(engine, flow, inbox) as (observer, _, _):
                        with monkeypatch.context() as patch:
                            patch.setattr(engine, "_view", track)
                            actual = await observer.get_node_checkpoint(
                                ref.run_id, "step-0", plan_revision=0
                            )
                assert actual == expected and calls == ["read"]
                assert seen == [(ref.run_id, "node_checkpoint")]
                history = await temporal.get_workflow_handle(ref.run_id).fetch_history()
                (tmp_path / "a2a-node-checkpoint.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=temporal.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 60))
