"""The opted-in HTTP view reads the original graph without driving it."""

import asyncio
import json
import os
import uuid
from contextlib import aclosing, asynccontextmanager
from dataclasses import asdict

import httpx
import pytest

import relf_agent as r
from relf_agent.a2a import A2AError, A2ARemoteError
from relf_agent.errors import AuthorizationDenied

URL = "http://test/rpc"
METHOD = "tasks/workflowProgress"
EXTENSION = "urn:ralf:a2a:workflow-progress:v1"
PRIVATE = "synthetic-unpublished-receipt/" * 4096


def definition(calls):
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True)
    async def read():
        calls.append("read")
        return {"answer": 7, "internal": PRIVATE}

    tools.project_output("read", r.ToolOutputPolicy(projection=r.ValueRef(path=("answer",))))
    graph = r.GraphWorkflowSpec(
        "short",
        [r.GraphNode("read", tool="read", input=r.Literal({}))],
        output=r.ValueRef("read"),
    )
    return graph, tools


@asynccontextmanager
async def remote(engine, spec, inbox, *, enabled=True):
    audit = r.ServiceAudit()

    async def authenticate(headers):
        if headers.get("authorization") == "Bearer owner":
            return engine.scope
        if headers.get("authorization") == "Bearer other":
            return r.Scope("other", "operator")
        raise AuthorizationDenied("No original Scope")

    async def wakeup(*args):
        raise AssertionError("Progress must not wake the Run")

    app = r.A2AApplication(
        engine_for_scope=lambda scope: engine,
        inbox=inbox,
        spec=spec,
        authenticate=authenticate,
        wakeup=wakeup,
        url=URL,
        enable_workflow_progress=enabled,
        max_response_bytes=2048,
        audit=audit,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
        client = r.A2AClient(URL, client=http, headers={"Authorization": "Bearer owner"})
        async with aclosing(client):
            yield client, http, audit


def test_local_progress_opt_in_scope_bounds_and_cold_resume(tmp_path):
    async def scenario():
        calls = []
        graph, tools = definition(calls)
        database = tmp_path / "run.sqlite"

        def local():
            return r.LocalEngine(r.SQLiteStore(database), providers={}, tools=tools)

        with local() as engine, r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            handle = engine.submit(graph, {"private": PRIVATE}, command_id="go")
            run_id = handle.run_id
            pending = (await engine.drive(run_id)).pending[0]
            before = engine.events(run_id)
            async with remote(engine, graph, inbox, enabled=False) as (client, _, _):
                assert EXTENSION not in {
                    row["uri"] for row in (await client.discover())["capabilities"]["extensions"]
                }
                with pytest.raises(A2ARemoteError) as disabled:
                    await client.get_workflow_progress(run_id)
                assert disabled.value.rpc_code == -32601
            async with remote(engine, graph, inbox) as (client, http, audit):
                assert EXTENSION in {
                    row["uri"] for row in (await client.discover())["capabilities"]["extensions"]
                }
                progress = await client.get_workflow_progress(run_id)
                assert progress.run_id == run_id and progress.nodes[0].state == "waiting_approval"
                assert await client.get_workflow_progress(run_id) == progress
                with pytest.raises(A2ARemoteError) as missing:
                    await client.get_workflow_progress("missing")
                assert missing.value.rpc_code == -32001
                denied = await http.post(
                    URL,
                    headers={"Authorization": "Bearer other"},
                    json={"jsonrpc": "2.0", "id": 1, "method": METHOD, "params": {"id": run_id}},
                )
                assert denied.status_code == 401 and run_id not in denied.text
                invalid = await http.post(
                    URL,
                    headers={"Authorization": "Bearer owner"},
                    json={
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": METHOD,
                        "params": {"id": run_id, "scope": {}},
                    },
                )
                assert invalid.json()["error"]["code"] == -32602
                assert [(row.operation, row.outcome) for row in audit.sink.records] == [
                    (METHOD, "rpc_ok"),
                    (METHOD, "rpc_ok"),
                    (METHOD, "not_found"),
                    (METHOD, "unauthorized"),
                    (METHOD, "invalid_request"),
                ]
                assert run_id not in json.dumps([asdict(row) for row in audit.sink.records])
            assert engine.events(run_id) == before and not calls
        with local() as engine, r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            engine.approve(run_id, pending["action_id"], pending["digest"], command_id="approve")
            assert (await engine.drive(run_id)).result == 7
            async with remote(engine, graph, inbox) as (client, _, _):
                finished = await client.get_workflow_progress(run_id)
                assert finished.nodes[0].state == "completed"
                assert len(json.dumps(finished.to_dict()).encode("utf-8")) < 2048
                assert PRIVATE not in json.dumps(finished.to_dict())
            assert calls == ["read"]

    asyncio.run(scenario())


def test_progress_obeys_the_existing_response_limit(tmp_path):
    async def scenario():
        spec = r.GraphWorkflowSpec(
            "wide",
            [r.GraphNode(f"node_{index}", transform="identity") for index in range(24)],
        )
        with (
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "wide.sqlite"), providers={}, tools=r.ToolRegistry()
            ) as engine,
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
        ):
            handle = engine.submit(spec, {}, command_id="go")
            async with remote(engine, spec, inbox) as (client, _, _):
                with pytest.raises(A2ARemoteError) as limit:
                    await client.get_workflow_progress(handle.run_id)
                assert limit.value.rpc_code == -32603
            assert engine.status(handle.run_id).state == "queued"

    asyncio.run(scenario())


@pytest.mark.parametrize("bad_id", ["task", "progress"])
def test_client_rejects_foreign_progress(bad_id):
    async def scenario():
        def reply(request):
            body = json.loads(request.content)
            assert body["method"] == METHOD
            progress = r.WorkflowProgress(
                "foreign" if bad_id == "progress" else "original",
                "graph",
                "queued",
                0,
                None,
                (
                    r.WorkflowNodeProgress(
                        "read", "pending", (), None, None, None, None, None, None
                    ),
                ),
            )
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {
                        "taskId": "foreign" if bad_id == "task" else "original",
                        "progress": progress.to_dict(),
                    },
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http:
            async with aclosing(r.A2AClient(URL, client=http)) as client:
                with pytest.raises(A2AError, match="invalid Workflow progress"):
                    await client.get_workflow_progress("original")

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_progress_uses_one_query_after_worker_replacement(tmp_path, monkeypatch):
    from temporalio.client import Client

    async def scenario():
        calls = []
        graph, tools = definition(calls)
        execution = r.TemporalRuntime(providers={}, tools=tools, enable_workflow_tools=True)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "a2a-workflow-progress-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("a2a-workflow-progress", queue),
            activity_timeout=4,
        )
        with r.SQLiteInbox(tmp_path / "temporal-inbox.sqlite") as inbox:
            try:
                async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as host:
                        handle = await host.submit(graph, {}, command_id="submit", budget=8)
                        waiting = await handle.wait_for_control(wait_timeout=12)
                        (control,) = waiting.controls
                        ref = handle.ref
                        async with remote(engine, graph, inbox) as (observer, _, _):
                            progress = await observer.get_workflow_progress(ref.run_id)
                            assert progress.nodes[0].owner_run_id == control["ref"]["run_id"]
                            assert not calls
                async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as host:
                        handle = await host.aattach(ref)
                        owner = await host.aattach(r.RunRef.from_dict(control["ref"]))
                        arguments = (control["action_id"], control["digest"])
                        original = await owner.approve(*arguments, command_id="approve")
                        assert await owner.approve(*arguments, command_id="approve") == original
                        assert (
                            await handle.wait(wait_timeout=15, terminal_only=True)
                        ).snapshot.result == 7
                        seen = []
                        query = engine._view

                        async def track(run_id, kind, **options):
                            seen.append(kind)
                            return await query(run_id, kind, **options)

                        async with remote(engine, graph, inbox) as (observer, _, _):
                            with monkeypatch.context() as patch:
                                patch.setattr(engine, "_view", track)
                                progress = await observer.get_workflow_progress(ref.run_id)
                            assert progress == await handle.workflow_progress()
                            assert progress.nodes[0].state == "completed"
                            assert seen == ["status"] and calls == ["read"]
            finally:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 45))
