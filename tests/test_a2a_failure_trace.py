"""The optional HTTP observer returns the original, scoped failure evidence."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from dataclasses import asdict, replace

import httpx
import pytest

import relf_agent as r
from relf_agent.a2a import A2AError, A2ARemoteError
from relf_agent.errors import AuthorizationDenied

from .test_node_input_schema import managed_graph

EXTENSION = "urn:ralf:a2a:failure-trace:v1"
METHOD = "tasks/failureTrace"
PRIVATE = "do-not-expose-the-original-task"


@asynccontextmanager
async def remote(engine, spec, inbox, *, enabled=True):
    audit = r.ServiceAudit()

    async def authenticate(headers):
        if headers.get("authorization") == "Bearer owner":
            return engine.scope
        if headers.get("authorization") == "Bearer other":
            return r.Scope("other", "other")
        raise AuthorizationDenied("No credentials")

    app = r.A2AApplication(
        engine_for_scope=lambda scope: engine,
        inbox=inbox,
        spec=spec,
        authenticate=authenticate,
        url="http://test/rpc",
        enable_failure_trace=enabled,
        audit=audit,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
        client = r.A2AClient(
            "http://test/rpc", client=http, headers={"Authorization": "Bearer owner"}
        )
        try:
            yield client, http, audit
        finally:
            await client.aclose()


def assert_nested_failure(response, task_id):
    assert response["taskId"] == task_id
    root, child = response["failures"]
    assert root == {
        "taskId": task_id,
        "path": [task_id],
        "state": "failed",
        "code": "child_run_failed",
        "callId": None,
        "member": None,
        "rejectedActionIds": [],
    }
    assert child["path"] == [task_id, child["taskId"]]
    assert (child["member"], child["nodeId"], child["stage"]) == ("worker", "checked", "binding")
    assert child["code"] == "validation_error"
    assert child["rejectedActionIds"] == []
    assert PRIVATE not in json.dumps(response)
    assert "authority_locator" not in json.dumps(response)
    return child["taskId"]


def test_local_http_failure_trace_survives_host_restart_and_scopes_reads(tmp_path):
    leaf, nodes = managed_graph(1)
    spec = r.TeamSpec("root", {"worker": leaf})
    path = tmp_path / "runs.sqlite"

    def engine():
        return r.LocalEngine(
            r.SQLiteStore(path), providers={}, tools=r.ToolRegistry(), workflow_executors=nodes
        )

    async def exercise():
        with engine() as host:
            root = host.submit(spec, PRIVATE, command_id="bad")
            waiting = host.submit(spec, PRIVATE, command_id="queued")
            assert (await host.drive(root.run_id)).state == "failed"
        with engine() as host, r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            before = host.events(root.run_id)
            async with remote(host, spec, inbox) as (client, http, audit):
                assert EXTENSION in {
                    e["uri"] for e in (await client.discover())["capabilities"]["extensions"]
                }
                before_trace = await client.get_failure_trace(root.run_id)
                owner = assert_nested_failure(before_trace, root.run_id)
                assert (await client.get_failure_trace(owner))["failures"][0]["nodeId"] == "checked"
                assert await client.get_failure_trace(waiting.run_id) == {
                    "taskId": waiting.run_id,
                    "failures": [],
                }
                retry = await client.get_failure_trace(root.run_id)
                assert retry == before_trace
                response = await http.post(
                    "http://test/rpc",
                    headers={"Authorization": "Bearer other"},
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": METHOD,
                        "params": {"id": root.run_id},
                    },
                )
                assert response.status_code == 401
                assert root.run_id not in response.text and owner not in response.text
                assert audit.sink.records[-1].outcome == "unauthorized"
                assert any(
                    row.operation == METHOD and row.outcome == "rpc_ok"
                    for row in audit.sink.records
                )
                recorded = json.dumps([asdict(row) for row in audit.sink.records])
                assert (
                    root.run_id not in recorded
                    and owner not in recorded
                    and PRIVATE not in recorded
                )
            assert host.events(root.run_id) == before
            assert host.status(waiting.run_id).state == "queued"
            async with remote(host, spec, inbox, enabled=False) as (client, _, _):
                assert EXTENSION not in {
                    e["uri"] for e in (await client.discover())["capabilities"]["extensions"]
                }
                with pytest.raises(A2ARemoteError) as err:
                    await client.get_failure_trace(root.run_id)
                assert err.value.rpc_code == -32601

    asyncio.run(exercise())


def remote_record(task_id="original"):
    return {
        "taskId": task_id,
        "path": [task_id],
        "state": "failed",
        "code": "validation_error",
        "callId": None,
        "member": None,
        "rejectedActionIds": [],
        "nodeId": "check",
        "stage": "schema",
    }


def test_failure_trace_rejects_child_from_another_original_parent(tmp_path):
    leaf, nodes = managed_graph(1)
    spec = r.TeamSpec("root", {"worker": leaf})

    async def exercise():
        with (
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"),
                providers={},
                tools=r.ToolRegistry(),
                workflow_executors=nodes,
            ) as host,
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
        ):
            first = host.submit(spec, PRIVATE, command_id="first").run_id
            other = host.submit(spec, "another task", command_id="other").run_id
            assert (await host.drive(first)).state == (await host.drive(other)).state == "failed"
            original = host.diagnostics
            foreign = original(other).workflow["children"][0]

            def unrelated_child(run_id):
                details = original(run_id)
                if run_id == first:
                    details = replace(details, workflow={**details.workflow, "children": [foreign]})
                return details

            host.diagnostics = unrelated_child
            async with remote(host, spec, inbox) as (client, _, _):
                with pytest.raises(A2ARemoteError) as error:
                    await client.get_failure_trace(first)
                assert error.value.rpc_code == -32603

    asyncio.run(exercise())


def test_failure_trace_reports_original_denied_action_without_tool_arguments(tmp_path):
    class Provider:
        identity = {"kind": "failure-trace-approval", "version": "1"}

        async def complete(self, messages, tools):
            return r.ModelResponse(tool_calls=(r.ToolCall("write", {"private": PRIVATE}),))

    calls = []
    tools = r.ToolRegistry()
    tools.register(
        r.ToolSpec(
            "write", "Write only after approval", {"type": "object"}, requires_approval=True
        ),
        lambda arguments, context: calls.append(arguments),
    )
    spec = r.AgentSpec("writer", "Request the write", ("write",))

    async def exercise():
        with (
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "approval.sqlite"),
                providers={"default": Provider()},
                tools=tools,
            ) as host,
            r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
        ):
            run_id = host.submit(spec, PRIVATE, command_id="bad").run_id
            (action,) = (await host.drive(run_id)).pending
            host.approve(
                run_id, action["action_id"], action["digest"], command_id="deny", approved=False
            )
            assert (await host.drive(run_id)).state == "failed"
            async with remote(host, spec, inbox) as (client, _, _):
                trace = await client.get_failure_trace(run_id)
                (failure,) = trace["failures"]
                assert failure["code"] == "approval_rejected"
                assert failure["rejectedActionIds"] == [action["action_id"]]
                assert PRIVATE not in json.dumps(trace)
                assert calls == []

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "rows",
    [
        [remote_record("elsewhere")],
        [remote_record() | {"state": "running"}],
        [remote_record() | {"details": "must not pass"}],
        [remote_record() | {"stage": "unverified"}],
        [remote_record() | {"rejectedActionIds": ["attached"]}],
        [remote_record(), remote_record()],
        [
            remote_record(),
            remote_record("child")
            | {"path": ["original", "orphan", "child"], "callId": "call", "member": "worker"},
        ],
        [
            remote_record(),
            remote_record("child")
            | {"path": ["original", "child"], "callId": "call", "member": "worker"},
        ],
    ],
)
def test_client_rejects_unbound_or_malformed_trace(rows):
    def reply(request):
        body = json.loads(request.content)
        assert body["method"] == METHOD
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": {"taskId": "original", "failures": rows},
            },
        )

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http:
            client = r.A2AClient("http://test/rpc", client=http)
            with pytest.raises(A2AError, match="invalid failure trace"):
                await client.get_failure_trace("original")
            await client.aclose()

    asyncio.run(exercise())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_http_failure_trace_reads_original_child_after_worker_restart(tmp_path):
    from .test_temporal_workflow_node_sessions import host

    leaf, nodes = managed_graph(1)
    spec = r.TeamSpec("root", {"worker": leaf})
    options = {"providers": {}, "tools": r.ToolRegistry(), "workflow_executors": nodes}

    async def exercise():
        async with host(tmp_path, "ordinary", options) as (temporal, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                run = await runtime.submit(spec, PRIVATE, command_id="original")
                assert (
                    await run.wait(wait_timeout=35, terminal_only=True)
                ).snapshot.state == "failed"
                ref = run.ref
            async with worker():
                with r.SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
                    async with remote(engine, spec, inbox) as (client, _, _):
                        observed = await client.get_failure_trace(ref.run_id)
                        owner = assert_nested_failure(observed, ref.run_id)
                        assert await client.get_failure_trace(ref.run_id) == observed
                for name, identity in (("parent", ref.run_id), ("child", owner)):
                    history = await temporal.get_workflow_handle(identity).fetch_history()
                    (tmp_path / (name + "-remote-failure.json")).write_text(
                        history.to_json(), encoding="utf-8"
                    )
                    await r.replay_temporal_history(history, namespace=temporal.namespace)

    asyncio.run(asyncio.wait_for(exercise(), 130))
