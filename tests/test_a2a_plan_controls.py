"""Original DAG revisions and patch receipts can cross an opted-in A2A host."""

import asyncio
import json
import os
from contextlib import aclosing, asynccontextmanager, closing
from dataclasses import asdict

import httpx
import pytest

import relf_agent as r
from relf_agent.a2a import A2ARemoteError
from relf_agent.errors import AuthorizationDenied, DefinitionMismatch

from .test_a2a_run_controls import raw
from .test_dynamic_human_workflow import definition as dynamic_definition
from .test_dynamic_human_workflow import patch as dynamic_patch
from .test_temporal_workflow_node_sessions import host
from .test_workflow_human_input_node import PROMPT

URL = "http://test/rpc"
EXTENSION = "urn:ralf:a2a:workflow-plan:v1"
READ, PATCH = "tasks/planRevision", "tasks/patchPlan"


def bind_a2a_input(proposal):
    value = proposal.to_dict()
    first = r.DAGNode(
        "step-0", "ask", input=r.ValueRef(path=("a2a", "message", "parts", 0, "data", "input"))
    )
    value["nodes"][0] = first.to_dict()
    return r.DAGProposal.from_dict(value)


class MessagePlanner:
    identity = {"kind": "a2a-warehouse-plan", "version": "1"}

    async def plan(self, request, caller):
        return bind_a2a_input(await r.RuleDAGPlanner().plan(request, caller))


def definition(operations):
    spec, tools = dynamic_definition(operations)
    return r.DynamicWorkflowSpec.from_dict({**spec.to_dict(), "planner": "a2a-warehouse"}), tools


def patch():
    return bind_a2a_input(dynamic_patch())


class DropPatchResponse(httpx.ASGITransport):
    async def handle_async_request(self, request):
        value = await super().handle_async_request(request)
        if request.method == "POST" and json.loads(request.content)["method"] == PATCH:
            data = await value.aread()
            assert "result" in json.loads(data)
            await value.aclose()
            raise httpx.ReadError("synthetic lost patch response", request=request)
        return value


async def edit(client, task_id, *, command="edit", expected=0, proposal=None):
    return await client.patch_plan(
        task_id,
        patch() if proposal is None else proposal,
        expected_plan_revision=expected,
        command_id=command,
    )


@asynccontextmanager
async def remote(engine, spec, inbox, *, read=True, write=True, drop_patch=False, owned=False):
    scope = engine.scope

    async def authenticate(headers):
        identity = headers.get("authorization")
        if identity == "Bearer owner":
            return scope
        if identity == "Bearer other":
            return r.Scope("other", "dispatcher")
        raise AuthorizationDenied("Original Scope required")

    audit = r.ServiceAudit()
    options = dict(
        inbox=inbox,
        spec=spec,
        authenticate=authenticate,
        url=URL,
        enable_user_input=True,
        enable_run_controls=True,
        enable_plan_revision=read,
        enable_plan_patches=write,
        audit=audit,
    )
    if owned:
        app = r.LocalA2AService(engine=engine, **options)
    else:
        app = r.A2AApplication(engine_for_scope=lambda _: engine, **options)
    transport = (DropPatchResponse if drop_patch else httpx.ASGITransport)(app=app)
    try:
        async with httpx.AsyncClient(transport=transport) as http:
            client = r.A2AClient(URL, client=http, headers={"Authorization": "Bearer owner"})
            try:
                yield client, http, audit
            finally:
                await client.aclose()
    finally:
        if owned:
            try:
                # A graceful reconnect first lets active drives park at the input
                # boundary. Closing an owned service with active drives cancels them.
                async with asyncio.timeout(25):
                    while app._active:
                        await asyncio.gather(*tuple(app._active.values()))
                        # A completed gather can finish inline. Give the service's
                        # done callbacks a chance to retire those drives.
                        await asyncio.sleep(0)
            finally:
                await app.aclose()


@asynccontextmanager
async def temporal_remote(engine, spec, path):
    with closing(r.SQLiteInbox(path)) as inbox:
        async with remote(engine, spec, inbox) as (client, _, _):
            yield client


async def pending(client, scope, task_id):
    result = await client.wait_for_control(task_id, scope=scope, wait_timeout=25)
    assert result.wait_reason == "control_available", result
    (target,) = result.interaction["controls"]
    assert target["kind"] == "input" and target["request"]["prompt"] == PROMPT
    return target


async def finish(client, task_id, question):
    await client.send_input(
        question["ownerTaskId"],
        question["request"]["pending_id"],
        question["request"]["target_digest"],
        "west",
        command_id="answer",
    )
    async with asyncio.timeout(25):
        while True:
            task = await client.get_task(task_id)
            if task["status"]["state"] == "completed":
                break
            assert task["status"]["state"] not in {"failed", "canceled"}, task
            await asyncio.sleep(0.025)
    assert task["artifacts"][0]["parts"][0]["data"]["result"] == {"destination": "WEST"}


def test_local_a2a_recovers_lost_patch_response_and_original_question(tmp_path):
    async def scenario():
        operations = []
        spec, tools = definition(operations)

        def engine():
            return r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"),
                providers={},
                tools=tools,
                planners={"a2a-warehouse": MessagePlanner()},
            )

        def inbox():
            return r.SQLiteInbox(tmp_path / "inbox.sqlite")

        authority = engine()
        scope = authority.scope
        async with remote(authority, spec, inbox(), owned=True, write=False) as (
            client,
            http,
            audit,
        ):
            card = await client.discover()
            extension = next(
                entry for entry in card["capabilities"]["extensions"] if entry["uri"] == EXTENSION
            )
            assert extension["params"] == {"read": True, "patch": False}
            task_id = (await client.send_message("submit", PROMPT))["id"]
            question = await pending(client, scope, task_id)
            before = authority.events(task_id)
            initial = await client.get_plan_revision(task_id)
            assert initial.run_id == task_id and initial.revision == 0
            with pytest.raises(A2ARemoteError) as refused:
                await edit(client, task_id)
            assert refused.value.rpc_code == -32601
            invalid = await raw(http, READ, {"id": task_id, "revision": True})
            assert invalid.json()["error"]["code"] == -32602
            assert authority.events(task_id) == before and operations == []
            assert task_id not in json.dumps([asdict(x) for x in audit.sink.records])
        authority = engine()
        async with remote(authority, spec, inbox(), owned=True, drop_patch=True) as (client, _, _):
            with pytest.raises(r.A2AError, match="outcome may be unknown"):
                await edit(client, task_id)
            observed = await client.get_plan_revision(task_id)
            assert observed.revision == 1 and operations == []
        authority = engine()
        async with remote(authority, spec, inbox(), owned=True) as (client, http, audit):
            assert await client.get_plan_revision(task_id, revision=0) == initial
            receipt = await edit(client, task_id)
            assert receipt["taskId"] == task_id and receipt["receipt"]["command_id"] == "edit"
            assert receipt["receipt"]["outcome"]["plan_revision"] == 1
            assert await pending(client, scope, task_id) == question
            with pytest.raises(A2ARemoteError) as stale:
                await edit(client, task_id, command="stale")
            assert stale.value.rpc_code == -32602
            with pytest.raises(A2ARemoteError) as conflict:
                await edit(client, task_id, expected=1)
            assert conflict.value.rpc_code == -32602
            denied = await http.post(
                URL,
                headers={"Authorization": "Bearer other"},
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": PATCH,
                    "params": {
                        "id": task_id,
                        "commandId": "denied",
                        "expectedPlanRevision": 1,
                        "proposal": patch().to_dict(),
                    },
                },
            )
            assert denied.status_code == 401 and task_id not in denied.text
            assert operations == []
            await finish(client, task_id, question)
            assert await edit(client, task_id) == receipt
            assert operations == ["west"]
            recorded = [row for row in audit.sink.records if row.operation == PATCH]
            assert recorded and all(row.task_ref and row.command_ref for row in recorded)
            assert "confirmed-route" not in json.dumps([asdict(x) for x in recorded])

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_a2a_reconnects_to_original_plan_patch_and_question(tmp_path):
    async def scenario():
        operations = []
        spec, tools = definition(operations)
        options = {
            "providers": {},
            "tools": tools,
            "enable_workflow_tools": True,
            "planners": {"a2a-warehouse": MessagePlanner()},
        }
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with (
                worker(),
                temporal_remote(engine, spec, tmp_path / "task-inbox.sqlite") as client,
            ):
                task_id = (await client.send_message("submit", PROMPT))["id"]
                question = await pending(client, engine.scope, task_id)
                initial = await client.get_plan_revision(task_id)
                assert initial.revision == 0
                receipt = await edit(client, task_id)
                assert receipt["receipt"]["kind"] == "patch"
                assert operations == []
            async with (
                worker(),
                temporal_remote(engine, spec, tmp_path / "task-inbox.sqlite") as client,
            ):
                assert await client.get_plan_revision(task_id, revision=0) == initial
                assert (await client.get_plan_revision(task_id)).revision == 1
                assert await edit(client, task_id) == receipt
                assert await pending(client, engine.scope, task_id) == question
                await finish(client, task_id, question)
                assert operations == ["west"]
                for name, run_id in (("task", task_id), ("question", question["ownerTaskId"])):
                    history = await sdk.get_workflow_handle(run_id).fetch_history()
                    await r.replay_temporal_history(history, namespace=sdk.namespace)
                    (tmp_path / f"{name}.json").write_text(history.to_json())

    asyncio.run(asyncio.wait_for(scenario(), 100))


@pytest.mark.parametrize("change", ["owner", "command", "revision", "extra"])
def test_client_rejects_a_patch_receipt_from_another_command_or_revision(change):
    def reply(request):
        request_id = json.loads(request.content)["id"]
        receipt = {
            "run_id": "task",
            "command_id": "edit",
            "record_state": "durably_recorded",
            "kind": "patch",
            "apply_state": "applied",
            "outcome": {"state_revision": 8, "plan_revision": 1},
        }
        if change == "owner":
            receipt["run_id"] = "other"
        elif change == "command":
            receipt["command_id"] = "other"
        elif change == "revision":
            receipt["outcome"]["plan_revision"] = 2
        else:
            receipt["outcome"]["proposal"] = patch().to_dict()
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": request_id,
                "result": {"kind": "ralf.control-receipt", "taskId": "task", "receipt": receipt},
            },
        )

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http:
            async with aclosing(r.A2AClient(URL, client=http)) as client:
                with pytest.raises(r.A2AError, match="invalid DAG patch receipt"):
                    await edit(client, "task")

    asyncio.run(scenario())


@pytest.mark.parametrize("change", ["owner", "revision", "extra"])
def test_client_rejects_a_plan_view_from_another_task_or_revision(change):
    def reply(request):
        request_id = json.loads(request.content)["id"]
        view = {
            "run_id": "other" if change == "owner" else "task",
            "revision": 1 if change == "revision" else 0,
            "oldest_available": 0,
            "proposal_digest": "0" * 64,
            "nodes": [
                {
                    "node_id": "read",
                    "member": "read",
                    "dependencies": [],
                    "definition_digest": "1" * 64,
                }
            ],
        }
        if change == "extra":
            view["proposal"] = patch().to_dict()
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": request_id,
                "result": {"taskId": "task", "revision": view},
            },
        )

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http:
            async with aclosing(r.A2AClient(URL, client=http)) as client:
                with pytest.raises(r.A2AError, match="invalid DAG plan revision"):
                    await client.get_plan_revision("task", revision=0)

    asyncio.run(scenario())


def test_patch_pins_the_original_authority_before_awaiting_status():
    from relf_agent.a2a_plan_controls import apply_patch
    from relf_agent.task_controls import TaskControlBridge

    class Authority:
        scope = r.Scope()

        async def submit(self, *args, **kwargs):
            raise AssertionError("Plan patch does not submit")

        async def cancel(self, *args, **kwargs):
            raise AssertionError("Plan patch does not cancel")

        async def status(self, run_id):
            self.patch_plan = self.changed
            return None

        async def patch_plan(self, *args, **kwargs):
            raise AssertionError("Original binding changed before dispatch")

        async def changed(self, *args, **kwargs):
            raise AssertionError("Substituted binding cannot dispatch")

    controls = TaskControlBridge(Authority(), r.Scope())
    with pytest.raises(DefinitionMismatch, match="registration changed"):
        asyncio.run(
            apply_patch(
                controls,
                {
                    "id": "task",
                    "commandId": "edit",
                    "expectedPlanRevision": 0,
                    "proposal": patch().to_dict(),
                },
            )
        )
