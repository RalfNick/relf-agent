"""Original durable controls and host-owned recovery through existing JSON-RPC."""

import asyncio
import json
import sqlite3
from contextlib import asynccontextmanager, closing

import httpx
import pytest

from relf_agent import (
    AgentSpec,
    LocalEngine,
    ModelCapabilities,
    ModelResponse,
    Scope,
    TeamSpec,
    ToolCall,
    ToolRegistry,
    ToolSpec,
)
from relf_agent.a2a import A2AClient, A2AError, A2ARemoteError
from relf_agent.errors import AuthorizationDenied
from relf_agent.handoff import SQLiteInbox
from relf_agent.service_lifecycle import LocalA2AService
from relf_agent.storage import SQLiteStore


class Provider:
    identity = {"kind": "http-control-write", "version": "1"}

    async def complete(self, messages, tools):
        if any(message["role"] == "tool" for message in messages):
            return ModelResponse(output="verified")
        return ModelResponse(tool_calls=(ToolCall("write", {}),))


class ImageProvider(Provider):
    identity = {"kind": "http-control-image-write", "version": "1"}
    capabilities = ModelCapabilities(images=True)

    async def complete(self, messages, tools):
        from .test_vision_inputs import TEXT, image

        prompt, original = messages[1]["content"]
        assert json.loads(prompt["text"]) == {"task": TEXT, "results": {}}
        assert original == image().to_dict()
        return await super().complete(messages, tools)


@asynccontextmanager
async def hosted(
    tmp_path, *, uncertain=False, enabled=True, queryable=False, composite=False, image_input=False
):
    business = tmp_path / "business.sqlite"
    with closing(sqlite3.connect(business)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS attempts (effect_key TEXT NOT NULL)")

    def write(args, context):
        with closing(sqlite3.connect(business)) as db, db:
            db.execute("INSERT INTO attempts VALUES (?)", (context.effect_key,))
        if uncertain:
            raise ConnectionError("Original response lost after commit")
        return {"changed": True}

    def query(args, context):
        with closing(sqlite3.connect(business)) as db, db:
            found = db.execute(
                "SELECT count(*) FROM attempts WHERE effect_key=?", (context.effect_key,)
            ).fetchone()[0]
        return {"changed": True} if found == 1 else None

    tools = ToolRegistry()
    tools.register(
        ToolSpec(
            "write",
            "Write once",
            {"type": "object"},
            effect="queryable_write" if queryable else "unqueryable_write",
            requires_approval=not uncertain,
        ),
        write,
        reconciler=query if queryable else None,
    )
    engine = LocalEngine(
        SQLiteStore(tmp_path / "runs.sqlite"),
        providers={"default": ImageProvider() if image_input else Provider()},
        tools=tools,
    )
    inbox = SQLiteInbox(tmp_path / "inbox.sqlite", max_entries=1)

    async def auth(headers):
        if headers.get("authorization") != "Bearer owner":
            raise AuthorizationDenied("Rejected")
        return Scope()

    service = None
    try:
        writer = AgentSpec("writer", "Write once", ("write",))
        spec = (
            TeamSpec("outer", {"inner": TeamSpec("inner", {"write": writer})})
            if composite
            else writer
        )
        if image_input:
            spec = TeamSpec("review", {"write": writer}, image_members=["write"])
        service = LocalA2AService(
            engine=engine,
            inbox=inbox,
            spec=spec,
            authenticate=auth,
            url="http://test/rpc",
            enable_run_controls=enabled,
            enable_run_events=enabled,
            enable_image_input=image_input,
        )
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=service)) as http:
            client = A2AClient(
                "http://test/rpc", client=http, headers={"Authorization": "Bearer owner"}
            )
            try:
                yield service, engine, client, http
            finally:
                await client.aclose()
    finally:
        if service is not None:
            await service.aclose()
        else:
            inbox.close()
            engine.close()


def writes(tmp_path):
    with closing(sqlite3.connect(tmp_path / "business.sqlite")) as db:
        return db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]


async def wait_state(client, task_id, expected):
    async with asyncio.timeout(3):
        while True:
            task = await client.get_task(task_id)
            if task["metadata"]["ralf"]["state"] == expected:
                return task
            await asyncio.sleep(0.01)


async def raw(http, method, params, *, authenticated=True):
    return await http.post(
        "http://test/rpc",
        headers={"Authorization": "Bearer owner"} if authenticated else {},
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
    )


def test_http_approval_receipt_survives_completion_and_host_restart(tmp_path):
    async def run():
        async with hosted(tmp_path) as (_, _, client, _):
            task = await client.send_message("submit", "change")
            waiting = await wait_state(client, task["id"], "waiting_approval")
            target = waiting["metadata"]["ralf"]["pending"][0]
            assert writes(tmp_path) == 0
            receipts = await asyncio.gather(
                *[
                    client.approve_task(
                        task["id"], target["action_id"], target["digest"], command_id="approve"
                    )
                    for _ in range(2)
                ]
            )
            assert receipts[0] == receipts[1]
            receipt = receipts[0]
            assert receipt["receipt"]["command_id"] == "approve"
            assert receipt["receipt"]["record_state"] == "durably_recorded"
            await wait_state(client, task["id"], "succeeded")
            assert writes(tmp_path) == 1
        async with hosted(tmp_path) as (_, _, client, _):
            repeated = await client.approve_task(
                task["id"], target["action_id"], target["digest"], command_id="approve"
            )
            assert repeated == receipt
            assert writes(tmp_path) == 1
            with pytest.raises(A2ARemoteError) as conflict:
                await client.approve_task(
                    task["id"],
                    target["action_id"],
                    target["digest"],
                    command_id="approve",
                    approved=False,
                )
            assert conflict.value.rpc_code == -32602

    asyncio.run(run())


@pytest.mark.parametrize("uncertain", [False, True])
def test_http_nested_targets_use_original_owners_after_restart(tmp_path, uncertain):
    async def run():
        state = "outcome_unknown" if uncertain else "waiting_approval"
        async with hosted(tmp_path, uncertain=uncertain, composite=True) as (
            _,
            engine,
            client,
            http,
        ):
            task = await client.send_message("nested-submit", "change")
            task_id = task["id"]
            await wait_state(client, task_id, state)
            before = engine.events(task_id)
            extensions = (await client.discover())["capabilities"]["extensions"]
            assert "urn:ralf:a2a:run-control-targets:v1" in {x["uri"] for x in extensions}
            found = await client.get_pending_controls(task_id)
            assert found["taskId"] == task_id and found["kind"] == "ralf.control-targets"
            (item,) = found["controls"]
            owner = item["ownerTaskId"]
            assert owner != task_id and engine.parent_run_id(engine.parent_run_id(owner)) == task_id
            assert set(item) == {"kind", "ownerTaskId", "actionId", "targetDigest"}
            assert item["kind"] == ("reconciliation" if uncertain else "approval")
            assert engine.events(task_id) == before and writes(tmp_path) == int(uncertain)
            denied = await raw(http, "tasks/pendingControls", {"id": task_id}, authenticated=False)
            assert denied.status_code == 401
            invalid = await raw(
                http, "tasks/pendingControls", {"id": task_id, "ownerTaskId": owner}
            )
            assert invalid.json()["error"]["code"] == -32602
        async with hosted(tmp_path, uncertain=uncertain, composite=True) as (_, _, client, _):
            assert await client.get_pending_controls(task_id) == found

            async def apply():
                if uncertain:
                    return await client.reconcile_task(
                        owner, item["actionId"], {"changed": True}, command_id="nested-control"
                    )
                return await client.approve_task(
                    owner, item["actionId"], item["targetDigest"], command_id="nested-control"
                )

            receipt = await apply()
            assert receipt["receipt"]["run_id"] == owner
            await wait_state(client, task_id, "succeeded")
            assert await apply() == receipt
            assert (await client.get_pending_controls(task_id))["controls"] == []
            assert writes(tmp_path) == 1

    asyncio.run(run())


def test_http_unknown_effect_resume_and_manual_confirmation_never_repeat_write(tmp_path):
    async def run():
        async with hosted(tmp_path, uncertain=True) as (service, engine, client, _):
            task = await client.send_message("submit", "change")
            await wait_state(client, task["id"], "waiting_reconciliation")
            action = next(a for a in engine.status(task["id"]).actions if a["kind"] == "tool")
            assert writes(tmp_path) == 1
            resumed = await client.resume_task(task["id"])
            assert resumed["id"] == task["id"]
            assert resumed["metadata"]["ralf"]["recoveryHint"] == {
                "accepted": True,
                "durable": False,
            }
            async with asyncio.timeout(3):
                while service._active:
                    await asyncio.gather(*tuple(service._active.values()))
                    # gather can return immediately for completed tasks.
                    # Let their callbacks clear the active runs before checking again.
                    await asyncio.sleep(0)
            assert engine.status(task["id"]).state == "waiting_reconciliation"
            assert writes(tmp_path) == 1
        async with hosted(tmp_path, uncertain=True) as (_, _, client, _):
            receipt = await client.reconcile_task(
                task["id"], action["id"], {"changed": True}, command_id="confirm"
            )
            await wait_state(client, task["id"], "succeeded")
            assert (
                await client.reconcile_task(
                    task["id"], action["id"], {"changed": True}, command_id="confirm"
                )
                == receipt
            )
            assert writes(tmp_path) == 1

    asyncio.run(run())


@pytest.mark.parametrize(
    "method", ["tasks/approve", "tasks/reconcile", "tasks/resume", "tasks/pendingControls"]
)
def test_legacy_server_does_not_expose_run_controls(tmp_path, method):
    async def run():
        async with hosted(tmp_path, enabled=False) as (_, _, client, http):
            assert all(
                e["uri"]
                not in {"urn:ralf:a2a:run-controls:v1", "urn:ralf:a2a:run-control-targets:v1"}
                for e in (await client.discover())["capabilities"]["extensions"]
            )
            response = await raw(http, method, {"id": "missing"})
            assert response.json()["error"]["code"] == -32601
            assert writes(tmp_path) == 0

    asyncio.run(run())


def test_control_authentication_and_exact_request_precede_business_change(tmp_path):
    async def run():
        async with hosted(tmp_path) as (_, engine, client, http):
            task = await client.send_message("submit", "change")
            waiting = await wait_state(client, task["id"], "waiting_approval")
            target = waiting["metadata"]["ralf"]["pending"][0]
            params = {
                "id": task["id"],
                "actionId": target["action_id"],
                "targetDigest": target["digest"],
                "commandId": "approve",
            }
            assert (
                await raw(http, "tasks/approve", params, authenticated=False)
            ).status_code == 401
            for invalid in [
                {**params, "approved": 1},
                {**params, "scope": {"principal": "admin"}},
                {**params, "targetDigest": "wrong"},
            ]:
                assert (await raw(http, "tasks/approve", invalid)).json()["error"]["code"] == -32602
            assert engine.status(task["id"]).state == "waiting_approval"
            assert writes(tmp_path) == 0

    asyncio.run(run())


def test_cancelled_local_task_drops_pending_approval_and_retains_late_receipt(tmp_path):
    async def run():
        async with hosted(tmp_path) as (_, _, client, _):
            task = await client.send_message("submit", "change")
            task_id = task["id"]
            waiting = await wait_state(client, task_id, "waiting_approval")
            (target,) = waiting["metadata"]["ralf"]["pending"]
            stopped = await client.cancel_task(task_id, command_id="cancel")
            assert "pending" not in stopped["metadata"]["ralf"]
            observed = await wait_state(client, task_id, "cancelled")
            assert "pending" not in observed["metadata"]["ralf"] and writes(tmp_path) == 0
            assert (await client.get_pending_controls(task_id))["controls"] == []
        async with hosted(tmp_path) as (_, _, client, _):
            receipt = await client.approve_task(
                task_id, target["action_id"], target["digest"], command_id="late"
            )
            assert receipt["receipt"]["outcome"]["reason"] == "target_closed"
            assert (
                await client.approve_task(
                    task_id, target["action_id"], target["digest"], command_id="late"
                )
                == receipt
            )
            assert writes(tmp_path) == 0

    asyncio.run(run())


def test_recovery_hints_refused_after_host_closing(tmp_path):
    async def run():
        async with hosted(tmp_path) as (service, _, _, http):
            await service.aclose()
            assert (await raw(http, "tasks/resume", {"id": "missing"})).status_code == 503

    asyncio.run(run())


@pytest.mark.parametrize("corruption", ["foreign-task", "extra-field", "digest", "duplicate"])
def test_client_refuses_malformed_target_observation(corruption):
    async def run():
        item = {
            "kind": "approval",
            "ownerTaskId": "node",
            "actionId": "action",
            "targetDigest": "a" * 64,
        }
        view = {"kind": "ralf.control-targets", "taskId": "root", "controls": [item]}
        if corruption == "foreign-task":
            view["taskId"] = "other"
        elif corruption == "extra-field":
            item["arguments"] = {}
        elif corruption == "digest":
            item["targetDigest"] = "invalid"
        else:
            view["controls"].append(dict(item))

        async def handler(request):
            return httpx.Response(
                200,
                json={"jsonrpc": "2.0", "id": json.loads(request.content)["id"], "result": view},
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = A2AClient("http://test/rpc", client=http)
            with pytest.raises(A2AError, match="invalid Run control targets"):
                await client.get_pending_controls("root")

    asyncio.run(run())


def test_lost_reply_after_control_acceptance_replays_original_receipt(tmp_path):
    async def run():
        async with hosted(tmp_path) as (service, engine, client, _):
            task = await client.send_message("submit", "change")
            target = (await wait_state(client, task["id"], "waiting_approval"))["metadata"]["ralf"][
                "pending"
            ][0]
            original_wakeup = service.application._wakeup
            fail = True

            async def lose_reply(scope, run_id):
                nonlocal fail
                await original_wakeup(scope, run_id)
                if fail:
                    fail = False
                    raise ConnectionError("Lost reply after original acceptance")

            service.application._wakeup = lose_reply
            with pytest.raises(A2ARemoteError) as lost:
                await client.approve_task(
                    task["id"], target["action_id"], target["digest"], command_id="original-approve"
                )
            assert lost.value.rpc_code == -32603
            receipt = await client.approve_task(
                task["id"], target["action_id"], target["digest"], command_id="original-approve"
            )
            assert receipt["receipt"]["command_id"] == "original-approve"
            await wait_state(client, task["id"], "succeeded")
            assert writes(tmp_path) == 1
            assert sum(e.kind == "approval_applied" for e in engine.events(task["id"])) == 1

    asyncio.run(run())


@pytest.mark.parametrize("uncertain", [False, True])
def test_native_async_ports_forward_original_control_receipts(tmp_path, uncertain):
    from relf_agent.a2a import A2AApplication
    from tests.test_a2a_events import AsyncControls

    class Native(AsyncControls):
        async def approve(self, *args, **kwargs):
            await asyncio.sleep(0)
            return self.engine.approve(*args, **kwargs)

        async def reconcile(self, *args, **kwargs):
            await asyncio.sleep(0)
            return self.engine.reconcile(*args, **kwargs)

    async def run():
        async with hosted(tmp_path, uncertain=uncertain) as (service, engine, initial, _):
            task = await initial.send_message("submit", "change")
            state = "waiting_reconciliation" if uncertain else "waiting_approval"
            waiting = await wait_state(initial, task["id"], state)
            native = Native(engine)
            app = A2AApplication(
                engine_for_scope=lambda scope: native,
                inbox=service._inbox,
                spec=AgentSpec("writer", "Write once", ("write",)),
                authenticate=service.application._authenticate,
                url="http://test/rpc",
                wakeup=service.wakeup,
                recovery_wakeup=service.recovery_wakeup,
                enable_run_controls=True,
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                client = A2AClient(
                    "http://test/rpc", client=http, headers={"Authorization": "Bearer owner"}
                )
                if uncertain:
                    action = next(
                        a for a in engine.status(task["id"]).actions if a["kind"] == "tool"
                    )
                    result = await client.reconcile_task(
                        task["id"], action["id"], {"changed": True}, command_id="async-control"
                    )
                else:
                    action = waiting["metadata"]["ralf"]["pending"][0]
                    result = await client.approve_task(
                        task["id"],
                        action["action_id"],
                        action["digest"],
                        command_id="async-control",
                    )
                assert result["receipt"]["run_id"] == task["id"]
                assert result["receipt"]["record_state"] == "durably_recorded"
                await wait_state(client, task["id"], "succeeded")
                assert writes(tmp_path) == 1
                await client.aclose()

    asyncio.run(run())


@pytest.mark.parametrize(
    "field,value",
    [("run_id", "foreign"), ("command_id", "wrong"), ("record_state", "not_recorded")],
)
def test_client_refuses_foreign_or_nondurable_control_receipts(field, value):
    import json

    from relf_agent.a2a import A2AError

    receipt = {
        "run_id": "task",
        "command_id": "approve",
        "kind": "approve",
        "record_state": "durably_recorded",
        "apply_state": "applied",
        "outcome": {},
    }
    receipt[field] = value

    async def handler(request):
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": json.loads(request.content)["id"],
                "result": {"kind": "ralf.control-receipt", "taskId": "task", "receipt": receipt},
            },
        )

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = A2AClient("http://test/rpc", client=http)
            with pytest.raises(A2AError, match="invalid Run control receipt"):
                await client.approve_task("task", "action", "target", command_id="approve")
            await client.aclose()

    asyncio.run(run())


def test_recovery_hint_queries_original_effect_without_dispatching_another_attempt(tmp_path):
    async def run():
        async with hosted(tmp_path, uncertain=True, queryable=True) as (_, engine, client, _):
            task = await client.send_message("original", "change")
            await wait_state(client, task["id"], "waiting_reconciliation")
            assert writes(tmp_path) == 1
            await client.resume_task(task["id"])
            await wait_state(client, task["id"], "succeeded")
            action = next(a for a in engine.status(task["id"]).actions if a["kind"] == "tool")
            assert action["status"] == "completed" and len(action["attempts"]) == 1
            assert writes(tmp_path) == 1
            assert not any(e.kind == "effect_reconciled" for e in engine.events(task["id"]))

    asyncio.run(run())
