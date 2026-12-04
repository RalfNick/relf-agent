"""A lost Inbox completion can be recovered only from an exact original admission."""

import asyncio
import os
import uuid
from contextlib import aclosing

import httpx
import pytest

from relf_agent import (
    A2AApplication,
    A2AClient,
    AgentSpec,
    LocalEngine,
    ModelResponse,
    Scope,
    ToolRegistry,
)
from relf_agent.a2a import A2ARemoteError
from relf_agent.errors import AuthorizationDenied
from relf_agent.handoff import SQLiteInbox
from relf_agent.memory import SQLiteMemory
from relf_agent.storage import SQLiteStore

from .helpers import ScriptedProvider
from .test_a2a_v1 import AUTH, URL


class LostCompletion(SQLiteInbox):
    def __init__(self, path):
        super().__init__(path)
        self.lost = {}

    def complete(self, scope, message, result):
        if message.message_id.endswith("-lost"):
            self.lost[message.message_id] = result["run_id"]
            raise RuntimeError("Injected loss after original admission and before Inbox completion")
        return super().complete(scope, message, result)


def application(engine, inbox, *, contextual, budget=32):
    async def authenticate(headers):
        if headers.get("authorization") != AUTH["Authorization"]:
            raise AuthorizationDenied("Rejected")
        return engine.scope

    return A2AApplication(
        engine_for_scope=lambda scope: engine,
        spec=AgentSpec("admission", "Process once"),
        inbox=inbox,
        authenticate=authenticate,
        url=URL,
        budget=budget,
        enable_v1_jsonrpc=True,
        enable_task_contexts=contextual,
        enable_native_receipts=True,
    )


def borrow_client(http):
    return A2AClient(URL, client=http, headers=AUTH, protocol_version="1.0", native_receipts=True)


async def lose(client, command, **options):
    with pytest.raises(A2ARemoteError) as error:
        await client.send_message(command, {"request": command}, **options)
    assert error.value.rpc_code == -32603


async def assert_known(client, inbox, scope, command):
    assert inbox.result(scope, command) is None
    task = await client.get_by_message(command)
    assert (await client.get_by_message(command))["id"] == task["id"]
    assert inbox.result(scope, command) is None
    return task


def test_local_turn_receipts_recover_first_and_next_task_after_host_restart(tmp_path):
    def engine():
        store = SQLiteStore(tmp_path / "runs.sqlite")
        return LocalEngine(
            store,
            providers={"default": ScriptedProvider([ModelResponse(output="settled")])},
            tools=ToolRegistry(),
            session_store=SQLiteMemory(store),
        )

    async def scenario():
        path = tmp_path / "inbox.sqlite"
        context = None
        for command in ("first-lost", "next-lost"):
            keywords = {"context_id": context}
            with engine() as remote, LostCompletion(path) as inbox:
                app = application(remote, inbox, contextual=True)
                async with (
                    httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http,
                    aclosing(borrow_client(http)) as client,
                ):
                    await lose(client, command, **keywords)
                    original_id = inbox.lost[command]
            with engine() as remote, SQLiteInbox(path) as inbox:
                app = application(remote, inbox, contextual=True)
                async with (
                    httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http,
                    aclosing(borrow_client(http)) as client,
                ):
                    task = await assert_known(client, inbox, Scope(), command)
                    assert task["status"]["state"] == "submitted" and task["id"] == original_id
                    assert remote.providers["default"].calls == 0
                    assert (await remote.drive(task["id"])).state == "succeeded"
                    if command == "first-lost":
                        context = task["contextId"]
                        assert context == task["id"]
                    else:
                        assert task["contextId"] == context and task["id"] != context
                        assert (
                            remote.store.conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
                            == 2
                        )

    asyncio.run(scenario())


def test_receipt_recovery_does_not_match_a_different_host_request(tmp_path):
    async def scenario():
        with (
            LocalEngine(
                SQLiteStore(tmp_path / "runs.sqlite"),
                providers={"default": ScriptedProvider([])},
                tools=ToolRegistry(),
            ) as remote,
            LostCompletion(tmp_path / "inbox.sqlite") as inbox,
        ):
            app = application(remote, inbox, contextual=False)
            async with (
                httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http,
                aclosing(borrow_client(http)) as client,
            ):
                await lose(client, "original-lost")
            wrong = application(remote, inbox, contextual=False, budget=31)
            async with (
                httpx.AsyncClient(transport=httpx.ASGITransport(app=wrong)) as http,
                aclosing(borrow_client(http)) as client,
            ):
                with pytest.raises(A2ARemoteError) as error:
                    await client.get_by_message("original-lost")
                assert error.value.rpc_code == -32001
            assert remote.store.conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
            assert remote.providers["default"].calls == 0

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("deployment", [False, True], ids=["scoped", "public"])
def test_temporal_recovers_stateless_and_session_admission_receipts(tmp_path, deployment):
    from temporalio.client import Client, WorkflowExecutionStatus
    from temporalio.service import RPCError, RPCStatusCode

    from relf_agent import (
        SessionRef,
        TemporalEngine,
        TemporalRuntime,
        build_temporal_worker,
        replay_temporal_history,
    )
    from relf_agent.temporal_session_state import workflow_id

    from .test_temporal_deployment_public_service import public_system

    class Provider:
        identity = {"kind": "a2a-inbox-recovery-fixture", "version": "1"}

        async def complete(self, messages, tools):
            return ModelResponse(output="accepted")

    async def exercise(engine, targets, idle, *, modes=(False, True)):
        for contextual in modes:
            context = None
            commands = ("initial-lost", "later-lost") if contextual else ("plain-lost",)
            for command in commands:
                with LostCompletion(tmp_path / "inbox.sqlite") as inbox:
                    app = application(engine, inbox, contextual=contextual)
                    async with (
                        httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http,
                        aclosing(borrow_client(http)) as client,
                    ):
                        await lose(client, command, context_id=context)
                        original_id = inbox.lost[command]
                        targets.add(original_id)
                with SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
                    app = application(engine, inbox, contextual=contextual)
                    async with (
                        httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http,
                        aclosing(borrow_client(http)) as client,
                    ):
                        task = await assert_known(client, inbox, engine.scope, command)
                assert task["id"] == original_id
                async with asyncio.timeout(20):
                    while True:
                        result = await engine.status(task["id"])
                        if result.state not in {"queued", "running"}:
                            break
                        await asyncio.sleep(0.05)
                assert result.state == "succeeded", result
                if contextual:
                    if context is not None:
                        assert task["contextId"] == context and task["id"] != context
                    context = task["contextId"]
                    turn = await engine.task_session_turn(task["id"])
                    ref = SessionRef.from_dict(turn["session_ref"])
                    targets.add(workflow_id(ref.key))
                    session = await engine._task_session_client()
                    async with asyncio.timeout(20):
                        while (await session.status(ref)).busy:  # noqa: ASYNC110 -- original remote lane
                            await asyncio.sleep(0.05)
                await idle()
        for target in sorted(targets):
            original = await engine.client.get_workflow_handle(target).fetch_history()
            await replay_temporal_history(original, namespace=engine.client.namespace)
            name = "coordinator" if target.startswith("ralf-temporal-session-") else target
            (tmp_path / f"{name}-history.json").write_text(original.to_json())

    async def scenario():
        options = {
            "providers": {"default": Provider()},
            "tools": ToolRegistry(),
            "enable_sessions": True,
        }
        if deployment:
            for contextual in (False, True):
                case = tmp_path / ("session" if contextual else "ordinary")
                case.mkdir()
                release = options if contextual else {**options, "enable_sessions": False}
                async with (
                    public_system(
                        case, options={**release, "deployment_sessions": contextual}
                    ) as system,
                    system.worker(),
                ):
                    await exercise(
                        system.engine,
                        system.targets,
                        lambda: system.count(0),
                        modes=(contextual,),
                    )
            return

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "a2a-admission-receipt-" + uuid.uuid4().hex
        scope = Scope("a2a-admission-receipt", queue)
        execution = TemporalRuntime(**options)
        engine = TemporalEngine(client, task_queue=queue, release=execution.manifest, scope=scope)
        targets = set()

        async def idle():
            pass

        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                await exercise(engine, targets, idle)
        finally:
            for target in targets | {engine.command_registry_id}:
                handle = client.get_workflow_handle(target)
                try:
                    if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:
                        await handle.terminate(reason="Owned admission receipt test cleanup")
                except RPCError as exc:
                    if exc.status != RPCStatusCode.NOT_FOUND:
                        raise
            await engine.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 110))
