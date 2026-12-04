"""A native Task reply stays bound to its first original pending question."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import httpx
import pytest

from relf_agent import AgentSpec, ModelResponse, Scope
from relf_agent.a2a import A2AApplication
from relf_agent.handoff import SQLiteInbox

from .helpers import ScriptedProvider
from .test_a2a_context import request
from .test_a2a_v1 import rpc
from .test_local_user_input import make, question, reply


def host(engine, inbox, *, contextual=False, max_response_bytes=262144):
    async def authenticate(headers):
        assert headers["authorization"] == "Bearer trusted"
        return engine.scope

    return A2AApplication(
        engine_for_scope=lambda scope: engine,
        spec=AgentSpec("a", "Ask", ("request_input",)),
        inbox=inbox,
        authenticate=authenticate,
        url="http://test/rpc",
        enable_v1_jsonrpc=True,
        enable_user_input=True,
        enable_native_input_replies=True,
        enable_task_contexts=contextual,
        enable_task_listing=True,
        max_response_bytes=max_response_bytes,
    )


def response_message(message_id, task_id, part):
    params = request(message_id, "")
    params["message"].update(taskId=task_id, parts=[part])
    return params


async def task(http, task_id, history_length=None):
    params = {"id": task_id}
    if history_length is not None:
        params["historyLength"] = history_length
    response = (await rpc(http, "GetTask", params)).json()
    assert "result" in response, response
    return response["result"]


@pytest.mark.parametrize("lost", ["before_input", "after_input"])
def test_reply_survives_service_restart_without_consuming_next_question(tmp_path, lost):
    asyncio.run(exercise_restart(tmp_path, lost))


async def exercise_restart(tmp_path, lost):
    class InterruptedInbox(SQLiteInbox):
        def complete(self, scope, envelope, result):
            if lost == "after_input" and envelope.topic == "a2a:native-input":
                raise RuntimeError("injected loss after original input commit")
            return super().complete(scope, envelope, result)

    provider = ScriptedProvider(
        [question("Which region?"), question("Which service?"), ModelResponse(output="done")]
    )
    runs = tmp_path / "runs.sqlite"
    messages = tmp_path / "inbox.sqlite"
    with make(runs, provider) as engine, InterruptedInbox(messages) as inbox:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=host(engine, inbox))
        ) as http:
            task_id = (await rpc(http, "SendMessage", request("start", "diagnose"))).json()[
                "result"
            ]["task"]["id"]
            assert (await engine.drive(task_id)).state == "waiting_input"
            original = await task(http, task_id)
            status = original["status"]
            assert status["state"] == "TASK_STATE_INPUT_REQUIRED"
            assert status["message"] == {
                "messageId": original["metadata"]["ralf"]["pending"][0]["pending_id"],
                "contextId": task_id,
                "taskId": task_id,
                "role": "ROLE_AGENT",
                "parts": [{"text": "Which region?"}],
            }
            answer = response_message("reply-1", task_id, {"text": "eu"})
            answer["message"]["contextId"] = "foreign"
            assert (await rpc(http, "SendMessage", answer)).json()["error"]["code"] == -32602
            del answer["message"]["contextId"]
            original_send = engine.send_input
            if lost == "before_input":

                def interrupted(*args, **kwargs):
                    raise RuntimeError("injected loss before original input commit")

                engine.send_input = interrupted
            interruption = await rpc(http, "SendMessage", answer)
            assert interruption.json()["error"]["code"] == -32603
            engine.send_input = original_send
            if lost == "before_input":
                pending = original["metadata"]["ralf"]["pending"][0]
                assert reply(engine, task_id, pending, "eu", "external").apply_state == "applied"
            assert (await engine.drive(task_id)).state == "waiting_input"
            next_task = await task(http, task_id)
            assert next_task["status"]["message"]["parts"] == [{"text": "Which service?"}]
    with make(runs, provider) as engine, SQLiteInbox(messages) as inbox:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=host(engine, inbox))
        ) as http:
            replay = (await rpc(http, "SendMessage", answer)).json()
            if lost == "after_input":
                assert (
                    replay["result"]["task"]["metadata"]["ralf"]["inputReceipt"]["apply_state"]
                    == "applied"
                )
            else:
                assert replay["error"]["code"] == -32004
            assert (await task(http, task_id))["status"] == next_task["status"]
            recent = (await task(http, task_id, 3))["history"]
            assert [item["parts"] for item in recent] == [
                [{"text": "Which region?"}],
                [{"text": "eu"}],
                [{"text": "Which service?"}],
            ]
            assert recent[0]["messageId"] == status["message"]["messageId"]
            assert recent[1]["messageId"] == ("reply-1" if lost == "after_input" else "external")
            assert recent[-1] == next_task["status"]["message"]
            assert (
                len([event for event in engine.events(task_id) if event.kind == "input_answered"])
                == 1
            )
            changed = response_message("reply-1", task_id, {"text": "changed"})
            assert (await rpc(http, "SendMessage", changed)).json()["error"]["code"] == -32602
            next_answer = response_message("reply-2", task_id, {"text": "billing"})
            response = (await rpc(http, "SendMessage", next_answer)).json()
            assert "result" in response, response
            accepted = response["result"]["task"]
            assert accepted["id"] == task_id
            result = await engine.drive(task_id)
            assert result.result == "done"
            finished = await task(http, task_id, 20)
            assert [item["role"] for item in finished["history"]] == [
                "ROLE_USER",
                "ROLE_AGENT",
                "ROLE_USER",
                "ROLE_AGENT",
                "ROLE_USER",
                "ROLE_AGENT",
            ]
            assert [item["messageId"] for item in finished["history"]][::2] == [
                "start",
                "reply-1" if lost == "after_input" else "external",
                "reply-2",
            ]
            assert all(
                item["taskId"] == item["contextId"] == task_id for item in finished["history"]
            )
            assert "history" not in await task(http, task_id, 0)
            listed = (await rpc(http, "ListTasks", {"historyLength": 2})).json()["result"]["tasks"]
            assert listed[0]["history"] == finished["history"][-2:]
            assert "artifacts" not in listed[0]
            assert (
                len([event for event in engine.events(task_id) if event.kind == "input_answered"])
                == 2
            )


def test_native_data_is_schema_checked_and_cancellation_is_terminal(tmp_path):
    from relf_agent.user_input import UserInputPolicy

    async def scenario():
        policy = UserInputPolicy(
            {"type": "object", "required": ["region"], "properties": {"region": {"type": "string"}}}
        )
        provider = ScriptedProvider([question(), ModelResponse(output="done"), question()])
        with (
            make(tmp_path / "runs.sqlite", provider, reply_policy=policy) as engine,
            SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=host(engine, inbox))
            ) as http:
                missing = response_message("missing", "unknown-task", {"text": "no"})
                assert (await rpc(http, "SendMessage", missing)).json()["error"]["code"] == -32001
                assert inbox.envelope(Scope(), "missing") is None
                start = await rpc(http, "SendMessage", request("start", "diagnose"))
                task_id = start.json()["result"]["task"]["id"]
                assert (await engine.drive(task_id)).state == "waiting_input"
                invalid = response_message("invalid", task_id, {"text": "eu"})
                rejection = (await rpc(http, "SendMessage", invalid)).json()
                assert rejection["error"]["code"] == -32602
                assert (await rpc(http, "SendMessage", invalid)).json() == rejection
                good = response_message("good", task_id, {"data": {"region": "eu"}})
                assert (await rpc(http, "SendMessage", good)).json()["result"]["task"][
                    "id"
                ] == task_id
                assert (await engine.drive(task_id)).state == "succeeded"
                assert provider.messages[1][-1]["content"] == '{"region":"eu"}'

                start = await rpc(http, "SendMessage", request("cancel-task", "diagnose"))
                task_id = start.json()["result"]["task"]["id"]
                assert (await engine.drive(task_id)).state == "waiting_input"
                assert engine.cancel(task_id, command_id="cancel").apply_state == "applied"
                late = response_message("late", task_id, {"data": {"region": "eu"}})
                assert (await rpc(http, "SendMessage", late)).json()["error"]["code"] == -32004
                assert inbox.envelope(Scope(), "late") is None
                assert "message" not in (await task(http, task_id))["status"]

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_native_reply_survives_temporal_worker_replacement_and_replays_history(tmp_path):
    from temporalio.client import Client

    from relf_agent import (
        TemporalEngine,
        TemporalRuntime,
        build_temporal_worker,
        replay_temporal_history,
    )
    from tests.test_local_user_input import input_tools

    class Provider:
        identity = {"kind": "a2a-native-input-test", "version": "1"}

        async def complete(self, messages, tools):
            if messages[-1]["role"] == "tool":
                return ModelResponse(output={"confirmed": json.loads(messages[-1]["content"])})
            return question("Confirm region?")

    async def scenario():
        queue = "a2a-native-input-" + uuid.uuid4().hex
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        execution = TemporalRuntime(providers={"default": Provider()}, tools=input_tools())
        path = tmp_path / "temporal-inbox.sqlite"
        targets = []

        @asynccontextmanager
        async def application():
            engine = TemporalEngine(client, task_queue=queue, release=execution.manifest)
            targets.append(engine.command_registry_id)
            with SQLiteInbox(path) as inbox:
                try:
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=host(engine, inbox))
                    ) as http:
                        yield http
                finally:
                    await engine.aclose()

        try:
            async with (
                build_temporal_worker(client, task_queue=queue, runtime=execution),
                application() as http,
            ):
                first = request("start", "diagnose")
                first["configuration"]["returnImmediately"] = False
                response = (await rpc(http, "SendMessage", first)).json()
                assert "result" in response, response
                started = response["result"]["task"]
                assert started["status"]["message"]["parts"] == [{"text": "Confirm region?"}]
                task_id = started["id"]
                targets.append(task_id)

            async with (
                build_temporal_worker(client, task_queue=queue, runtime=execution),
                application() as http,
            ):
                reply = response_message("region", task_id, {"text": "eu"})
                reply["configuration"].update(returnImmediately=False, historyLength=4)
                response = (await rpc(http, "SendMessage", reply)).json()
                assert "result" in response, response
                observed = response["result"]["task"]
                assert observed["id"] == task_id
                assert observed["status"]["state"] == "TASK_STATE_COMPLETED"
                assert observed["artifacts"][0]["parts"] == [
                    {"data": {"result": {"confirmed": "eu"}}}
                ]
                duplicate = (await rpc(http, "SendMessage", reply)).json()["result"]["task"]
                assert duplicate["id"] == task_id
                assert observed["history"] == duplicate["history"]
                assert [message["messageId"] for message in observed["history"]] == [
                    "start",
                    started["status"]["message"]["messageId"],
                    "region",
                    task_id + ":result",
                ]
                assert observed["history"][-2]["parts"] == [{"text": "eu"}]
                assert (await task(http, task_id, 2))["history"] == observed["history"][-2:]

                history = await client.get_workflow_handle(task_id).fetch_history()
                await replay_temporal_history(history, namespace=client.namespace)
                (tmp_path / "native-input-history.json").write_text(history.to_json())
        finally:
            from temporalio.client import WorkflowExecutionStatus
            from temporalio.service import RPCError, RPCStatusCode

            for identity in dict.fromkeys(targets):
                handle = client.get_workflow_handle(identity)
                try:
                    if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:
                        await handle.terminate(reason="Owned A2A native input test cleanup")
                except RPCError as exc:
                    if exc.status != RPCStatusCode.NOT_FOUND:
                        raise

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_task_reply_infers_shared_context_of_later_session_turn(tmp_path):
    from relf_agent import LocalEngine
    from relf_agent.memory import SQLiteMemory
    from relf_agent.storage import SQLiteStore
    from tests.test_local_user_input import input_tools

    async def scenario():
        store = SQLiteStore(tmp_path / "runs.sqlite")
        provider = ScriptedProvider(
            [ModelResponse(output="opened"), question(), ModelResponse(output="continued")]
        )
        engine = LocalEngine(
            store,
            providers={"default": provider},
            tools=input_tools(),
            session_store=SQLiteMemory(store),
        )
        with engine, SQLiteInbox(tmp_path / "inbox.sqlite") as inbox:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=host(engine, inbox, contextual=True))
            ) as http:
                first = await rpc(http, "SendMessage", request("open", "open context"))
                context = first.json()["result"]["task"]["contextId"]
                assert (await engine.drive(context)).state == "succeeded"
                follow = request("second-turn", "diagnose", context_id=context)
                second = await rpc(http, "SendMessage", follow)
                task_id = second.json()["result"]["task"]["id"]
                assert task_id != context
                assert (await engine.drive(task_id)).state == "waiting_input"
                observed = await task(http, task_id)
                assert observed["status"]["message"]["contextId"] == context
                answer = response_message("answer", task_id, {"text": "eu"})
                accepted = (await rpc(http, "SendMessage", answer)).json()["result"]["task"]
                assert accepted["id"] == task_id and accepted["contextId"] == context
                assert (await engine.drive(task_id)).result == "continued"
                answer["message"]["contextId"] = context
                retry = (await rpc(http, "SendMessage", answer)).json()["result"]["task"]
                assert retry["status"]["state"] == "TASK_STATE_COMPLETED"
                assert (
                    retry["metadata"]["ralf"]["inputReceipt"]
                    == (accepted["metadata"]["ralf"]["inputReceipt"])
                )

    asyncio.run(scenario())


def test_history_budget_preserves_live_status_and_native_prompt(tmp_path):
    async def scenario():
        prompt = "Confirm " + "region " * 135 + "now?"
        provider = ScriptedProvider([question(prompt)])
        with (
            make(tmp_path / "runs.sqlite", provider) as engine,
            SQLiteInbox(tmp_path / "inbox.sqlite") as inbox,
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=host(engine, inbox))
            ) as http:
                response = await rpc(http, "SendMessage", request("start", "diagnose"))
                task_id = response.json()["result"]["task"]["id"]
                assert (await engine.drive(task_id)).state == "waiting_input"
                base = await rpc(http, "GetTask", {"id": task_id, "historyLength": 0})
            app = host(engine, inbox, max_response_bytes=len(base.content) + 200)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                baseline = base.json()["result"]
                assert baseline["status"]["message"]["parts"] == [{"text": prompt}]
                assert await task(http, task_id, 20) == baseline
                page = (await rpc(http, "ListTasks", {"historyLength": 20})).json()
                assert (
                    page["result"]["tasks"][0]["status"]["message"]
                    == (baseline["status"]["message"])
                )

    asyncio.run(scenario())


def test_task_history_preserves_scope_and_omits_non_a2a_input(tmp_path):
    async def scenario():
        runs = tmp_path / "runs.sqlite"
        messages = tmp_path / "inbox.sqlite"
        provider = ScriptedProvider([ModelResponse(output="done"), ModelResponse(output="other")])
        with make(runs, provider) as engine, SQLiteInbox(messages) as inbox:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=host(engine, inbox))
            ) as http:
                response = await rpc(http, "SendMessage", request("start", "private task"))
                task_id = response.json()["result"]["task"]["id"]
                await engine.drive(task_id)
                assert (await task(http, task_id, 1))["history"][0]["role"] == "ROLE_AGENT"

                sdk = engine.submit(
                    AgentSpec("sdk", "Run SDK"), "private SDK input", command_id="sdk"
                )
                await engine.drive(sdk.run_id)
                assert "history" not in await task(http, sdk.run_id, 4)

        with (
            make(runs, provider, scope=Scope("other", "owner")) as engine,
            SQLiteInbox(messages) as inbox,
        ):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=host(engine, inbox))
            ) as http:
                refused = await rpc(http, "GetTask", {"id": task_id, "historyLength": 4})
                assert refused.status_code == 401
                assert refused.json() == {"error": "unauthorized"}

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_public_temporal_context_and_task_history_cross_worker_replacement(tmp_path):
    from relf_agent import SessionRef, replay_temporal_history
    from relf_agent.temporal_session_state import workflow_id

    from .test_local_user_input import input_tools
    from .test_temporal_deployment_public_service import public_system

    class Provider:
        identity = {"kind": "public-a2a-task-history-test", "version": "1"}

        async def complete(self, messages, tools):
            original = json.loads(messages[1]["content"])["a2a"]["message"]
            if original["messageId"] == "follow":
                return ModelResponse(
                    output={"recalled": any("eu-central" in str(m) for m in messages[2:])}
                )
            if messages[-1]["role"] == "tool":
                return ModelResponse(output=json.loads(messages[-1]["content"]))
            return question("Confirm region?")

    async def scenario():
        options = {
            "providers": {"default": Provider()},
            "tools": input_tools(),
            "enable_sessions": True,
            "deployment_sessions": True,
        }
        async with public_system(tmp_path, options=options) as system:
            path = tmp_path / "public-inbox.sqlite"

            @asynccontextmanager
            async def application(engine):
                with SQLiteInbox(path) as inbox:
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=host(engine, inbox, contextual=True))
                    ) as http:
                        yield http

            async with system.worker(), application(system.engine) as http:
                start = request("start", "Diagnose", history_length=5)
                start["configuration"]["returnImmediately"] = False
                response = (await rpc(http, "SendMessage", start)).json()
                assert "result" in response, response
                first = response["result"]["task"]
                original = first["id"]
                system.targets.add(original)
                assert first["status"]["message"] == first["history"][-1]
                turn = await system.engine.task_session_turn(original)
                ref = SessionRef.from_dict(turn["session_ref"])
                session_id = workflow_id(ref.key)
                system.targets.add(session_id)

            engine = system.facade()
            async with system.worker(), application(engine) as http:
                answer = response_message("region", original, {"text": "eu-central"})
                answer["configuration"].update(returnImmediately=False, historyLength=4)
                response = (await rpc(http, "SendMessage", answer)).json()
                assert "result" in response, response
                completed = response["result"]["task"]
                assert completed["id"] == original == completed["contextId"]
                assert completed["history"][-2]["parts"] == [{"text": "eu-central"}]
                assert completed["status"]["state"] == "TASK_STATE_COMPLETED"
                assert (await task(http, original, 4))["history"] == completed["history"]
                session = await engine._task_session_client()
                async with asyncio.timeout(30):
                    while (await session.status(ref)).busy:  # noqa: ASYNC110 -- issued by original Session
                        await asyncio.sleep(0.05)
                await system.count(0)

                follow = request("follow", "Which region?", context_id=original, history_length=2)
                follow["configuration"]["returnImmediately"] = False
                response = (await rpc(http, "SendMessage", follow)).json()
                assert "result" in response, response
                second = response["result"]["task"]
                system.targets.add(second["id"])
                assert second["contextId"] == original and second["id"] != original
                assert second["artifacts"][0]["parts"] == [{"data": {"result": {"recalled": True}}}]
                page = (
                    await rpc(http, "ListTasks", {"contextId": original, "historyLength": 4})
                ).json()
                assert "result" in page, page
                assert [item["id"] for item in page["result"]["tasks"]] == [second["id"], original]
                assert page["result"]["tasks"][1]["history"] == completed["history"]

                for name, identity in (
                    ("first", original),
                    ("second", second["id"]),
                    ("session", session_id),
                ):
                    raw = await system.client.get_workflow_handle(identity).fetch_history()
                    await replay_temporal_history(raw, namespace=system.namespace["name"])
                    (tmp_path / f"public-{name}-history.json").write_text(raw.to_json())

    asyncio.run(asyncio.wait_for(scenario(), 100))
