"""Exercise the loopback service with only an independently installed A2A SDK."""

import asyncio
import json
import sys
from contextlib import aclosing
from importlib.util import find_spec
from pathlib import Path

import httpx


async def exercise(directory, scenario, submit, subscribe, task, check_error, *, native=False):
    value = {"wait_for_cancel": True}
    if scenario == "errors":
        await check_error(subscribe("missing-task"), -32001)
        await check_error(submit("bad", value, history_length=1), -32004)
        async with aclosing(submit("original", {"question": "first"})) as events:
            original = await anext(events)
        assert original["id"]
        await check_error(submit("original", {"question": "different"}), -32602)
        return

    try:
        async with aclosing(submit("original", value)) as events:
            original = await anext(events)
            async with asyncio.timeout(5):
                while not (directory / "provider-started").exists():  # noqa: ASYNC110 -- cross-process marker
                    await asyncio.sleep(0.01)
        task_id = original["id"]
        assert not (directory / "provider-ended").exists()
        assert (await task(task_id))["status"]["state"] == "working"
        async with aclosing(subscribe(task_id)) as events:
            current = await anext(events)
            assert current["id"] == task_id and current["status"]["state"] == "working"
            (directory / "provider-release").touch()
            artifact, completed = [event async for event in events]
        assert artifact["taskId"] == task_id
        assert artifact["artifact"]["parts"][0]["data"]["result"] == {"echo": value}
        assert completed["taskId"] == task_id and completed["status"]["state"] == "completed"
        assert (await task(task_id))["artifacts"][0] == artifact["artifact"]
        if native:
            await check_error(subscribe(task_id), -32004)
        async with aclosing(submit("original", value)) as duplicate:
            assert (await anext(duplicate))["id"] == task_id
            assert [event async for event in duplicate] == []
    finally:
        (directory / "provider-release").touch()


async def legacy(http, origin, directory, scenario):
    from a2a import types
    from a2a.client import A2ACardResolver, A2AClient
    from a2a.client.errors import A2AClientJSONRPCError

    card = await A2ACardResolver(http, origin).get_agent_card()
    assert card.protocol_version == "0.3.0" and card.capabilities.streaming
    client = A2AClient(http, agent_card=card)

    async def submit(message_id, value, *, history_length=None):
        configuration = (
            types.MessageSendConfiguration(history_length=history_length)
            if history_length is not None
            else None
        )
        request = types.SendStreamingMessageRequest(
            id="submit",
            params=types.MessageSendParams(
                message=types.Message(
                    message_id=message_id,
                    role=types.Role.user,
                    parts=[types.DataPart(data={"input": value})],
                ),
                configuration=configuration,
            ),
        )
        async with aclosing(client.send_message_streaming(request)) as events:
            async for item in events:
                yield item.root.result.model_dump(by_alias=True, mode="json", exclude_none=True)

    async def subscribe(task_id):
        request = types.TaskResubscriptionRequest(
            id="subscribe", params=types.TaskIdParams(id=task_id)
        )
        async with aclosing(client.resubscribe(request)) as events:
            async for item in events:
                yield item.root.result.model_dump(by_alias=True, mode="json", exclude_none=True)

    async def task(task_id):
        request = types.GetTaskRequest(id="get", params=types.TaskQueryParams(id=task_id))
        result = await client.get_task(request)
        return result.root.result.model_dump(by_alias=True, mode="json", exclude_none=True)

    async def check_error(stream, code):
        async with aclosing(stream):
            try:
                await anext(stream)
            except A2AClientJSONRPCError as exc:
                assert exc.error.code == code
                return
        raise AssertionError(f"Expected JSON-RPC error {code}")

    await exercise(directory, scenario, submit, subscribe, task, check_error)


async def current(http, origin, directory, scenario):
    from a2a import types
    from a2a.client import ClientConfig, create_client
    from a2a.utils.errors import InvalidParamsError, TaskNotFoundError, UnsupportedOperationError
    from google.protobuf.json_format import MessageToDict, ParseDict

    native = scenario.startswith("native-")
    rest = scenario.startswith("native-rest-")
    scenario = scenario.removeprefix("native-rest-" if rest else "native-")
    methods = set()

    async def record(request):
        if rest and request.url.path != "/.well-known/agent-card.json":
            assert request.headers["A2A-Version"] == "1.0"
            path = request.url.path.removeprefix("/a2a")
            assert path != request.url.path
            fixed = {
                "/message:send": "SendMessage",
                "/message:stream": "SendStreamingMessage",
                "/tasks": "ListTasks",
            }
            if path in fixed:
                methods.add(fixed[path])
            elif path.endswith(":subscribe"):
                methods.add("SubscribeToTask")
            elif path.endswith(":cancel"):
                methods.add("CancelTask")
            else:
                assert path.startswith("/tasks/") and request.method == "GET"
                methods.add("GetTask")
        elif not rest and request.method == "POST":
            assert request.headers["A2A-Version"] == "1.0"
            methods.add(json.loads(request.content)["method"])

    if native:
        http.event_hooks["request"].append(record)
    client = await create_client(
        origin,
        ClientConfig(
            httpx_client=http,
            streaming=scenario not in {"cancel", "blocking", "list"},
            polling=scenario == "cancel",
            **({"supported_protocol_bindings": ["HTTP+JSON"]} if rest else {}),
        ),
    )

    def event_value(event):
        result = next(iter(MessageToDict(event).values()))
        status = result.get("status")
        if status is not None:
            status["state"] = status["state"].removeprefix("TASK_STATE_").lower()
        return result

    async def submit(message_id, value, *, history_length=None, context_id=None):
        request = ParseDict(
            {
                "message": {
                    "messageId": message_id,
                    "role": "ROLE_USER",
                    "parts": [{"data": {"input": value}}],
                }
            },
            types.SendMessageRequest(),
        )
        if history_length is not None:
            request.configuration.history_length = history_length
        if context_id is not None:
            request.message.context_id = context_id
        async with aclosing(client.send_message(request)) as events:
            async for event in events:
                yield event_value(event)

    async def subscribe(task_id):
        async with aclosing(client.subscribe(types.SubscribeToTaskRequest(id=task_id))) as events:
            async for event in events:
                yield event_value(event)

    async def task(task_id):
        return event_value(
            types.StreamResponse(task=await client.get_task(types.GetTaskRequest(id=task_id)))
        )

    async def check_error(stream, code):
        expected = {
            -32001: TaskNotFoundError,
            -32004: UnsupportedOperationError,
            -32602: InvalidParamsError,
        }[code]
        async with aclosing(stream):
            try:
                await anext(stream)
            except expected:
                return
        raise AssertionError(f"Expected {expected.__name__}")

    try:
        if scenario == "cancel":
            try:
                async with aclosing(submit("original", {"wait_for_cancel": True})) as events:
                    task_id = (await anext(events))["id"]
                async with asyncio.timeout(5):
                    while not (directory / "provider-started").exists():  # noqa: ASYNC110 -- cross-process marker
                        await asyncio.sleep(0.01)
                for _ in range(2):
                    canceled = await client.cancel_task(types.CancelTaskRequest(id=task_id))
                    assert canceled.id == task_id
                    assert (
                        event_value(types.StreamResponse(task=canceled))["metadata"]["ralf"][
                            "state"
                        ]
                        == "cancelling"
                    )
                assert not (directory / "provider-ended").exists()
                (directory / "provider-release").touch()
                async with asyncio.timeout(5):
                    while (await task(task_id))["status"]["state"] != "canceled":  # noqa: ASYNC110 -- remote polling
                        await asyncio.sleep(0.01)
                again = await client.cancel_task(types.CancelTaskRequest(id=task_id))
                assert (
                    event_value(types.StreamResponse(task=again))["status"]["state"] == "canceled"
                )
                assert {"SendMessage", "CancelTask", "GetTask"} <= methods
            finally:
                (directory / "provider-release").touch()
        elif scenario == "input":
            async with aclosing(submit("start", {"diagnose": True})) as events:
                first = await anext(events)
                async for event in events:
                    if event.get("status", {}).get("state") == "input_required":
                        break
                else:
                    raise AssertionError("Missing native status-update prompt")
                if rest:
                    assert [remaining async for remaining in events] == []
            task_id = first["id"]
            prompt = (await task(task_id))["status"]["message"]
            assert event["status"]["message"] == prompt
            assert prompt["parts"] == [{"text": "Confirm region?"}]
            assert prompt["role"] == "ROLE_AGENT" and prompt["taskId"] == task_id
            response = types.SendMessageRequest(
                message=types.Message(
                    message_id="region",
                    task_id=task_id,
                    role=types.Role.ROLE_USER,
                    parts=[types.Part(text="eu")],
                )
            )
            async with aclosing(client.send_message(response)) as events:
                frames = [event_value(value) async for value in events]
            assert frames[0]["id"] == task_id
            observed = await task(task_id)
            assert observed["status"]["state"] == "completed"
            assert observed["artifacts"][0]["parts"] == [{"data": {"result": {"confirmed": "eu"}}}]
            history = await client.get_task(types.GetTaskRequest(id=task_id, history_length=4))
            assert [entry.message_id for entry in history.history] == [
                "start",
                prompt["messageId"],
                "region",
                task_id + ":result",
            ]
            assert history.history[2].parts[0].text == "eu"
            response.configuration.history_length = 2
            async with aclosing(client.send_message(response)) as events:
                replay = [event_value(value) async for value in events]
            assert [entry["messageId"] for entry in replay[0]["history"]] == [
                "region",
                task_id + ":result",
            ]
            assert len(replay) == 1 and replay[0]["id"] == task_id
            assert methods == {"SendStreamingMessage", "GetTask"}
        elif scenario == "context":
            async with aclosing(submit("first", {"order": "ZX-41"})) as events:
                first = [item async for item in events][0]
            context = first["contextId"]
            async with aclosing(
                submit("second", {"recall": True}, history_length=2, context_id=context)
            ) as events:
                frames = [item async for item in events]
            second = frames[0]
            assert second["contextId"] == context and second["id"] != first["id"]
            assert all(item["contextId"] == context for item in frames)
            assert second["history"][0]["messageId"] == "second"
            observed = await client.get_task(
                types.GetTaskRequest(id=second["id"], history_length=2)
            )
            assert len(observed.history) == 2
            assert [entry.role for entry in observed.history] == [
                types.Role.ROLE_USER,
                types.Role.ROLE_AGENT,
            ]
            artifact = event_value(types.StreamResponse(task=observed))["artifacts"][0]
            assert artifact["parts"][0]["data"]["result"] == {"recalled": True}
            listed = await client.list_tasks(types.ListTasksRequest(context_id=context))
            assert [value.id for value in listed.tasks] == [second["id"], first["id"]]
            assert methods == {"SendStreamingMessage", "GetTask", "ListTasks"}
        elif scenario == "list":
            identifiers = []
            for number in range(3):
                async with aclosing(submit(f"task-{number}", {"number": number})) as events:
                    identifiers.append((await anext(events))["id"])
            request = types.ListTasksRequest(
                page_size=2, status=types.TaskState.TASK_STATE_COMPLETED
            )
            first = await client.list_tasks(request)
            assert [item.id for item in first.tasks] == identifiers[:0:-1]
            assert first.total_size == 3 and first.page_size == 2 and first.next_page_token
            assert all(
                not item.artifacts and item.status.HasField("timestamp") for item in first.tasks
            )
            request.page_token = first.next_page_token
            request.include_artifacts = True
            second = await client.list_tasks(request)
            assert second.total_size == 3 and second.next_page_token == ""
            assert [item.id for item in second.tasks] == identifiers[:1]
            assert len(second.tasks[0].artifacts) == 1
            assert methods == {"SendMessage", "ListTasks"}
        elif scenario == "blocking":
            async with aclosing(submit("original", {"question": "first"})) as events:
                original = await anext(events)
                assert original["status"]["state"] == "completed"
                assert original["artifacts"][0]["parts"][0]["data"]["result"] == {
                    "echo": {"question": "first"}
                }
            assert methods == {"SendMessage"}
        else:
            await exercise(directory, scenario, submit, subscribe, task, check_error, native=native)
            if native:
                assert {"SubscribeToTask", "SendStreamingMessage"} <= methods
    finally:
        await client.close()


async def main(family, scenario, origin, directory):
    assert find_spec("relf_agent") is None
    runner = {"03": legacy, "14": current}[family]
    async with httpx.AsyncClient(
        headers={"Authorization": "Bearer test-owner"}, timeout=8, trust_env=False
    ) as http:
        await runner(http, origin, Path(directory), scenario)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
