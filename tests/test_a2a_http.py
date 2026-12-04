import asyncio
import os
import socket
import sqlite3
import subprocess
import sys
import time
from contextlib import aclosing, closing
from pathlib import Path

import httpx
import pytest


@pytest.fixture
def a2a_http_service(tmp_path, request):
    pytest.importorskip("uvicorn")
    source = Path(__file__).resolve().parents[1] / "src"
    options = getattr(request, "param", 10000)
    if isinstance(options, int):
        options = {"capacity": options}
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(128)
    port = listener.getsockname()[1]
    url = f"http://127.0.0.1:{port}/rpc"
    with (tmp_path / "http.log").open("w+") as log:
        process = subprocess.Popen(
            [
                sys.executable,
                str(Path(__file__).with_name("a2a_http_fixture.py")),
                str(tmp_path),
                str(port),
                str(listener.fileno()),
                str(options.get("capacity", 10000)),
                next(
                    (
                        mode
                        for mode in (
                            "vision-graph",
                            "vision",
                            "task-stream",
                            "native-a2a",
                            "native-rest",
                            "native-rest-context",
                            "native-rest-input",
                            "native-context",
                            "managed-context",
                            "native-input",
                            "stream",
                            "events",
                            "failure-trace",
                            "tree-events",
                        )
                        if options.get(mode)
                    ),
                    "legacy",
                ),
            ],
            pass_fds=(listener.fileno(),),
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "PYTHONPATH": str(source)},
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and process.poll() is None:
                try:
                    if (
                        httpx.get(
                            f"http://127.0.0.1:{port}/.well-known/agent-card.json", timeout=0.2
                        ).status_code
                        == 200
                    ):
                        break
                except httpx.HTTPError:
                    time.sleep(0.01)
            else:
                log.seek(0)
                pytest.fail("Loopback A2A service failed: " + log.read())
            yield url
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            listener.close()


def test_true_http_native_tasks_dedup_cancel_and_unknown_lookup(a2a_http_service):
    from relf_agent.a2a import A2AClient, A2ARemoteError

    async def check():
        client = A2AClient(a2a_http_service, headers={"Authorization": "Bearer test-owner"})
        try:
            assert (await client.discover())["preferredTransport"] == "JSONRPC"
            first = await client.send_message("real-http", {"question": "你好"})
            task = first
            async with asyncio.timeout(3):
                while task["status"]["state"] != "completed":
                    await asyncio.sleep(0.01)
                    task = await client.get_task(first["id"])
            assert task["artifacts"][0]["parts"][0]["data"]["result"] == {
                "echo": {"question": "你好"}
            }
            assert (await client.send_message("real-http", {"question": "你好"}))["id"] == first[
                "id"
            ]
            assert (await client.get_by_message("real-http"))["id"] == first["id"]
            with pytest.raises(A2ARemoteError) as late:
                await client.cancel_task(first["id"], command_id="late")
            assert late.value.rpc_code == -32002
            second = await client.send_message("waiting", {"wait": True})
            await client.cancel_task(second["id"], command_id="cancel")
            async with asyncio.timeout(3):
                while (await client.get_task(second["id"]))["status"]["state"] != "canceled":  # noqa: ASYNC110 -- remote polling has no local completion event
                    await asyncio.sleep(0.01)
        finally:
            await client.aclose()

    asyncio.run(check())


@pytest.mark.parametrize("a2a_http_service", [{"task-stream": True}], indirect=True)
def test_true_http_task_stream_disconnect_and_resubscribe(a2a_http_service, tmp_path):
    from relf_agent.a2a import A2AClient, A2AError

    async def scenario():
        client = A2AClient(a2a_http_service, headers={"Authorization": "Bearer test-owner"})
        try:
            assert (await client.discover())["capabilities"]["streaming"]
            value = {"wait_for_cancel": True}
            async with aclosing(client.stream_message("ready", value)) as original:
                first = await anext(original)
                assert first["kind"] == "task"
                with pytest.raises(A2AError, match="Close active"):
                    await client.aclose()
                async with asyncio.timeout(3):
                    while not (tmp_path / "provider-started").exists():  # noqa: ASYNC110
                        await asyncio.sleep(0.01)
            run_id = first["id"]
            assert not (tmp_path / "provider-ended").exists()
            assert (await client.get_task(run_id))["status"]["state"] == "working"
            async with aclosing(client.resubscribe_task(run_id)) as renewed:
                current = await anext(renewed)
                assert current["id"] == run_id and current["status"]["state"] == "working"
                (tmp_path / "provider-release").touch()
                artifact, completed = [event async for event in renewed]
            assert artifact["artifact"]["parts"][0]["data"]["result"] == {"echo": value}
            assert completed["final"] is True and completed["status"]["state"] == "completed"
            assert (await client.send_message("ready", value))["id"] == run_id
        finally:
            (tmp_path / "provider-release").touch()
            await client.aclose()

    asyncio.run(scenario())


@pytest.fixture
def official_sdk_python(family):
    python = os.environ.get(f"RALF_TEST_A2A_SDK{family}_PYTHON")
    if not python:
        pytest.skip(f"Set RALF_TEST_A2A_SDK{family}_PYTHON to the isolated official SDK")
    return python


@pytest.mark.parametrize(
    ("family", "a2a_http_service"),
    [("03", {"native-a2a": True}), ("14", {"task-stream": True})],
    indirect=["a2a_http_service"],
)
@pytest.mark.parametrize("scenario", ["stream", "errors"])
def test_official_a2a_clients(official_sdk_python, a2a_http_service, tmp_path, family, scenario):
    _exercise_official_a2a(official_sdk_python, a2a_http_service, tmp_path, family, scenario)


@pytest.mark.parametrize("a2a_http_service", [{"native-a2a": True}], indirect=True)
@pytest.mark.parametrize("family", ["14"])
@pytest.mark.parametrize(
    "scenario",
    ["native-stream", "native-errors", "native-cancel", "native-blocking", "native-list"],
)
def test_official_native_a2a_client(
    official_sdk_python, a2a_http_service, tmp_path, family, scenario
):
    _exercise_official_a2a(official_sdk_python, a2a_http_service, tmp_path, family, scenario)


@pytest.mark.parametrize("a2a_http_service", [{"native-rest": True}], indirect=True)
@pytest.mark.parametrize("family", ["14"])
@pytest.mark.parametrize("scenario", ["stream", "errors", "cancel", "blocking", "list"])
def test_official_http_json_a2a_client(
    official_sdk_python, a2a_http_service, tmp_path, family, scenario
):
    _exercise_official_a2a(
        official_sdk_python, a2a_http_service, tmp_path, family, "native-rest-" + scenario
    )


@pytest.mark.parametrize("family", ["14"])
@pytest.mark.parametrize(
    ("a2a_http_service", "scenario"),
    [
        ({"native-rest-context": True}, "native-rest-context"),
        ({"native-rest-input": True}, "native-rest-input"),
    ],
    indirect=["a2a_http_service"],
)
def test_official_http_json_task_conversation(
    official_sdk_python, a2a_http_service, tmp_path, family, scenario
):
    _exercise_official_a2a(official_sdk_python, a2a_http_service, tmp_path, family, scenario)


@pytest.mark.parametrize("a2a_http_service", [{"native-context": True}], indirect=True)
@pytest.mark.parametrize("family", ["14"])
def test_official_native_a2a_context(official_sdk_python, a2a_http_service, tmp_path, family):
    _exercise_official_a2a(
        official_sdk_python, a2a_http_service, tmp_path, family, "native-context"
    )


@pytest.mark.parametrize("a2a_http_service", [{"native-input": True}], indirect=True)
@pytest.mark.parametrize("family", ["14"])
def test_official_native_a2a_input(official_sdk_python, a2a_http_service, tmp_path, family):
    _exercise_official_a2a(official_sdk_python, a2a_http_service, tmp_path, family, "native-input")


def _exercise_official_a2a(python, url, tmp_path, family, scenario):
    result = subprocess.run(
        [
            python,
            "-I",
            str(Path(__file__).with_name("a2a_official_client_fixture.py")),
            family,
            scenario,
            url.removesuffix("/rpc"),
            str(tmp_path),
        ],
        env={"PATH": os.environ.get("PATH", "/usr/bin:/bin")},
        capture_output=True,
        timeout=25,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    count = {"native-list": 3, "native-context": 2, "native-input": 2}.get(
        scenario.replace("native-rest-", "native-"), 1
    )
    with closing(sqlite3.connect(tmp_path / "inbox.db")) as database:
        assert database.execute("SELECT count(*) FROM ralf_inbox").fetchone()[0] == count
    with closing(sqlite3.connect(tmp_path / "runs.db")) as database:
        assert database.execute("SELECT count(*) FROM runs").fetchone()[0] == (
            1 if scenario in {"native-input", "native-rest-input"} else count
        )


@pytest.mark.parametrize("a2a_http_service", [{"failure-trace": True}], indirect=True)
def test_true_http_failure_trace_reconnects_by_original_task(a2a_http_service):
    from relf_agent.a2a import A2AClient

    def client():
        return A2AClient(a2a_http_service, headers={"Authorization": "Bearer test-owner"})

    async def exercise():
        first = client()
        try:
            run = await first.send_message("remote-failure", {"private": "original input"})
            async with asyncio.timeout(3):
                while (await first.get_task(run["id"]))["status"]["state"] != "failed":  # noqa: ASYNC110 -- original HTTP polling
                    await asyncio.sleep(0.01)
        finally:
            await first.aclose()
        later = client()
        try:
            response = await later.get_failure_trace(run["id"])
            assert response["taskId"] == run["id"]
            (failure,) = response["failures"]
            assert failure["path"] == [run["id"]]
            assert (failure["code"], failure["nodeId"], failure["stage"]) == (
                "validation_error",
                "check",
                "binding",
            )
        finally:
            await later.aclose()

    asyncio.run(exercise())


@pytest.mark.parametrize("a2a_http_service", [1], indirect=True)
def test_full_inbox_preserves_http_lookup_replay_and_cancellation(a2a_http_service, tmp_path):
    """P3-3 preparation: existing controls remain reachable at receipt capacity."""
    from relf_agent.a2a import A2AClient, A2ARemoteError

    async def check():
        client = A2AClient(a2a_http_service, headers={"Authorization": "Bearer test-owner"})
        try:
            original = await client.send_message("held", {"wait_for_cancel": True})
            assert original["status"]["state"] in {"submitted", "working"}
            async with asyncio.timeout(3):
                while not (tmp_path / "provider-started").exists():  # noqa: ASYNC110 -- signal from the independent service process
                    await asyncio.sleep(0.01)
            with pytest.raises(A2ARemoteError) as full:
                await client.send_message("overflow", {"wait_for_cancel": True})
            assert full.value.rpc_code == -32603
            assert (await client.send_message("held", {"wait_for_cancel": True}))["id"] == original[
                "id"
            ]
            assert (await client.get_by_message("held"))["id"] == original["id"]
            assert (await client.get_task(original["id"]))["status"]["state"] in {
                "submitted",
                "working",
            }
            canceled = await client.cancel_task(original["id"], command_id="cancel-at-capacity")
            assert canceled["metadata"]["ralf"]["state"] == "cancelling"
            assert not (tmp_path / "provider-ended").exists()
            (tmp_path / "provider-release").touch()
            async with asyncio.timeout(3):
                while canceled["status"]["state"] != "canceled":  # noqa: ASYNC110 -- external HTTP authority has no local completion event
                    await asyncio.sleep(0.01)
                    canceled = await client.get_task(original["id"])
            assert (await client.get_by_message("held"))["status"]["state"] == "canceled"
            assert (await client.send_message("held", {"wait_for_cancel": True}))["id"] == original[
                "id"
            ]
            assert (tmp_path / "provider-ended").exists()
        finally:
            (tmp_path / "provider-release").touch()
            await client.aclose()

    asyncio.run(check())
    with sqlite3.connect(tmp_path / "inbox.db") as database:
        assert database.execute("SELECT count(*) FROM ralf_inbox").fetchone()[0] == 1
    with sqlite3.connect(tmp_path / "runs.db") as database:
        assert database.execute("SELECT count(*) FROM runs").fetchone()[0] == 1


@pytest.mark.parametrize("a2a_http_service", [{"capacity": 1, "events": True}], indirect=True)
def test_true_http_event_cursor_reconnect_keeps_original_business(a2a_http_service, tmp_path):
    async def run():
        from relf_agent import EventCursor
        from relf_agent.a2a import A2AClient

        client = A2AClient(a2a_http_service, headers={"Authorization": "Bearer test-owner"})
        try:
            task = await client.send_message("original-events", {"wait_for_cancel": True})
            first = await client.get_events(task["id"], limit=1)
            assert [record["event"]["seq"] for record in first["events"]] == [1]
            saved = first["cursor_token"]
        finally:
            await client.aclose()
        client = A2AClient(a2a_http_service, headers={"Authorization": "Bearer test-owner"})
        try:
            async with asyncio.timeout(3):
                while not (tmp_path / "provider-started").exists():  # noqa: ASYNC110 -- independent service process marker
                    await asyncio.sleep(0.01)
            assert (await client.get_task(task["id"]))["metadata"]["ralf"]["state"] == "running"
            page = await client.get_events(task["id"], cursor=saved)
            assert all(record["event"]["seq"] > 1 for record in page["events"])
            assert EventCursor.from_token(page["cursor_token"]).after >= 1
            await client.cancel_task(task["id"], command_id="explicit-cancel")
            (tmp_path / "provider-release").touch()
            async with asyncio.timeout(3):
                while (await client.get_task(task["id"]))["status"]["state"] != "canceled":  # noqa: ASYNC110 -- external authority polling
                    await asyncio.sleep(0.01)
            rest = await client.get_events(task["id"], cursor=page["cursor_token"])
            records = [*first["events"], *page["events"], *rest["events"]]
            assert [record["event"]["seq"] for record in records] == list(
                range(1, len(records) + 1)
            )
            assert records[-1]["event"]["kind"] == "run_cancelled"
            assert (await client.get_by_message("original-events"))["id"] == task["id"]
        finally:
            (tmp_path / "provider-release").touch()
            await client.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("a2a_http_service", [{"stream": True}], indirect=True)
def test_true_http_sse_disconnect_resumes_a_live_model(a2a_http_service, tmp_path):
    from relf_agent.a2a import A2AClient

    from .test_a2a_event_stream import decode_events

    async def run():
        auth = {"Authorization": "Bearer test-owner"}
        async with httpx.AsyncClient(headers=auth, timeout=5) as http:
            async with aclosing(A2AClient(a2a_http_service, client=http, headers=auth)) as client:
                task = await client.send_message("original-sse", {"wait_for_cancel": True})
                task_id = task["id"]
                target = a2a_http_service + "/events"
                try:
                    prefix = []
                    async with http.stream("GET", target, params={"id": task_id}) as response:
                        pending = []
                        async for line in response.aiter_lines():
                            if line:
                                pending.append(line)
                                continue
                            (row,) = decode_events("\n".join(pending) + "\n\n")
                            pending.clear()
                            prefix.append(row)
                            if row["event"]["kind"] == "agent_update":
                                assert row["event"]["data"]["kind"] == "model_delta"
                                assert row["event"]["data"]["payload"] == {"text": "live"}
                                break
                        else:
                            pytest.fail("The live model delta was not visible before completion")
                    assert (await client.get_task(task_id))["metadata"]["ralf"][
                        "state"
                    ] == "running"
                    assert not (tmp_path / "provider-ended").exists()
                    (tmp_path / "provider-release").touch()
                    tail = await http.get(
                        target,
                        params={"id": task_id},
                        headers={"Last-Event-ID": prefix[-1]["cursor_token"]},
                    )
                    assert tail.status_code == 200
                    all_rows = [*prefix, *decode_events(tail.text)]
                    assert (await client.get_events(task_id))["events"] == all_rows
                    assert all_rows[-1]["event"]["kind"] == "run_succeeded"
                    assert (await client.get_by_message("original-sse"))["id"] == task_id
                finally:
                    (tmp_path / "provider-release").touch()

    asyncio.run(run())


@pytest.mark.parametrize("a2a_http_service", [{"stream": True}], indirect=True)
def test_sdk_subscribes_to_live_update_then_reconnects_with_its_cursor(a2a_http_service, tmp_path):
    from relf_agent import A2AClient, Scope

    async def run():
        auth = {"Authorization": "Bearer test-owner"}
        async with aclosing(A2AClient(a2a_http_service, headers=auth)) as client:
            task = await client.send_message("sdk-stream", {"wait_for_cancel": True})
            try:
                async with aclosing(client.stream_updates(task["id"], scope=Scope())) as updates:
                    prefix = []
                    async for row in updates:
                        prefix.append(row.envelope.to_dict())
                        if row.kind == "model_delta":
                            assert row.data == {"text": "live"} and not row.authoritative
                            break
                    else:
                        pytest.fail("The SDK did not deliver the in-flight model delta")
                assert (await client.get_task(task["id"]))["metadata"]["ralf"]["state"] == "running"
                assert not (tmp_path / "provider-ended").exists()
                (tmp_path / "provider-release").touch()
                async with aclosing(
                    client.subscribe_events(task["id"], scope=Scope(), after=updates.cursor)
                ) as resumed:
                    rest = [row.to_dict() async for row in resumed]
                assert rest and rest[-1]["event"]["kind"] == "run_succeeded"
                assert (await client.get_events(task["id"]))["events"] == prefix + rest
                assert (await client.get_by_message("sdk-stream"))["id"] == task["id"]
            finally:
                (tmp_path / "provider-release").touch()

    asyncio.run(run())


@pytest.mark.parametrize(
    "a2a_http_service", [{"vision": True}, {"vision-graph": True}], indirect=True
)
def test_sdk_submits_inline_image_and_reads_original_events_over_http(a2a_http_service):
    from relf_agent import A2AClient, Scope

    from .test_vision_inputs import vision

    async def run():
        auth = {"Authorization": "Bearer test-owner"}
        async with aclosing(A2AClient(a2a_http_service, headers=auth)) as client:
            assert "image/png" in (await client.discover())["defaultInputModes"]
            task = await client.send_message("image-original", vision())
            async with aclosing(client.stream_updates(task["id"], scope=Scope())) as updates:
                rows = [event async for event in updates]
            assert any(
                event.kind == "model_delta" and event.data == {"text": "live"} for event in rows
            )
            assert rows[-1].source_kind == "run_succeeded"
            assert (await client.get_events(task["id"]))["events"] == [
                event.envelope.to_dict() for event in rows
            ]
            finished = await client.get_by_message("image-original")
            result = finished["artifacts"][0]["parts"][0]["data"]["result"]
            assert result == {"prompt": vision().text, "formats": ["image/png"]}

    asyncio.run(run())


@pytest.mark.parametrize("a2a_http_service", [{"tree-events": True}], indirect=True)
def test_true_http_tree_resume_delivers_original_nested_progress(a2a_http_service):
    from relf_agent import A2AClient, RunTreeCursor, Scope

    async def check():
        async with aclosing(
            A2AClient(
                a2a_http_service,
                headers={"Authorization": "Bearer test-owner"},
            )
        ) as client:
            task = await client.send_message("tree-http", {"question": "check"})
            task_id = task["id"]
            page = await client.get_tree_events(task_id, scope=Scope(), limit=1)
            (first,) = page.events
            before = RunTreeCursor.from_dict(first.cursor.to_dict())
            async with asyncio.timeout(8):
                async with aclosing(
                    client.stream_tree_updates(
                        task_id,
                        scope=Scope(),
                        after=before,
                        page_size=2,
                    )
                ) as stream:
                    tail = [row async for row in stream]
            assert any(row.event.kind == "model_delta" and len(row.path) == 3 for row in tail)
            assert (
                len({(row.path, row.event.cursor.after) for row in [first, *tail]}) == len(tail) + 1
            )
            completed = await client.get_task(task_id)
            assert completed["status"]["state"] == "completed"

    asyncio.run(check())


@pytest.mark.parametrize("a2a_http_service", [{"native-input": True}], indirect=True)
def test_relf_native_client_stream_clarify_reconnect_and_cancel(a2a_http_service):
    from relf_agent import A2AClient

    async def scenario():
        async with aclosing(
            A2AClient(
                a2a_http_service,
                headers={"Authorization": "Bearer test-owner"},
                protocol_version="1.0",
            )
        ) as client:
            await client.discover()
            async with aclosing(
                client.stream_message("begin", "diagnose", history_length=1)
            ) as stream:
                first = await anext(stream)
                task_id = first["id"]
                assert first["history"][0]["messageId"] == "begin"
                async for update in stream:
                    if update.get("status", {}).get("state") == "input-required":
                        assert update["status"]["message"]["parts"][0]["text"] == "Confirm region?"
                        break
                else:
                    pytest.fail("Native stream did not deliver the question")

            async with aclosing(client.resubscribe_task(task_id)) as stream:
                observed = await anext(stream)
                assert observed["id"] == task_id and observed["status"]["state"] == "input-required"
            async with aclosing(client.stream_message("region", "eu", task_id=task_id)) as stream:
                frames = [item async for item in stream]
            assert frames[0]["id"] == task_id
            assert frames[-1]["final"] and frames[-1]["status"]["state"] == "completed"
            assert (await client.get_task(task_id, history_length=2))["history"][0][
                "messageId"
            ] == "region"

            second = await client.send_message("cancel-me", "diagnose", return_immediately=False)
            assert second["status"]["state"] == "input-required"
            canceled = await client.cancel_task(second["id"], command_id="cancel")
            assert canceled["status"]["state"] == "canceled"

    asyncio.run(scenario())


@pytest.mark.parametrize("transport", ["jsonrpc", "rest"])
def test_relf_native_client_against_independent_official_server(tmp_path, transport):
    from relf_agent import A2AClient, A2ARemoteError

    python = os.environ.get("RALF_TEST_A2A_SDK14_SERVER_PYTHON")
    if not python:
        pytest.skip("Set RALF_TEST_A2A_SDK14_SERVER_PYTHON for the independent server")
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(64)
    port = listener.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    fixture = Path(__file__).with_name("a2a_official_server_fixture.py")
    path = "/a2a" if transport == "rest" else "/rpc"

    async def scenario():
        async with aclosing(
            A2AClient(origin + path, protocol_version="1.0", transport=transport)
        ) as client:
            card = await client.discover()
            assert card["name"] == "Independent A2A peer"
            direct = await client.send_message("direct", "question")
            assert direct["kind"] == "message"
            assert direct["parts"] == [{"kind": "text", "text": "Independent peer response"}]
            async with aclosing(client.stream_message("new-task", {"ref": "original"})) as stream:
                events = [event async for event in stream]
            assert events[0]["kind"] == "task"
            task_id = events[0]["id"]
            assert events[-1]["status"]["state"] == "completed"
            assert events[-1]["taskId"] == task_id
            observed = await client.get_task(task_id)
            assert observed["artifacts"][0]["parts"] == [
                {"kind": "data", "data": "scalar artifact"}
            ]
            page = await client.list_tasks(context_id=events[0]["contextId"], page_size=2)
            assert [task["id"] for task in page["tasks"]] == [task_id]
            with pytest.raises(A2ARemoteError) as missing:
                await client.get_task("missing-original")
            assert missing.value.rpc_code == -32001
            if transport == "rest":
                async with aclosing(client.resubscribe_task("missing-original")) as stream:
                    with pytest.raises(A2ARemoteError) as absent:
                        await anext(stream)
                assert absent.value.rpc_code == -32001

    with (tmp_path / "official-server.log").open("w+") as log:
        process = subprocess.Popen(
            [python, "-I", str(fixture), str(port), str(listener.fileno()), transport],
            pass_fds=(listener.fileno(),),
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin")},
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and process.poll() is None:
                try:
                    if httpx.get(origin + "/.well-known/agent-card.json", timeout=0.2).is_success:
                        break
                except httpx.HTTPError:
                    time.sleep(0.01)
            else:
                log.seek(0)
                pytest.fail("Official loopback peer failed to start: " + log.read())
            asyncio.run(scenario())
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            listener.close()


@pytest.mark.parametrize("a2a_http_service", [{"native-rest": True}], indirect=True)
@pytest.mark.parametrize("cancel", [False, True])
def test_relf_rest_client_reconnects_without_restarting_the_original_task(
    a2a_http_service, tmp_path, cancel
):
    from relf_agent import A2AClient

    def connect():
        return A2AClient(
            a2a_http_service.removesuffix("/rpc") + "/a2a",
            protocol_version="1.0",
            transport="rest",
            headers={"Authorization": "Bearer test-owner"},
        )

    async def run():
        value = {"wait_for_cancel": True}
        try:
            async with aclosing(connect()) as first:
                async with aclosing(first.stream_message("original", value)) as events:
                    accepted = await anext(events)
                    async with asyncio.timeout(5):
                        while not (tmp_path / "provider-started").exists():  # noqa: ASYNC110
                            await asyncio.sleep(0.02)
            task_id = accepted["id"]
            assert not (tmp_path / "provider-ended").exists()
            async with aclosing(connect()) as restored:
                assert (await restored.get_task(task_id))["status"]["state"] == "working"
                async with aclosing(restored.resubscribe_task(task_id)) as stream:
                    assert (await anext(stream))["id"] == task_id
                    if cancel:
                        requested = await restored.cancel_task(
                            task_id, command_id="original-cancel"
                        )
                        assert requested["metadata"]["ralf"]["state"] == "cancelling"
                    (tmp_path / "provider-release").touch()
                    updates = [event async for event in stream]
                assert updates[-1]["taskId"] == task_id
                assert updates[-1]["status"]["state"] == ("canceled" if cancel else "completed")
                assert (await restored.send_message("original", value))["id"] == task_id
            with closing(sqlite3.connect(tmp_path / "inbox.db")) as inbox:
                assert inbox.execute("SELECT COUNT(*) FROM ralf_inbox").fetchone()[0] == 1
            with closing(sqlite3.connect(tmp_path / "runs.db")) as store:
                assert store.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
        finally:
            (tmp_path / "provider-release").touch()

    asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.parametrize("a2a_http_service", [{"native-context": True}], indirect=True)
def test_relf_native_client_continues_context_and_pages_tasks(a2a_http_service):
    from relf_agent import A2AClient

    async def scenario():
        async with aclosing(
            A2AClient(
                a2a_http_service,
                headers={"Authorization": "Bearer test-owner"},
                protocol_version="1.0",
            )
        ) as client:
            first = await client.send_message("seed", {"order": "ZX-41"}, return_immediately=False)
            context_id = first["contextId"]
            follow_up = await client.send_message(
                "follow",
                {"recall": True},
                context_id=context_id,
                history_length=2,
                return_immediately=False,
            )
            assert follow_up["id"] != first["id"] and follow_up["contextId"] == context_id
            assert follow_up["artifacts"][0]["parts"][0]["data"]["result"] == {"recalled": True}
            page = await client.list_tasks(context_id=context_id, page_size=1, history_length=1)
            assert page["tasks"][0]["id"] == follow_up["id"] and page["nextPageToken"]
            next_page = await client.list_tasks(
                context_id=context_id, page_size=1, page_token=page["nextPageToken"]
            )
            assert next_page["tasks"][0]["id"] == first["id"]
            assert not next_page["nextPageToken"]

    asyncio.run(scenario())


@pytest.mark.parametrize("a2a_http_service", [{"native-a2a": True}], indirect=True)
def test_native_tool_source_reconnects_to_real_http_receipt(a2a_http_service):
    from relf_agent import A2AClient, A2AToolSource, Scope
    from relf_agent.types import InvocationContext

    def open_client():
        return A2AClient(
            a2a_http_service,
            headers={"Authorization": "Bearer test-owner"},
            protocol_version="1.0",
            native_receipts=True,
        )

    async def scenario():
        context = InvocationContext(Scope(), "parent", "action", "attempt", "http-effect", "epoch")
        async with aclosing(open_client()) as client:
            source = A2AToolSource(client)
            (tool,) = await source.list_tools()
            invoked = await source.call_tool(
                tool, {"message_id": context.effect_key, "input": {"ref": 81}}, context
            )
            assert invoked["result"] == {"echo": {"ref": 81}}
        async with aclosing(open_client()) as client:
            source = A2AToolSource(client)
            await source.list_tools()
            assert await source.reconcile({}, context) == invoked

    asyncio.run(scenario())


@pytest.mark.parametrize("a2a_http_service", [{"native-a2a": True}], indirect=True)
@pytest.mark.parametrize("format_name", ["json", "toml"])
def test_declared_a2a_tool_approves_and_calls_real_http_peer(
    a2a_http_service, format_name, tmp_path, monkeypatch
):
    import json

    from relf_agent import GraphNode, GraphWorkflowSpec, RuntimeBuilder, ValueRef
    from relf_agent.runtime_config import load_catalog

    from .test_a2a_tool_configuration import ENV, declaration

    monkeypatch.setenv(ENV, "test-owner")
    path = tmp_path / f"catalog.{format_name}"
    tools = declaration(url=a2a_http_service)
    if format_name == "json":
        content = json.dumps(
            {
                "schema_version": 1,
                "default": {"name": "client", "version": "1"},
                "profiles": [
                    {
                        "name": "client",
                        "version": "1",
                        "providers": {},
                        "components": {"tools": tools},
                    }
                ],
            }
        )
    else:
        content = f"""
schema_version = 1
[default]
name = "client"
version = "1"
[[profiles]]
name = "client"
version = "1"
[profiles.providers]
[profiles.components.tools]
adapter = "a2a"
[[profiles.components.tools.config.peers]]
name = "inventory"
url = "{a2a_http_service}"
version = "1"
bearer_token_env = "{ENV}"
"""
    path.write_text(content, encoding="utf-8")

    async def scenario():
        selected = load_catalog(path).default
        definition = GraphWorkflowSpec(
            "inventory", [GraphNode("lookup", tool="inventory")], output=ValueRef("lookup")
        )
        async with await RuntimeBuilder().abuild(selected, tmp_path / "parent.sqlite") as engine:
            handle = engine.submit(definition, {"input": {"ref": 82}}, command_id="original")
            waiting = await engine.drive(handle.run_id)
            assert waiting.state == "waiting_approval"
            (review,) = waiting.pending
            engine.approve(handle.run_id, review["action_id"], review["digest"], command_id="allow")
            result = await engine.drive(handle.run_id)
            assert result.state == "succeeded", result
            assert result.result["result"] == {"echo": {"ref": 82}}
            assert (
                engine.submit(definition, {"input": {"ref": 82}}, command_id="original") == handle
            )
        with sqlite3.connect(tmp_path / "runs.db") as database:
            assert database.execute("SELECT count(*) FROM runs").fetchone()[0] == 1

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("a2a_http_service", "contextual"),
    [({"native-a2a": True}, False), ({"managed-context": True}, True)],
    indirect=["a2a_http_service"],
    ids=["stateless", "contextual"],
)
def test_temporal_profile_uses_declared_a2a_tool(a2a_http_service, contextual, monkeypatch):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if not address or not os.getenv("RALF_TEST_POSTGRES_DSN"):
        pytest.skip("requires actual Temporal and PostgreSQL")
    import json
    import uuid

    from temporalio.client import Client

    import relf_agent as r

    from .test_a2a_tool_configuration import ENV, declaration

    monkeypatch.setenv(ENV, "test-owner")

    class Parent:
        identity = {"kind": "a2a-profile-probe", "version": "1"}

        async def complete(self, messages, tools):
            if messages[-1]["role"] == "tool":
                return r.ModelResponse(output=json.loads(messages[-1]["content"]))
            return r.ModelResponse(
                tool_calls=(r.ToolCall("inventory", json.loads(messages[-1]["content"]), "once"),)
            )

    async def scenario():
        registry = r.ComponentRegistry()
        registry.register("provider", "declared-a2a-probe", lambda config, context: Parent())
        profile = r.TemporalProfile(
            "a2a",
            "1",
            {"default": {"adapter": "declared-a2a-probe"}},
            {
                "tools": declaration(url=a2a_http_service, contextual=contextual),
                "effect_journal": {
                    "adapter": "postgres",
                    "config": {
                        "dsn_env": "RALF_TEST_POSTGRES_DSN",
                        "backend_id": "declared-a2a-effects",
                        "initialize": True,
                    },
                },
            },
        )
        queue = "declared-a2a-" + uuid.uuid4().hex
        client = await Client.connect(address)
        assembly = await r.TemporalRuntimeBuilder(registry).abuild(
            profile, scope=r.Scope("a2a", queue)
        )
        try:
            await assembly.start_worker(client, task_queue=queue)
            engine = assembly.create_engine(client, task_queue=queue)
            definition = r.AgentSpec("parent", "Delegate once.", ("inventory",))

            async def execute(command_id, arguments):
                handle = await engine.submit(definition, arguments, command_id=command_id)
                waiting = await engine.drive(handle.run_id)
                assert waiting.state == "waiting_approval", waiting
                (review,) = waiting.pending
                await engine.approve(
                    handle.run_id,
                    review["action_id"],
                    review["digest"],
                    command_id="allow-" + command_id,
                )
                done = await engine.drive(handle.run_id)
                assert done.state == "succeeded", done
                await r.replay_temporal_history(
                    await client.get_workflow_handle(handle.run_id).fetch_history(),
                    namespace=client.namespace,
                )
                return done.result

            initial = await execute("first", {"input": {"order": "ZX-41"}})
            assert initial["result"] == {"echo": {"order": "ZX-41"}}
            if contextual:
                context_id = initial["context_id"]
                latest = await execute(
                    "next", {"input": {"recall": True}, "context_id": context_id}
                )
                assert latest["context_id"] == context_id
                assert latest["task_id"] != initial["task_id"]
                assert latest["result"] == {"recalled": True}
            else:
                assert set(initial) == {"task_id", "state", "result"}
        finally:
            await assembly.aclose(wait_timeout=20)

    asyncio.run(asyncio.wait_for(scenario(), 65))


@pytest.mark.parametrize("a2a_http_service", [{"managed-context": True}], indirect=True)
def test_profile_delegates_a_second_turn_to_same_http_context(
    a2a_http_service, monkeypatch, tmp_path
):
    from relf_agent import GraphNode, GraphWorkflowSpec, RuntimeBuilder, ValueRef

    from .test_a2a_tool_configuration import ENV, declaration, profile

    monkeypatch.setenv(ENV, "test-owner")

    async def scenario():
        selected = profile(declaration(url=a2a_http_service, contextual=True))
        graph = GraphWorkflowSpec(
            "remote-context", [GraphNode("route", tool="inventory")], output=ValueRef("route")
        )
        async with await RuntimeBuilder().abuild(selected, tmp_path / "context.sqlite") as engine:

            async def send(cmd, arguments):
                handle = engine.submit(graph, arguments, command_id=cmd)
                waiting = await engine.drive(handle.run_id)
                assert waiting.state == "waiting_approval"
                (review,) = waiting.pending
                engine.approve(
                    handle.run_id, review["action_id"], review["digest"], command_id=cmd + "-ok"
                )
                done = await engine.drive(handle.run_id)
                assert done.state == "succeeded", done
                return done.result

            first = await send("first", {"input": {"order": "ZX-41"}})
            second = await send(
                "next", {"input": {"recall": True}, "context_id": first["context_id"]}
            )
            assert second["context_id"] == first["context_id"]
            assert second["task_id"] != first["task_id"]
            assert second["result"] == {"recalled": True}
        with sqlite3.connect(tmp_path / "runs.db") as database:
            assert database.execute("SELECT count(*) FROM runs").fetchone()[0] == 2

    asyncio.run(scenario())
