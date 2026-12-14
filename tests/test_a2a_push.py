import asyncio
import json
import os
import sqlite3
import uuid
from contextlib import asynccontextmanager

import httpx
import pytest

import relf_agent as r

from .test_a2a_v1 import make_app, message, rpc


def test_a2a_push_is_advertised_only_with_a_host_dispatcher(tmp_path):
    async def run():
        target = "https://receiver.example/hooks/a2a"
        async with r.A2APushNotifications(
            tmp_path / "push.sqlite",
            targets={r.Scope(): {target: None}},
        ) as push:
            app, engine, inbox = make_app(tmp_path, enable_v1_jsonrpc=True, task_push=push)
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
                    legacy = await client.get("http://test/.well-known/agent-card.json")
                    native = await client.get(
                        "http://test/.well-known/agent-card.json", headers={"A2A-Version": "1.0"}
                    )
                    assert legacy.json()["capabilities"]["pushNotifications"] is False
                    assert native.json()["capabilities"]["pushNotifications"] is True
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())


TARGET = "https://receiver.example/hooks/a2a"
BASE = "http://test/a2a"
HEADERS = {"Authorization": "Bearer trusted", "A2A-Version": "1.0"}


async def _dispatch_until(push, app, *, expected=1):
    async with asyncio.timeout(4):
        while True:
            delivered = await push.dispatch_once(app)
            if delivered == expected:
                return
            await asyncio.sleep(0.02)


def test_push_inline_registration_retries_the_original_snapshot_after_reopen(tmp_path):
    attempts = []

    async def receiver(request):
        attempts.append(
            (
                str(request.url),
                request.headers["idempotency-key"],
                request.content,
                request.headers["x-a2a-notification-token"],
                request.headers["authorization"],
            )
        )
        if len(attempts) == 1:
            raise httpx.ReadTimeout("reply lost", request=request)
        return httpx.Response(204)

    def store():
        return r.A2APushNotifications(
            tmp_path / "push.sqlite",
            targets={r.Scope(): {TARGET: "host-credential"}},
            transport=httpx.MockTransport(receiver),
            poll_interval=0.01,
        )

    async def run():
        body = message("order")
        body["configuration"]["taskPushNotificationConfig"] = {
            "id": "notification",
            "url": TARGET,
            "token": "client-token",
            "authentication": {"scheme": "Bearer"},
        }
        async with store() as push:
            app, engine, inbox = make_app(
                tmp_path,
                [r.ModelResponse(output={"written": 7})],
                task_push=push,
                enable_v1_jsonrpc=True,
                rest_url=BASE,
            )
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    response = (await rpc(http, "SendMessage", body)).json()
                    task = response["result"]["task"]
                    assert (await rpc(http, "SendMessage", body)).json()["result"]["task"] == task
                    configs = (
                        await http.get(
                            f"{BASE}/tasks/{task['id']}/pushNotificationConfigs",
                            headers=HEADERS,
                        )
                    ).json()["configs"]
                    assert configs == [
                        {
                            "id": "notification",
                            "taskId": task["id"],
                            "url": TARGET,
                            "authentication": {"scheme": "Bearer"},
                        }
                    ]
                    assert inbox.envelope(engine.scope, "original").payload["_relfPush"]
                    assert "client-token" not in repr(
                        inbox.envelope(engine.scope, "original").payload
                    )
                    changed = message("order")
                    changed["configuration"]["taskPushNotificationConfig"] = {
                        "id": "notification",
                        "url": TARGET,
                        "token": "changed",
                    }
                    assert (await rpc(http, "SendMessage", changed)).json()["error"][
                        "code"
                    ] == -32602
                    assert await push.dispatch_once(app) == 0
                    assert len(attempts) == 1
                    assert (await engine.drive(task["id"])).state == "succeeded"
                    assert engine.providers["default"].calls == 1
            finally:
                engine.close()
                inbox.close()

        async with store() as push:
            app, engine, inbox = make_app(
                tmp_path,
                task_push=push,
                enable_v1_jsonrpc=True,
                rest_url=BASE,
            )
            try:
                await _dispatch_until(push, app)
                assert attempts[0] == attempts[1]
                await _dispatch_until(push, app)
                assert len(attempts) == 3
                first = json.loads(attempts[0][2])
                terminal = json.loads(attempts[2][2])
                assert first["task"]["status"]["state"] == "TASK_STATE_SUBMITTED"
                assert terminal["task"]["status"]["state"] == "TASK_STATE_COMPLETED"
                assert terminal["task"]["id"] == first["task"]["id"]
                assert terminal["task"]["artifacts"][0]["parts"] == [
                    {"data": {"result": {"written": 7}}}
                ]
                assert attempts[2][3:] == ("client-token", "Bearer host-credential")
                assert attempts[0][1] != attempts[2][1]
                assert await push.dispatch_once(app) == 0
                assert engine.providers["default"].calls == 0
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())


def test_push_rest_management_is_scoped_and_rejects_unsafe_targets_before_submission(tmp_path):
    async def run():
        trusted, foreign = r.Scope(), r.Scope("a2a", "foreign")
        seen = []

        async def receiver(request):
            seen.append(str(request.url))
            return httpx.Response(302, headers={"Location": "http://127.0.0.1/forbidden"})

        async with r.A2APushNotifications(
            tmp_path / "push.sqlite",
            targets={trusted: {TARGET: None}, foreign: {TARGET: None}},
            transport=httpx.MockTransport(receiver),
        ) as push:
            app, engine, inbox = make_app(
                tmp_path,
                enable_v1_jsonrpc=True,
                rest_url=BASE,
                task_push=push,
            )
            other = r.LocalEngine(
                r.SQLiteStore(tmp_path / "foreign.sqlite"),
                providers={},
                tools=r.ToolRegistry(),
                scope=foreign,
            )
            authenticate = app._authenticate

            async def auth(headers):
                if headers.get("authorization") == "Bearer foreign":
                    return foreign
                return await authenticate(headers)

            app._authenticate = auth
            app._engine_for_scope = {trusted: engine, foreign: other}.__getitem__
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    for config in (
                        {"url": "http://127.0.0.1/callback"},
                        {"url": "https://attacker.example/callback"},
                        {"url": TARGET + "?redirect=http://127.0.0.1"},
                        {"url": TARGET, "token": "line\rinjection"},
                        {
                            "url": TARGET,
                            "authentication": {"scheme": "Bearer", "credentials": "abc"},
                        },
                    ):
                        invalid = message("order")
                        invalid["configuration"]["taskPushNotificationConfig"] = config
                        error = (await rpc(http, "SendMessage", invalid)).json()["error"]
                        assert error["code"] == -32602
                        assert inbox.pending(trusted) == []
                    task = (await rpc(http, "SendMessage", message("order"))).json()["result"][
                        "task"
                    ]
                    root = BASE + "/tasks/" + task["id"] + "/pushNotificationConfigs"
                    first = await http.post(
                        root, json={"id": "first", "url": TARGET}, headers=HEADERS
                    )
                    assert first.json()["id"] == "first"
                    second = await rpc(
                        http,
                        "CreateTaskPushNotificationConfig",
                        {"taskId": task["id"], "id": "second", "url": TARGET},
                    )
                    assert second.json()["result"]["id"] == "second"
                    page = (await http.get(root, headers=HEADERS, params={"pageSize": 1})).json()
                    assert page["configs"] == [first.json()] and page["nextPageToken"]
                    next_page = (
                        await http.get(
                            root,
                            headers=HEADERS,
                            params={"pageSize": 1, "pageToken": page["nextPageToken"]},
                        )
                    ).json()
                    assert next_page == {"configs": [second.json()["result"]], "nextPageToken": ""}
                    denied = await http.get(
                        root + "/first",
                        headers={
                            "Authorization": "Bearer foreign",
                            "A2A-Version": "1.0",
                        },
                    )
                    assert denied.status_code in {401, 404} and TARGET not in denied.text
                    assert await push.dispatch_once(app, limit=1) == 0
                    assert seen == [TARGET]
                    for _ in range(2):
                        assert (await http.delete(root + "/first", headers=HEADERS)).json() == {}
                    assert (await http.get(root + "/first", headers=HEADERS)).status_code == 404
                    assert (await http.get(root, headers=HEADERS)).json()["configs"] == [
                        second.json()["result"]
                    ]
            finally:
                engine.close()
                other.close()
                inbox.close()

    asyncio.run(run())


def test_push_delete_waits_for_started_delivery_and_blocks_later_sends(tmp_path):
    async def run():
        started, release = asyncio.Event(), asyncio.Event()
        received = []

        async def receiver(request):
            started.set()
            received.append(request.content)
            await release.wait()
            return httpx.Response(204)

        async with r.A2APushNotifications(
            tmp_path / "push.sqlite",
            targets={r.Scope(): {TARGET: None}},
            transport=httpx.MockTransport(receiver),
            poll_interval=0.01,
        ) as push:
            app, engine, inbox = make_app(
                tmp_path,
                [r.ModelResponse(output="finished")],
                task_push=push,
                enable_v1_jsonrpc=True,
            )
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    task = (await rpc(http, "SendMessage", message("order"))).json()["result"][
                        "task"
                    ]
                    params = {"taskId": task["id"], "id": "config"}
                    assert (
                        "result"
                        in (
                            await rpc(
                                http, "CreateTaskPushNotificationConfig", {**params, "url": TARGET}
                            )
                        ).json()
                    )
                    async with asyncio.TaskGroup() as tasks:
                        dispatching = tasks.create_task(push.dispatch_once(app))
                        await started.wait()
                        deleting = tasks.create_task(
                            rpc(http, "DeleteTaskPushNotificationConfig", params)
                        )
                        await asyncio.sleep(0)
                        assert not deleting.done()
                        release.set()
                    assert dispatching.result() == 1
                    assert deleting.result().json()["result"] == {}
                    assert (await engine.drive(task["id"])).state == "succeeded"
                    assert await push.dispatch_once(app) == 0 and len(received) == 1
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())


@pytest.mark.skipif(
    not all(
        os.environ.get(name) for name in ("RALF_TEST_TEMPORAL_ADDRESS", "RALF_TEST_POSTGRES_DSN")
    ),
    reason="requires real Temporal and PostgreSQL",
)
def test_push_retries_original_temporal_task_after_worker_and_dispatcher_restart(tmp_path):
    from temporalio.client import Client

    from relf_agent.errors import AuthorizationDenied

    responses = []

    async def receiver(request):
        responses.append((request.headers["idempotency-key"], request.content))
        if len(responses) == 1:
            raise httpx.ReadTimeout("receiver committed but response was lost", request=request)
        return httpx.Response(204)

    class Provider:
        identity = {"kind": "a2a-push-temporal-probe", "version": "1"}

        async def complete(self, messages, tools):
            assert "taskPushNotificationConfig" not in repr(messages)
            return r.ModelResponse(output={"acknowledged": True})

    async def scenario():
        queue = "a2a-push-" + uuid.uuid4().hex
        scope = r.Scope("a2a-push", queue)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])

        async def authenticate(headers):
            if headers.get("authorization") != "Bearer trusted":
                raise AuthorizationDenied("No trusted fixture Scope")
            return scope

        @asynccontextmanager
        async def host():
            runtime = r.TemporalRuntime(providers={"default": Provider()}, tools=r.ToolRegistry())
            engine = r.TemporalEngine(
                client,
                scope=scope,
                task_queue=queue,
                release=runtime.manifest,
            )
            async with (
                await r.PostgresInbox.connect(
                    os.environ["RALF_TEST_POSTGRES_DSN"],
                    backend_id="push-inbox",
                ) as inbox,
                r.A2APushNotifications(
                    tmp_path / "push.sqlite",
                    targets={scope: {TARGET: None}},
                    transport=httpx.MockTransport(receiver),
                    poll_interval=0.01,
                ) as push,
                r.build_temporal_worker(client, task_queue=queue, runtime=runtime),
            ):
                await inbox.initialize()
                app = r.A2AApplication(
                    engine_for_scope=lambda _: engine,
                    spec=r.AgentSpec("push", "Handle the task"),
                    inbox=inbox,
                    authenticate=authenticate,
                    url="http://test/rpc",
                    enable_v1_jsonrpc=True,
                    task_push=push,
                    timeout=20,
                )
                try:
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                        yield http, app, push
                finally:
                    await engine.aclose()

        async with host() as (http, app, push):
            body = message("native order", immediate=False)
            body["configuration"]["taskPushNotificationConfig"] = {"url": TARGET}
            submitted = (await rpc(http, "SendMessage", body)).json()["result"]["task"]
            assert submitted["status"]["state"] == "TASK_STATE_COMPLETED"
            assert await push.dispatch_once(app) == 0
            assert len(responses) == 1
        async with host() as (http, app, push):
            result = (await rpc(http, "GetTask", {"id": submitted["id"]})).json()["result"]
            assert result == submitted
            await _dispatch_until(push, app)
            assert len(responses) == 2 and responses[0] == responses[1]
            assert json.loads(responses[1][1])["task"] == submitted
            assert await push.dispatch_once(app) == 0
        history = await client.get_workflow_handle(submitted["id"]).fetch_history()
        (tmp_path / "a2a-push-history.json").write_text(history.to_json(), encoding="utf-8")
        await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(scenario(), 80))


@pytest.mark.skipif(
    not os.getenv("RELF_TEST_A2A_PUSH_TLS"), reason="requires local TLS socket permission"
)
def test_real_https_push_uses_host_bound_authentication_and_acknowledges(tmp_path, monkeypatch):
    import shutil
    import socket
    import ssl
    import subprocess

    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("OpenSSL is required for the local TLS fixture")
    cert, key = tmp_path / "test-cert.pem", tmp_path / "test-key.pem"
    subprocess.run(
        [
            openssl,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=webhook.test",
            "-addext",
            "subjectAltName=DNS:webhook.test",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        check=True,
        timeout=10,
        capture_output=True,
    )
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(cert, key)
    client_tls = ssl.create_default_context(cafile=str(cert))
    resolve = socket.getaddrinfo

    def resolve_fixture(host, *args, **kwargs):
        return resolve(
            "127.0.0.1" if host in ("webhook.test", b"webhook.test") else host, *args, **kwargs
        )

    monkeypatch.setattr(socket, "getaddrinfo", resolve_fixture)

    async def run():
        frames = []

        async def receive(reader, writer):
            try:
                wire = (await reader.readuntil(b"\r\n\r\n")).decode("ascii")
                request, *lines = wire.strip().split("\r\n")
                headers = {k.lower(): v.strip() for k, v in (line.split(":", 1) for line in lines)}
                body = await reader.readexactly(int(headers["content-length"]))
                frames.append((request, headers, json.loads(body)))
                writer.write(
                    b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        async with await asyncio.start_server(receive, "127.0.0.1", 0, ssl=server_tls) as server:
            port = server.sockets[0].getsockname()[1]
            target = f"https://webhook.test:{port}/hooks/a2a"
            async with r.A2APushNotifications(
                tmp_path / "tls-push.sqlite",
                targets={r.Scope(): {target: "tls-test-secret"}},
                transport=httpx.AsyncHTTPTransport(verify=client_tls, trust_env=False),
            ) as push:
                app, engine, inbox = make_app(tmp_path, task_push=push, enable_v1_jsonrpc=True)
                try:
                    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                        body = message("tls")
                        body["configuration"]["taskPushNotificationConfig"] = {"url": target}
                        payload = (await rpc(http, "SendMessage", body)).json()["result"]
                        assert await push.dispatch_once(app) == 1
                        ((request, headers, event),) = frames
                        assert request == "POST /hooks/a2a HTTP/1.1"
                        assert headers["authorization"] == "Bearer tls-test-secret"
                        assert headers["content-type"] == "application/a2a+json"
                        assert event == payload
                finally:
                    engine.close()
                    inbox.close()

    asyncio.run(asyncio.wait_for(run(), 15))


@pytest.mark.parametrize("transport", ["jsonrpc", "rest"])
def test_native_client_manages_push_configurations(tmp_path, transport):
    async def run():
        async with r.A2APushNotifications(
            tmp_path / "push.sqlite",
            targets={r.Scope(): {TARGET: None}},
        ) as push:
            app, engine, inbox = make_app(
                tmp_path,
                task_push=push,
                enable_v1_jsonrpc=True,
                rest_url=BASE,
            )
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    client = r.A2AClient(
                        "http://test/rpc" if transport == "jsonrpc" else BASE,
                        client=http,
                        transport=transport,
                        protocol_version="1.0",
                        headers=HEADERS,
                    )
                    try:
                        sent = await client.send_message(
                            "sdk-order", "order", push_notification={"url": TARGET, "id": "inline"}
                        )
                        task_id = sent["id"]
                        config = await client.get_task_push_notification(task_id, "inline")
                        assert config == {"taskId": task_id, "id": "inline", "url": TARGET}
                        added = await client.create_task_push_notification(
                            task_id,
                            config_id="also",
                            url=TARGET,
                        )
                        assert added["id"] == "also"
                        assert (
                            len((await client.list_task_push_notifications(task_id))["configs"])
                            == 2
                        )
                        await client.delete_task_push_notification(task_id, "also")
                        page = await client.list_task_push_notifications(task_id)
                        assert page == {"configs": [config], "nextPageToken": ""}
                    finally:
                        await client.aclose()
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())


def test_inline_push_recovers_admitted_task_before_inbox_completion(tmp_path, monkeypatch):
    from .test_a2a_native_receipts import native_client

    async def run():
        async with r.A2APushNotifications(
            tmp_path / "push.sqlite",
            targets={r.Scope(): {TARGET: None}},
        ) as push:
            app, engine, inbox = make_app(
                tmp_path,
                task_push=push,
                enable_v1_jsonrpc=True,
                enable_native_receipts=True,
            )
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    client = native_client(http)
                    try:

                        def lost(*_):
                            raise RuntimeError("Fixture interruption before Inbox completion")

                        with monkeypatch.context() as patch:
                            patch.setattr(inbox, "complete", lost)
                            with pytest.raises(r.A2ARemoteError) as failure:
                                await client.send_message(
                                    "original",
                                    "order",
                                    push_notification={"url": TARGET, "id": "push"},
                                )
                        assert failure.value.rpc_code == -32603
                        accepted = await client.get_by_message("original")
                        assert (await client.list_task_push_notifications(accepted["id"]))[
                            "configs"
                        ] == []
                        retry = await client.send_message(
                            "original",
                            "order",
                            push_notification={"url": TARGET, "id": "push"},
                        )
                        assert retry["id"] == accepted["id"]
                        configs = await client.list_task_push_notifications(accepted["id"])
                        assert [item["id"] for item in configs["configs"]] == ["push"]
                    finally:
                        await client.aclose()
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())


@pytest.mark.parametrize("outage", [RuntimeError, sqlite3.OperationalError])
def test_one_task_query_outage_does_not_stop_other_pushes(tmp_path, monkeypatch, outage):
    received = []

    async def receiver(request):
        received.append(json.loads(request.content)["task"]["id"])
        return httpx.Response(204)

    async def run():
        async with r.A2APushNotifications(
            tmp_path / "push.sqlite",
            targets={r.Scope(): {TARGET: None}},
            transport=httpx.MockTransport(receiver),
            poll_interval=0.01,
        ) as push:
            app, engine, inbox = make_app(
                tmp_path,
                task_push=push,
                enable_v1_jsonrpc=True,
            )
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    client = r.A2AClient(
                        "http://test/rpc",
                        client=http,
                        protocol_version="1.0",
                        headers=HEADERS,
                    )
                    try:
                        first = await client.send_message(
                            "first", "one", push_notification={"url": TARGET}
                        )
                        second = await client.send_message(
                            "second", "two", push_notification={"url": TARGET}
                        )
                        original_status = engine.status

                        def interrupted(run_id):
                            if run_id == first["id"]:
                                raise outage("Injected failure from the authority")
                            return original_status(run_id)

                        with monkeypatch.context() as patch:
                            patch.setattr(engine, "status", interrupted)
                            assert await push.dispatch_once(app) == 1
                        assert received == [second["id"]]
                        await _dispatch_until(push, app)
                        assert received == [second["id"], first["id"]]
                    finally:
                        await client.aclose()
            finally:
                engine.close()
                inbox.close()

    asyncio.run(run())
