"""Owned A2A Webhook dispatch with the original local service lifecycle."""

import asyncio
import json

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import CoordinatorBusy, ValidationError

from .helpers import ScriptedProvider
from .test_a2a_push import TARGET
from .test_a2a_v1 import message, rpc


def _service(tmp_path, push, **options):
    async def authenticate(headers):
        return r.Scope()

    engine = r.LocalEngine(
        r.SQLiteStore(tmp_path / "runs.sqlite"),
        providers={"default": ScriptedProvider([r.ModelResponse(output="done")])},
        tools=r.ToolRegistry(),
    )
    inbox = r.SQLiteInbox(tmp_path / "inbox.sqlite")
    try:
        return r.LocalA2AService(
            engine=engine,
            inbox=inbox,
            spec=r.AgentSpec("agent", "Answer"),
            url="http://test/rpc",
            authenticate=authenticate,
            enable_v1_jsonrpc=True,
            task_push=push,
            **options,
        )
    except BaseException:
        inbox.close()
        engine.close()
        raise


def test_owned_webhook_waits_for_active_send_and_retries_original_after_reopen(tmp_path):
    async def run():
        attempts = []
        started, finish, retried = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def receiver(request):
            attempts.append((request.headers["idempotency-key"], request.content))
            if len(attempts) == 1:
                started.set()
                await finish.wait()
                raise httpx.ReadTimeout("fixture lost acknowledgement")
            retried.set()
            return httpx.Response(204)

        path = tmp_path / "push.sqlite"

        def dispatcher():
            return r.A2APushNotifications(
                path,
                targets={r.Scope(): {TARGET: None}},
                transport=httpx.MockTransport(receiver),
                poll_interval=0.01,
            )

        async with dispatcher() as push:
            service = _service(tmp_path, push, manage_task_push=True)
            inbound, outbound = asyncio.Queue(), asyncio.Queue()
            lifespan = asyncio.create_task(service({"type": "lifespan"}, inbound.get, outbound.put))
            try:
                await inbound.put({"type": "lifespan.startup"})
                assert await outbound.get() == {"type": "lifespan.startup.complete"}
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=service)) as http:
                    response = await rpc(http, "SendMessage", message("order", immediate=False))
                    task = response.json()["result"]["task"]
                    assert task["status"]["state"] == "TASK_STATE_COMPLETED"
                    task_id = task["id"]
                    registration = await rpc(
                        http,
                        "CreateTaskPushNotificationConfig",
                        {"url": TARGET, "taskId": task_id, "id": "managed"},
                    )
                    assert registration.json()["result"]["id"] == "managed"
                await started.wait()
                closing = asyncio.create_task(service.aclose())
                await asyncio.sleep(0)
                assert not closing.done()
                closing.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await closing
                with pytest.raises(CoordinatorBusy):
                    dispatcher()
                finish.set()
                await inbound.put({"type": "lifespan.shutdown"})
                assert await outbound.get() == {"type": "lifespan.shutdown.complete"}
                assert len(attempts) == 1 and service.closed
            finally:
                finish.set()
                if not lifespan.done():
                    lifespan.cancel()
                await asyncio.gather(lifespan, return_exceptions=True)
                await service.aclose()

        async with dispatcher() as push:
            resumed = _service(tmp_path, push, manage_task_push=True)
            try:
                await resumed.start()
                await resumed.start()
                await retried.wait()
            finally:
                await resumed.aclose()
        assert attempts == [attempts[0], attempts[0]]
        assert json.loads(attempts[1][1])["task"]["id"] == task_id
        assert json.loads(attempts[1][1])["task"]["status"]["state"] == "TASK_STATE_COMPLETED"

    asyncio.run(asyncio.wait_for(run(), 12))


def test_webhook_is_borrowed_by_default(tmp_path):
    async def run():
        async with r.A2APushNotifications(
            tmp_path / "push.sqlite", targets={r.Scope(): {TARGET: None}}
        ) as push:
            service = _service(tmp_path, push)
            await service.start()
            await service.aclose()
            with pytest.raises(ValidationError, match="closing"):
                await service.start()
            config = push.prepare(r.Scope(), {"url": TARGET, "id": "after-close"})
            assert (await push.register(r.Scope(), "external-task", config))["id"] == "after-close"

    asyncio.run(run())


@pytest.mark.parametrize("option", [True, 1])
def test_managed_webhook_validates_ownership_before_constructing_host(tmp_path, option):
    async def run():
        with pytest.raises(ValidationError, match="Managed push"):
            _service(tmp_path, None, manage_task_push=option)

    asyncio.run(run())


def test_owned_webhook_close_failure_retries_and_retains_store(tmp_path):
    class Transport(httpx.MockTransport):
        closes = 0

        async def aclose(self):
            self.closes += 1
            if self.closes == 1:
                raise RuntimeError("fixture transport close failure")
            await super().aclose()

    async def run():
        path = tmp_path / "push.sqlite"
        targets = {r.Scope(): {TARGET: None}}
        transport = Transport(lambda request: httpx.Response(204))
        push = r.A2APushNotifications(path, targets=targets, transport=transport)
        service = _service(tmp_path, push, manage_task_push=True)
        try:
            await service.start()
            with pytest.raises(RuntimeError, match="fixture transport close failure"):
                await service.aclose()
            assert not service.closed
            with pytest.raises(CoordinatorBusy):
                r.A2APushNotifications(path, targets=targets)
            await service.aclose()
            assert service.closed and transport.closes == 2
            async with r.A2APushNotifications(path, targets=targets):
                pass
        finally:
            await service.aclose()

    asyncio.run(asyncio.wait_for(run(), 8))


def test_managed_dispatch_failure_is_observed_without_exposing_error_details(tmp_path, monkeypatch):
    async def run():
        push = r.A2APushNotifications(tmp_path / "push.sqlite", targets={r.Scope(): {TARGET: None}})
        service = _service(tmp_path, push, manage_task_push=True)

        async def unavailable(limit):
            raise RuntimeError("internal database details")

        monkeypatch.setattr(push._store, "due", unavailable)
        try:
            await service.start()
            observed = asyncio.Event()
            service._push_task.add_done_callback(lambda task: observed.set())
            await observed.wait()
            assert service.errors == ({"code": "push_dispatch_failed"},)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=service)) as http:
                task = (await rpc(http, "SendMessage", message("order"))).json()["result"]["task"]
                assert task["id"]
        finally:
            await service.aclose()

    asyncio.run(asyncio.wait_for(run(), 8))
