"""Use durable remote cursors without implementing an SSE parser in the caller."""

import asyncio
from contextlib import aclosing

import httpx
import pytest

from relf_agent import A2AClient, EventCursor, EventEnvelope, RunEvent, Scope
from relf_agent.a2a import A2AError
from relf_agent.errors import AuthorizationDenied, ValidationError

SCOPE = Scope("warehouse", "operator")
URL = "https://service.invalid/rpc"
MEDIA = {"content-type": "text/event-stream; charset=utf-8"}


def envelope(seq, *, scope=SCOPE, run_id="r", data=None, kind="test"):
    return EventEnvelope(
        scope, RunEvent(run_id, seq, kind, {"text": "你好"} if data is None else data)
    )


class Frames(httpx.AsyncByteStream):
    def __init__(self, chunks):
        self.chunks = chunks
        self.closes = 0

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk

    async def aclose(self):
        self.closes += 1


def test_scope_bound_lazy_read_resume_and_borrowed_transport():
    async def run():
        first, second = envelope(1), envelope(2)
        raw = first.to_sse().encode().replace(b"\n", b"\r\n")
        streams = [Frames(bytes([byte]) for byte in raw), Frames([second.to_sse().encode()])]
        seen = []

        def reply(request):
            seen.append(request)
            return httpx.Response(200, headers=MEDIA, stream=streams[len(seen) - 1])

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http:
            async with aclosing(
                A2AClient(URL, client=http, headers={"Authorization": "Bearer local"})
            ) as client:
                async with aclosing(client.subscribe_events("r", scope=SCOPE)) as subscription:
                    assert seen == [] and subscription.cursor == EventCursor(SCOPE, "r")
                    received = await anext(subscription)
                    assert received == first and subscription.cursor == first.cursor
                assert streams[0].closes == 1
                async with aclosing(
                    client.subscribe_events("r", scope=SCOPE, after=subscription.cursor.token)
                ) as resumed:
                    assert [event async for event in resumed] == [second]
                    assert resumed.cursor == second.cursor
                with pytest.raises(AuthorizationDenied):
                    client.subscribe_events("r", scope=SCOPE, after=EventCursor(SCOPE, "other"))
                with pytest.raises(AuthorizationDenied):
                    client.subscribe_events("r", scope=Scope(), after=first.cursor)
            assert not http.is_closed
        assert streams[1].closes == 1 and len(seen) == 2
        assert all(str(req.url) == URL + "/events?id=r" and req.method == "GET" for req in seen)
        assert seen[0].headers.get("last-event-id") is None
        assert seen[1].headers["last-event-id"] == first.cursor.token
        assert all(req.headers["authorization"] == "Bearer local" for req in seen)

    asyncio.run(run())


@pytest.mark.parametrize(
    "bad",
    [
        envelope(3).to_sse(),
        envelope(2, scope=Scope()).to_sse(),
        envelope(2, run_id="other").to_sse(),
        envelope(2).to_sse().replace(envelope(2).cursor.token, envelope(3).cursor.token, 1),
        envelope(2).to_sse()[:-1],
        'event: ralf.error\ndata: {"code":"event_too_large"}\n\n',
        "x" * 1024,
    ],
    ids=["gap", "scope", "run", "id", "truncated", "server-error", "limit"],
)
def test_failed_frame_preserves_last_delivered_cursor(bad):
    async def run():
        first = envelope(1)
        stream = Frames([(first.to_sse() + bad).encode()])
        transport = httpx.MockTransport(
            lambda req: httpx.Response(200, headers=MEDIA, stream=stream)
        )
        async with httpx.AsyncClient(transport=transport) as http:
            async with aclosing(A2AClient(URL, client=http, max_response_bytes=1024)) as client:
                async with aclosing(client.subscribe_events("r", scope=SCOPE)) as subscription:
                    assert await anext(subscription) == first
                    with pytest.raises(A2AError):
                        await anext(subscription)
                    assert subscription.cursor == first.cursor and stream.closes == 1
                    with pytest.raises(StopAsyncIteration):
                        await anext(subscription)

    asyncio.run(run())


def test_update_projection_uses_original_event_types():
    async def run():
        first = envelope(
            1,
            kind="agent_update",
            data={
                "version": 1,
                "action_id": "a",
                "attempt_id": "at",
                "sequence": 1,
                "kind": "model_delta",
                "operation": "model",
                "payload": {"text": "live"},
            },
        )
        second = envelope(2, kind="agent_update")  # Valid raw envelope; invalid update.
        stream = Frames([(first.to_sse() + second.to_sse()).encode()])
        transport = httpx.MockTransport(
            lambda req: httpx.Response(200, headers=MEDIA, stream=stream)
        )
        async with httpx.AsyncClient(transport=transport) as http:
            async with aclosing(A2AClient(URL, client=http)) as client:
                async with aclosing(client.stream_updates("r", scope=SCOPE)) as subscription:
                    record = await anext(subscription)
                    assert record.envelope == first and record.data == {"text": "live"}
                    assert record.kind == "model_delta" and not record.authoritative
                    with pytest.raises(ValidationError):
                        await anext(subscription)
                    assert subscription.cursor == first.cursor and stream.closes == 1

    asyncio.run(run())


@pytest.mark.parametrize("stop", ["cancel", "close"])
def test_stopping_waiting_observer_joins_read_and_keeps_transport_borrowed(stop):
    async def run():
        entered, ended = asyncio.Event(), asyncio.Event()

        class Waiting(Frames):
            async def __aiter__(self):
                yield envelope(1).to_sse().encode()
                entered.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    ended.set()

        stream = Waiting([])
        transport = httpx.MockTransport(
            lambda req: httpx.Response(200, headers=MEDIA, stream=stream)
        )
        async with httpx.AsyncClient(transport=transport) as http:
            observer = A2AClient(URL, client=http)
            async with aclosing(observer.subscribe_events("r", scope=SCOPE)) as subscription:
                assert await anext(subscription) == envelope(1)
                read = asyncio.create_task(anext(subscription))
                try:
                    async with asyncio.timeout(3):
                        await entered.wait()
                        with pytest.raises(ValidationError):
                            await anext(subscription)
                        with pytest.raises(A2AError):
                            await observer.aclose()
                        if stop == "close":
                            await subscription.aclose()
                            with pytest.raises(StopAsyncIteration):
                                await read
                        else:
                            read.cancel()
                            with pytest.raises(asyncio.CancelledError):
                                await read
                        assert ended.is_set() and stream.closes == 1
                        assert subscription.cursor == envelope(1).cursor
                finally:
                    if not read.done():
                        read.cancel()
                        await asyncio.gather(read, return_exceptions=True)
            await observer.aclose()
            assert not http.is_closed

    asyncio.run(run())


def test_close_failure_keeps_the_response_until_actual_transport_cleanup():
    async def run():
        class FailsOnce(Frames):
            async def aclose(self):
                await super().aclose()
                if self.closes == 1:
                    raise RuntimeError("private close failure")

        stream = FailsOnce([envelope(1).to_sse().encode()])
        transport = httpx.MockTransport(
            lambda req: httpx.Response(200, headers=MEDIA, stream=stream)
        )
        async with httpx.AsyncClient(transport=transport) as http:
            observer = A2AClient(URL, client=http)
            subscription = observer.subscribe_events("r", scope=SCOPE)
            assert await anext(subscription) == envelope(1)
            with pytest.raises(A2AError, match="close failed"):
                await subscription.aclose()
            with pytest.raises(A2AError):
                await observer.aclose()
            await subscription.aclose()
            await observer.aclose()
            assert stream.closes == 2 and not http.is_closed

    asyncio.run(run())


def test_cancelled_close_wait_preserves_original_cleanup_and_reports_late_failure():
    async def run():
        closing, release = asyncio.Event(), asyncio.Event()

        class Delayed(Frames):
            async def aclose(self):
                await super().aclose()
                if self.closes == 1:
                    closing.set()
                    await release.wait()
                    raise RuntimeError("late failure")

        stream = Delayed([envelope(1).to_sse().encode()])
        transport = httpx.MockTransport(
            lambda req: httpx.Response(200, headers=MEDIA, stream=stream)
        )
        async with httpx.AsyncClient(transport=transport) as http:
            observer = A2AClient(URL, client=http)
            subscription = observer.subscribe_events("r", scope=SCOPE)
            assert await anext(subscription) == envelope(1)
            outward = asyncio.create_task(subscription.aclose())
            try:
                async with asyncio.timeout(3):
                    await closing.wait()
                outward.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await outward
                with pytest.raises(A2AError):
                    await observer.aclose()
            finally:
                release.set()
                await asyncio.gather(outward, return_exceptions=True)
            with pytest.raises(A2AError, match="close failed"):
                await subscription.aclose()
            assert stream.closes == 1
            await subscription.aclose()
            await observer.aclose()
            assert stream.closes == 2 and not http.is_closed

    asyncio.run(run())


@pytest.mark.parametrize("response", ["redirect", "wrong-media", "encoded"])
def test_invalid_transport_never_reads_or_follows_redirect(response):
    async def run():
        class Unexpected(Frames):
            async def __aiter__(self):
                pytest.fail("Rejected HTTP response must not be consumed")
                yield b""

        stream = Unexpected([])
        seen = []

        def reply(request):
            seen.append(request)
            if response == "redirect":
                return httpx.Response(
                    307, headers={"Location": "https://elsewhere.invalid/"}, stream=stream
                )
            headers = (
                {"content-type": "text/html"}
                if response == "wrong-media"
                else {
                    **MEDIA,
                    "content-encoding": "gzip",
                }
            )
            return httpx.Response(200, headers=headers, stream=stream)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(reply), follow_redirects=True
        ) as http:
            async with aclosing(A2AClient(URL, client=http)) as observer:
                async with aclosing(observer.subscribe_events("r", scope=SCOPE)) as subscription:
                    with pytest.raises(A2AError):
                        await anext(subscription)
                    assert subscription.cursor == EventCursor(SCOPE, "r")
            assert stream.closes == 1 and len(seen) == 1
            assert seen[0].headers["accept-encoding"] == "identity"

    asyncio.run(run())
