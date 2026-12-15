import asyncio
import json
import os
import uuid

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import (
    DefinitionMismatch,
    ProviderError,
    ProviderUnavailable,
    ValidationError,
)

from .test_model_fallback import MESSAGES, approval_fixture
from .test_record_stream import approved, pending_count


@pytest.mark.parametrize("failure", [429, 401, 503, httpx.ReadTimeout])
def test_http_retry_resends_only_a_confirmed_rejection(failure):
    async def run():
        requests = []

        async def handler(request):
            requests.append(json.loads(request.content))
            if len(requests) == 1:
                if not isinstance(failure, int):
                    raise failure("fixture", request=request)
                return httpx.Response(failure, json={"error": "fixture"})
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {"role": "assistant", "content": "ok"},
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {"prompt_tokens": 7, "completion_tokens": 3},
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            original = r.OpenAIChatProvider("fixture", api_key="fixture", client=client)
            provider = r.RetryModelProvider(original, delays=(0,))
            if failure != 429:
                with pytest.raises(ProviderError):
                    await provider.complete(MESSAGES, [])
                assert len(requests) == 1
            else:
                result = await provider.complete(MESSAGES, [])
                assert requests == [requests[0], requests[0]]
                assert result.output == "ok"
                assert result.usage == {
                    "input_tokens": 7,
                    "output_tokens": 3,
                    "relf_retry": {"attempts": 2, "prior_rejections": ["rate_limited"]},
                }

    asyncio.run(run())


def test_retry_composes_inside_fallback_and_only_replays_the_frozen_request():
    class Reject:
        identity = {"kind": "reject", "version": "1"}

        def __init__(self):
            self.calls = []

        async def complete(self, messages, tools):
            self.calls.append(messages[0]["content"])
            messages[0]["content"] = "changed"
            raise ProviderUnavailable("rate_limited")

    class Accept:
        identity = {"kind": "accept", "version": "1"}

        async def complete(self, messages, tools):
            return r.ModelResponse(messages[0]["content"])

    async def run():
        primary = Reject()
        retry = r.RetryModelProvider(primary, delays=[0, 0])
        with pytest.raises(ProviderUnavailable, match="429"):
            await retry.complete(MESSAGES, [])
        chain = r.FallbackModelProvider([retry, Accept()])
        response = await chain.complete(MESSAGES, [])
        assert primary.calls == ["fixture"] * 6
        assert response.output == "fixture"
        assert response.usage["relf_fallback"] == {
            "selected": 1,
            "prior_rejections": ["rate_limited"],
        }
        assert MESSAGES[0]["content"] == "fixture"
        for delays in ([], [0] * 4, [True], [-1], [float("nan")], [6]):
            with pytest.raises(ValidationError, match="delay"):
                r.RetryModelProvider(primary, delays=delays)
        for wrapped in (retry, chain, r.ModelRouter([r.ModelRoute("one", Accept())])):
            with pytest.raises(ValidationError, match="inside"):
                r.RetryModelProvider(wrapped)
        with pytest.raises(ValidationError, match="continuation"):
            r.RetryModelProvider(r.DeepSeekThinkingProvider("fixture", api_key="fixture"))

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["before_event", "after_text", "after_response", "close"])
def test_stream_retry_waits_for_stream_close_and_resends_only_before_any_event(failure):
    class Stream:
        identity = {"kind": "stream", "version": "1"}
        capabilities = r.ModelCapabilities()

        def __init__(self):
            self.calls = self.closed = 0

        async def complete(self, messages, tools):
            raise AssertionError("expected streaming")

        def stream(self, messages, tools):
            iterator = self._stream()
            if failure != "close":
                return iterator

            class CloseFails:
                async def __anext__(self):
                    return await anext(iterator)

                async def aclose(self):
                    await iterator.aclose()
                    raise ProviderUnavailable("provider_unavailable")

            return CloseFails()

        async def _stream(self):
            assert self.closed == self.calls
            self.calls += 1
            try:
                if self.calls == 1:
                    if failure == "after_text":
                        yield r.ModelStreamEvent("text", text="first")
                    elif failure == "after_response":
                        yield r.ModelStreamEvent("response", response=r.ModelResponse("first"))
                    raise ProviderUnavailable("connection_unavailable")
                yield r.ModelStreamEvent("text", text="second")
                yield r.ModelStreamEvent("response", response=r.ModelResponse("second"))
            finally:
                self.closed += 1

    async def run():
        model = Stream()
        provider = r.RetryModelProvider(model, delays=[0])
        alternate = Stream()
        if failure != "before_event":
            alternate.identity = {"kind": "alternate", "version": "1"}
            provider = r.FallbackModelProvider([provider, alternate])
        events = []

        async def collect():
            async for event in provider.stream(MESSAGES, []):
                events.append(event)

        if failure == "before_event":
            await collect()
            assert events[0].text == "second"
            assert events[-1].response.usage["relf_retry"]["attempts"] == 2
            assert model.closed == model.calls == 2
        else:
            with pytest.raises(ProviderError):
                await collect()
            assert [event.text for event in events] == (
                ["first"] if failure == "after_text" else []
            )
            assert model.closed == model.calls == 1 and alternate.calls == 0

    asyncio.run(run())


@pytest.mark.parametrize("interrupt", ["cancel", "definition"])
def test_backoff_can_be_cancelled_and_rechecks_provider_identity(monkeypatch, interrupt):
    async def run():
        from relf_agent import model_retry

        waiting, proceed = asyncio.Event(), asyncio.Event()

        async def delay(seconds):
            assert seconds == 0.5
            waiting.set()
            await proceed.wait()

        monkeypatch.setattr(model_retry, "sleep", delay)

        class Reject:
            identity = {"kind": "reject", "version": "1"}
            calls = 0

            async def complete(self, messages, tools):
                self.calls += 1
                raise ProviderUnavailable("rate_limited")

        provider = Reject()
        wrapped = r.RetryModelProvider(provider, delays=[0.5])
        task = asyncio.create_task(wrapped.complete(MESSAGES, []))
        await asyncio.wait_for(waiting.wait(), 2)
        if interrupt == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            provider.identity = {"kind": "reject", "version": "2"}
            proceed.set()
            with pytest.raises(DefinitionMismatch):
                await task
        assert provider.calls == 1

    asyncio.run(run())


def test_retry_profile_resolves_registered_child_factories_in_local_and_temporal(tmp_path):
    async def run():
        registry = r.ComponentRegistry()

        async def provider(config, context):
            from relf_agent.runtime_builder import EchoProvider

            return EchoProvider("fixture")

        registry.register_async("provider", "async-fixture", provider)
        declaration = {
            "default": {
                "adapter": "model-retry",
                "config": {"provider": {"adapter": "async-fixture"}, "delays": [0.25]},
            }
        }
        profile = r.RuntimeProfile("retry", "1", declaration)
        builder = r.RuntimeBuilder(registry)
        path = tmp_path / "runtime.sqlite"
        with pytest.raises(ValidationError, match="abuild"):
            builder.build(profile, path)
        async with await builder.abuild(profile, path) as runtime:
            identity = runtime.providers["default"].identity
            assert identity["kind"] == "model-retry"
            assert identity["delays"] == [0.25]
        temporal = await r.TemporalRuntimeBuilder(registry, base_dir=tmp_path).abuild(
            r.TemporalProfile("retry", "1", declaration)
        )
        try:
            assert temporal.release["providers"]["default"] == identity
        finally:
            await temporal.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("remote", [False, True], ids=["local", "temporal"])
@pytest.mark.parametrize("stop", [False, True], ids=["approval-recovery", "cancel-backoff"])
def test_managed_retry_uses_original_run_authority(remote, stop, tmp_path, monkeypatch):
    if remote and not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires actual Temporal")

    async def run():
        _, tools, calls, read_model = approval_fixture()
        attempts = []
        waiting, release = asyncio.Event(), asyncio.Event()
        if stop:
            from relf_agent import model_retry

            async def delay(seconds):
                waiting.set()
                await release.wait()

            monkeypatch.setattr(model_retry, "sleep", delay)

        class FirstAttemptRejected(read_model):
            async def complete(self, messages, tools):
                turn = sum(message["role"] == "tool" for message in messages)
                attempts.append(turn)
                if attempts.count(turn) == 1:
                    raise ProviderUnavailable("rate_limited")
                return await super().complete(messages, tools)

        def provider():
            retry = r.RetryModelProvider(FirstAttemptRejected(), delays=[0])
            if not stop:
                return retry
            fallback = r.FallbackModelProvider([retry, read_model()])
            return r.ModelRouter([r.ModelRoute("managed", fallback)])

        if remote:
            from contextlib import asynccontextmanager

            from temporalio.client import Client

            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "model-retry-" + uuid.uuid4().hex

            def runtime():
                return r.TemporalRuntime(providers={"default": provider()}, tools=tools)

            engine = r.TemporalEngine(
                client,
                task_queue=queue,
                release=runtime().manifest,
                scope=r.Scope("retry", queue),
                activity_timeout=15,
            )

            @asynccontextmanager
            async def opened():
                async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime()):
                    async with r.Runtime.from_temporal(engine) as host:
                        yield host

        else:

            def opened():
                return r.Runtime(
                    r.LocalEngine(
                        r.SQLiteStore(tmp_path / "runtime.sqlite"),
                        providers={"default": provider()},
                        tools=tools,
                    ),
                    owned=True,
                )

        try:
            async with opened() as host:
                agent = host.create_agent(r.AgentSpec("agent", "Answer.", ("read",)))
                handle = await agent.submit("fixture", command_id="once")
                if stop:
                    try:
                        await asyncio.wait_for(waiting.wait(), 15)
                        await handle.cancel(command_id="stop")
                    finally:
                        release.set()
                    done = (await handle.wait(wait_timeout=20, terminal_only=True)).snapshot
                    assert done.state == "cancelled"
                    assert attempts == [0] and not calls
                    assert all(action["kind"] != "tool" for action in done.actions)
                    return
                (review,) = await pending_count(handle, 1)
                ref = handle.ref
                assert attempts == [0, 0] and not calls
            async with opened() as host:
                handle = await host.aattach(ref)
                await approved(host, review)
                done = (await handle.wait(wait_timeout=20, terminal_only=True)).snapshot
                assert done.state == "succeeded"
                assert [
                    action["received_response"]["usage"]["relf_retry"]
                    for action in done.actions
                    if action["kind"] == "model"
                ] == [{"attempts": 2, "prior_rejections": ["rate_limited"]}] * 2
            if remote:
                await r.replay_temporal_history(
                    await client.get_workflow_handle(ref.run_id).fetch_history(),
                    namespace=client.namespace,
                )
            assert attempts == [0, 0, 1, 1] and calls == ["private-argument"]
        finally:
            if remote:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 70))
