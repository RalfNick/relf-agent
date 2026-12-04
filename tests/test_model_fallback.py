import asyncio
import os
import uuid

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ProviderError, ValidationError

from .test_record_stream import approved, pending_count

MESSAGES = [{"role": "user", "content": "fixture"}]


class Unavailable:
    identity = {"kind": "fixture-reject", "version": "1"}

    def __init__(self):
        self.calls = 0

    async def complete(self, messages, tools):
        from relf_agent.errors import ProviderUnavailable

        self.calls += 1
        raise ProviderUnavailable("connection_unavailable")


@pytest.mark.parametrize(
    ("failure", "switch"),
    [
        (429, True),
        (httpx.ConnectTimeout, True),
        (httpx.ReadTimeout, False),
        (401, False),
        (503, False),
        ("invalid", False),
    ],
)
def test_ordered_http_fallback_only_retries_known_rejections(failure, switch):
    async def run():
        requests = []

        async def primary(request):
            requests.append("primary")
            if isinstance(failure, int):
                return httpx.Response(failure, json={"error": "private-response-body"})
            if failure == "invalid":
                return httpx.Response(200, json={})
            raise failure("private-network-error", request=request)

        async def secondary(request):
            requests.append("secondary")
            return httpx.Response(
                200,
                json={
                    "role": "assistant",
                    "content": [{"type": "text", "text": "from-backup"}],
                    "stop_reason": "end_turn",
                    "usage": {"input_tokens": 7, "output_tokens": 3},
                },
            )

        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(primary)) as first,
            httpx.AsyncClient(transport=httpx.MockTransport(secondary)) as second,
        ):
            route = r.FallbackModelProvider(
                [
                    r.OpenAIChatProvider("model-a", api_key="fixture", client=first),
                    r.AnthropicProvider("model-b", api_key="fixture", client=second),
                ]
            )
            if not switch:
                with pytest.raises(ProviderError) as error:
                    await route.complete(MESSAGES, [])
                assert "private-" not in str(error.value)
                assert requests == ["primary"]
                return
            response = await route.complete(MESSAGES, [])
            assert response.output == "from-backup"
            assert response.usage["input_tokens"] == 7
            assert response.usage["relf_fallback"] == {
                "selected": 1,
                "prior_rejections": [
                    "rate_limited" if failure == 429 else "connection_unavailable"
                ],
            }
            assert requests == ["primary", "secondary"]

    asyncio.run(run())


def test_stream_fallback_closes_original_and_never_switches_after_text():
    class StreamProvider:
        capabilities = r.ModelCapabilities()

        def __init__(self, label, *, emits_text=False):
            self.label = label
            self.emits_text = emits_text
            self.calls = self.closed = 0

        @property
        def identity(self):
            return {"kind": "stream-fixture", "label": self.label}

        async def complete(self, messages, tools):
            raise AssertionError("stream port expected")

        async def stream(self, messages, tools):
            from relf_agent.errors import ProviderUnavailable

            self.calls += 1
            try:
                if self.label == "first":
                    if self.emits_text:
                        yield r.ModelStreamEvent("text", text="primary-text")
                    raise ProviderUnavailable("rate_limited")
                yield r.ModelStreamEvent("text", text="backup-text")
                yield r.ModelStreamEvent("response", response=r.ModelResponse("backup"))
            finally:
                self.closed += 1

    async def run():
        from relf_agent.errors import ProviderUnavailable

        first, second = StreamProvider("first"), StreamProvider("second")
        route = r.FallbackModelProvider([first, second])
        events = [event async for event in route.stream(MESSAGES, [])]
        assert [event.text for event in events[:-1]] == ["backup-text"]
        assert events[-1].response.usage["relf_fallback"]["selected"] == 1
        assert first.closed == second.closed == 1

        first = StreamProvider("first", emits_text=True)
        route = r.FallbackModelProvider([first, second])
        with pytest.raises(ProviderUnavailable):
            events = []
            async for event in route.stream(MESSAGES, []):
                events.append(event)
        assert [event.text for event in events] == ["primary-text"]
        assert first.closed == 1 and second.calls == 1

    asyncio.run(run())


def test_fallback_requires_compatible_requests_and_fixed_order():
    class StrictProvider:
        identity = {"kind": "preflight", "name": "second"}

        def validate_request(self, messages, tools):
            raise ValidationError("preflight did not accept fixture")

        async def complete(self, messages, tools):
            raise AssertionError("preflight expected")

    async def run():
        first = Unavailable()
        candidate = StrictProvider()
        route = r.FallbackModelProvider([first, candidate])
        with pytest.raises(ValidationError, match="preflight"):
            await route.complete(MESSAGES, [])
        assert first.calls == 0
        candidate.identity = {"kind": "preflight", "name": "replacement"}
        with pytest.raises(DefinitionMismatch):
            await route.complete(MESSAGES, [])
        assert first.calls == 0
        with pytest.raises(ValidationError, match="continuation"):
            r.FallbackModelProvider(
                [
                    Unavailable(),
                    r.DeepSeekThinkingProvider("thinking-fixture", api_key="fixture"),
                ]
            )

    asyncio.run(run())


def test_profile_builds_ordered_fallback_and_keeps_registered_provider_factories(tmp_path):
    async def run():
        registry = r.ComponentRegistry()

        async def create_available(config, context):
            from relf_agent.runtime_builder import EchoProvider

            return EchoProvider(config["label"])

        registry.register("provider", "fixture-unavailable", lambda c, ctx: Unavailable())
        registry.register_async("provider", "fixture-echo", create_available)
        definition = {
            "default": {
                "adapter": "ordered-fallback",
                "config": {
                    "routes": [
                        {"adapter": "fixture-unavailable"},
                        {"adapter": "fixture-echo", "config": {"label": "backup"}},
                    ]
                },
            }
        }
        path = tmp_path / "runs.sqlite"
        profile = r.RuntimeProfile("model-provider", "1", definition)
        builder = r.RuntimeBuilder(registry)
        with pytest.raises(ValidationError, match="abuild"):
            builder.build(profile, path)
        assert not path.exists()
        async with await r.Runtime.afrom_profile(profile, path, builder=builder) as host:
            agent = host.create_agent(r.AgentSpec("test", "Answer questions"))
            done = await agent.run("fixture", command_id="once")
            assert done.snapshot.result == {"echo": "fixture", "label": "backup"}
        temporal = await r.TemporalRuntimeBuilder(registry, base_dir=tmp_path).abuild(
            r.TemporalProfile("model-provider", "1", definition)
        )
        try:
            assert temporal.release["providers"]["default"]["kind"] == "ordered-fallback"
        finally:
            await temporal.aclose()

    asyncio.run(asyncio.wait_for(run(), 30))


def approval_fixture():
    class ReadModel:
        identity = {"kind": "read-model", "version": "1"}

        async def complete(self, messages, tools):
            if any(message["role"] == "tool" for message in messages):
                return r.ModelResponse("private-result")
            return r.ModelResponse(
                tool_calls=(r.ToolCall("read", {"value": "private-argument"}, "call"),)
            )

    reject = Unavailable()
    tools, calls = r.ToolRegistry(), []

    @tools.tool(effect="read_only", requires_approval=True)
    def read(value: str):
        calls.append(value)
        return {"result": "private-tool-result"}

    return reject, tools, calls, ReadModel


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_fallback_approval_restart_keeps_one_tool_effect_and_history():
    from temporalio.client import Client

    async def run():
        reject, tools, calls, read_model = approval_fixture()

        def runtime():
            return r.TemporalRuntime(
                providers={"default": r.FallbackModelProvider([reject, read_model()])},
                tools=tools,
            )

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "model-fallback-" + uuid.uuid4().hex
        prepared = runtime()
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=prepared.manifest,
            scope=r.Scope("model-fallback", queue),
            activity_timeout=15,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=prepared):
                async with r.Runtime.from_temporal(engine) as host:
                    agent = host.create_agent(r.AgentSpec("test", "Answer", ("read",)))
                    handle = await agent.submit("fixture", command_id="request")
                    (review,) = await pending_count(handle, 1)
                    ref = handle.ref
                    assert reject.calls == 1 and not calls
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime()):
                async with r.Runtime.from_temporal(engine) as host:
                    original = await host.aattach(ref)
                    await approved(host, review)
                    result = await original.wait(wait_timeout=20, terminal_only=True)
                    assert result.snapshot.state == "succeeded"
                    assert result.snapshot.result == "private-result"
                assert reject.calls == 2 and calls == ["private-argument"]
            await r.replay_temporal_history(
                await client.get_workflow_handle(ref.run_id).fetch_history(),
                namespace=client.namespace,
            )
            assert reject.calls == 2 and calls == ["private-argument"]
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 70))


def test_cancelling_model_call_does_not_contact_backup():
    async def run():
        started = asyncio.Event()

        class Primary:
            identity = {"kind": "block-first", "version": "1"}

            async def complete(self, messages, tools):
                started.set()
                await asyncio.Event().wait()

        backup = Unavailable()
        provider = r.FallbackModelProvider([Primary(), backup])
        task = asyncio.create_task(provider.complete(MESSAGES, []))
        await asyncio.wait_for(started.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert backup.calls == 0

    asyncio.run(run())


def test_local_fallback_recovers_approval_and_keeps_ordered_route_evidence(tmp_path):
    async def run():
        reject, tools, calls, read_model = approval_fixture()
        path = tmp_path / "runs.sqlite"

        def opened():
            provider = r.FallbackModelProvider([reject, read_model()])
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(path), providers={"default": provider}, tools=tools),
                owned=True,
            )

        async with opened() as host:
            handle = await host.create_agent(r.AgentSpec("test", "Answer", ("read",))).submit(
                "fixture", command_id="once"
            )
            (review,) = await pending_count(handle, 1)
            ref = handle.ref
            assert reject.calls == 1 and calls == []
        async with opened() as host:
            attached = await host.aattach(ref)
            await approved(host, review)
            result = await attached.wait(wait_timeout=10, terminal_only=True)
            assert result.snapshot.state == "succeeded"
            routes = [
                action["received_response"]["usage"]["relf_fallback"]
                for action in result.snapshot.actions
                if action["kind"] == "model"
            ]
            assert routes == [
                {"selected": 1, "prior_rejections": ["connection_unavailable"]},
                {"selected": 1, "prior_rejections": ["connection_unavailable"]},
            ]
        assert reject.calls == 2 and calls == ["private-argument"]

    asyncio.run(asyncio.wait_for(run(), 30))


def test_stream_close_failure_does_not_start_backup():
    from relf_agent.errors import ProviderUnavailable

    class Iterator:
        def __aiter__(self):
            return self

        async def __anext__(self):
            raise ProviderUnavailable("rate_limited")

        async def aclose(self):
            raise ProviderUnavailable("provider_unavailable")

    class Streaming:
        capabilities = r.ModelCapabilities()

        def __init__(self, name):
            self.identity = {"kind": "stream-test", "label": name}
            self.started = 0

        async def complete(self, messages, tools):
            raise AssertionError("expected stream port")

        def stream(self, messages, tools):
            self.started += 1
            return Iterator()

    async def run():
        first, backup = Streaming("primary"), Streaming("backup")
        provider = r.FallbackModelProvider([first, backup])
        with pytest.raises(ProviderUnavailable, match="did not accept"):
            _ = [event async for event in provider.stream(MESSAGES, [])]
        assert first.started == 1 and backup.started == 0

    asyncio.run(run())
