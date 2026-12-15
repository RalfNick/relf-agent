import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import (
    DefinitionMismatch,
    ProviderUnavailable,
    ValidationError,
)

from .test_model_fallback import Unavailable, approval_fixture
from .test_record_stream import approved, pending_count
from .test_vision_inputs import image

TEXT = [{"role": "user", "content": "hello"}]
IMAGE = [{"role": "user", "content": [{"type": "text", "text": "hello"}, image().to_dict()]}]
TOOL = [{"type": "function", "function": {"name": "read", "parameters": {"type": "object"}}}]
HISTORY = TEXT + [
    {"role": "assistant", "content": None, "tool_calls": [{"name": "read", "id": "call"}]},
    {"role": "tool", "content": "answer", "tool_call_id": "call"},
]


class Model:
    def __init__(self, label, *, tools=True, images=False):
        self.identity = {"kind": "router-fixture", "model": label}
        self.capabilities = r.ModelCapabilities(tools=tools, images=images)
        self.labels = []

    def validate_request(self, messages, tools):
        self.labels.append("preflight")

    async def complete(self, messages, tools):
        self.labels.append("complete")
        return r.ModelResponse(self.identity["model"], usage={"input_tokens": 1})

    async def stream(self, messages, tools):
        self.labels.append("stream")
        yield r.ModelStreamEvent("text", text=self.identity["model"])
        yield r.ModelStreamEvent("response", response=r.ModelResponse(self.identity["model"]))


def test_router_selects_by_capability_history_and_bytes_before_dispatch():
    async def run():
        fast, image_model, general = (
            Model("fast", tools=False),
            Model("vision", images=True),
            Model("full"),
        )
        router = r.ModelRouter(
            [
                r.ModelRoute("short", fast, max_request_bytes=100),
                r.ModelRoute("vision", image_model, match_images=True),
                r.ModelRoute("full", general),
            ]
        )
        assert (
            router.capabilities.images
            and router.capabilities.tools
            and router.capabilities.streaming
        )
        for messages, tools, selected in (
            (TEXT, [], "short"),
            (TEXT, TOOL, "full"),
            (HISTORY, [], "full"),
            (IMAGE, TOOL, "vision"),
            ([{"role": "user", "content": "长" * 100}], [], "full"),
        ):
            result = await router.complete(messages, tools)
            assert result.usage == {"input_tokens": 1, "relf_route": {"selected": selected}}
        assert fast.labels == ["preflight", "complete"]
        assert image_model.labels == ["preflight", "complete"]
        assert general.labels == ["preflight", "complete"] * 3
        streamed = [event async for event in router.stream(IMAGE, TOOL)]
        assert streamed[0].text == "vision"
        assert streamed[-1].response.usage["relf_route"]["selected"] == "vision"

    asyncio.run(run())


def test_router_declines_unmatched_or_ineligible_policy_selection():
    class Policy:
        identity = {"kind": "fixed-host-choice", "version": "1"}

        def select(self, shape, eligible):
            assert shape.images and shape.tools and shape.request_bytes > 0
            assert eligible == ("vision",)
            return "fast"

    async def run():
        fast = Model("fast", tools=False)
        no_vision = r.ModelRouter([r.ModelRoute("fast", fast)])
        with pytest.raises(ValidationError, match="compatible"):
            await no_vision.complete(IMAGE, TOOL)
        vision = Model("vision", images=True)
        router = r.ModelRouter(
            [r.ModelRoute("fast", fast), r.ModelRoute("vision", vision)], policy=Policy()
        )
        with pytest.raises(ValidationError, match="eligible"):
            await router.complete(IMAGE, TOOL)
        assert not fast.labels and not vision.labels

    asyncio.run(run())


def test_router_policy_can_select_within_compatible_routes_and_is_pinned():
    class Policy:
        identity = {"kind": "fixed-preference", "version": "1"}

        def select(self, shape, eligible):
            assert shape.request_bytes >= len("hello") and not shape.images and not shape.tools
            assert eligible == ("primary", "alternate")
            return "alternate"

    async def run():
        first, alternate = Model("primary"), Model("alternate")
        rule = Policy()
        router = r.ModelRouter(
            [r.ModelRoute("primary", first), r.ModelRoute("alternate", alternate)], policy=rule
        )
        assert (await router.complete(TEXT, [])).output == "alternate"
        assert first.labels == []
        rule.identity = {"kind": "new-policy", "version": "2"}
        with pytest.raises(DefinitionMismatch):
            await router.complete(TEXT, [])
        assert alternate.labels == ["preflight", "complete"]

    asyncio.run(run())


def test_only_chosen_route_can_fallback_and_its_evidence_is_kept():
    async def run():
        unavailable, backup, separate = Unavailable(), Model("backup"), Model("separate")
        unwrapped = r.ModelRouter(
            [r.ModelRoute("direct", unavailable), r.ModelRoute("other", separate)]
        )
        with pytest.raises(ProviderUnavailable):
            await unwrapped.complete(TEXT, [])
        chain = r.FallbackModelProvider([unavailable, backup])
        wrapped = r.ModelRouter([r.ModelRoute("small", chain), r.ModelRoute("other", separate)])
        result = await wrapped.complete(TEXT, [])
        assert result.output == "backup"
        assert result.usage["relf_route"] == {"selected": "small"}
        assert result.usage["relf_fallback"]["selected"] == 1
        assert unavailable.calls == 2 and separate.labels == [] and not hasattr(wrapped, "stream")

    asyncio.run(run())


def test_model_router_profiles_use_nested_factory_and_refuse_native_continuation(tmp_path):
    async def run():
        registry = r.ComponentRegistry()

        async def large(config, context):
            return Model("large")

        registry.register_async("provider", "fixture-large", large)
        providers = {
            "default": {
                "adapter": "model-router",
                "config": {
                    "routes": [
                        {
                            "name": "small",
                            "provider": {"adapter": "offline-echo"},
                            "max_request_bytes": 32,
                        },
                        {"name": "large", "provider": {"adapter": "fixture-large"}},
                    ]
                },
            }
        }
        profile = r.RuntimeProfile("router", "1", providers)
        path = tmp_path / "runtime.sqlite"
        builder = r.RuntimeBuilder(registry)
        with pytest.raises(ValidationError, match="abuild"):
            builder.build(profile, path)
        assert not path.exists()
        async with await r.Runtime.afrom_profile(profile, path, builder=builder) as runtime:
            done = await runtime.create_agent(r.AgentSpec("a", "Answer.")).run(
                "fixture", command_id="run"
            )
            assert done.snapshot.result == "large"
            assert done.snapshot.actions[0]["received_response"]["usage"]["relf_route"] == {
                "selected": "large"
            }
        temporal = await r.TemporalRuntimeBuilder(registry, base_dir=tmp_path).abuild(
            r.TemporalProfile("router", "1", providers)
        )
        try:
            assert temporal.release["providers"]["default"]["kind"] == "model-router"
        finally:
            await temporal.aclose()
        with pytest.raises(ValidationError, match="continuation"):
            r.ModelRouter(
                [r.ModelRoute("native", r.DeepSeekThinkingProvider("fixture", api_key="fixture"))]
            )

    asyncio.run(asyncio.wait_for(run(), 25))


@pytest.mark.parametrize("remote", [False, True], ids=["local", "temporal"])
def test_routed_image_and_tool_round_survives_approval_without_resending_first_call(
    tmp_path, remote
):
    if remote and not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires actual Temporal")

    async def run():
        _, tools, calls, make_provider = approval_fixture()
        light = Model("text-only", tools=False)
        seen = []

        class ImageToolModel(make_provider):
            capabilities = r.ModelCapabilities(images=True, streaming=False)

            async def complete(self, messages, tools):
                user = next(row for row in messages if row["role"] == "user")
                seen.append(user["content"])
                return await super().complete(messages, tools)

        def provider():
            return r.ModelRouter(
                [r.ModelRoute("fast", light), r.ModelRoute("vision-and-tools", ImageToolModel())]
            )

        agent = r.AgentSpec("router", "Answer.", ("read",))
        value = r.VisionInput("hello", [image()])
        if remote:
            from contextlib import asynccontextmanager

            from temporalio.client import Client

            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "model-router-" + uuid.uuid4().hex
            runtime = r.TemporalRuntime(providers={"default": provider()}, tools=tools)
            engine = r.TemporalEngine(
                client,
                task_queue=queue,
                release=runtime.manifest,
                scope=r.Scope("routing", queue),
                activity_timeout=15,
            )

            @asynccontextmanager
            async def opened():
                worker = r.TemporalRuntime(providers={"default": provider()}, tools=tools)
                async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                    async with r.Runtime.from_temporal(engine) as host:
                        yield host

        else:

            def opened():
                return r.Runtime(
                    r.LocalEngine(
                        r.SQLiteStore(tmp_path / "run.sqlite"),
                        providers={"default": provider()},
                        tools=tools,
                    ),
                    owned=True,
                )

        try:
            async with opened() as host:
                handle = await host.create_agent(agent).submit(value, command_id="once")
                (review,) = await pending_count(handle, 1)
                ref = handle.ref
                assert len(seen) == 1 and not calls
            async with opened() as host:
                handle = await host.aattach(ref)
                await approved(host, review)
                done = (await handle.wait(wait_timeout=20, terminal_only=True)).snapshot
                assert done.state == "succeeded"
                assert calls == ["private-argument"] and seen[0] == seen[1] == IMAGE[0]["content"]
                assert len(seen) == 2 and not light.labels
                assert [
                    action["received_response"]["usage"]["relf_route"]["selected"]
                    for action in done.actions
                    if action["kind"] == "model"
                ] == ["vision-and-tools", "vision-and-tools"]
            if remote:
                await r.replay_temporal_history(
                    await client.get_workflow_handle(ref.run_id).fetch_history(),
                    namespace=client.namespace,
                )
                assert len(seen) == 2 and len(calls) == 1
        finally:
            if remote:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 70))
