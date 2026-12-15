import asyncio
import base64
import json
import os
import uuid

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError

from .test_graph_shared_state import fixture, pause
from .test_model_chat import Frames, chunk, sse
from .test_responses_provider import completed
from .test_responses_reasoning import completed as reasoning_completed

DATA = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aZyQAAAAASUVORK5CYII="
)
TEXT = "Describe this sample image."


def image():
    return r.ImagePart.from_bytes(DATA, mime_type="image/png")


def vision():
    return r.VisionInput(TEXT, [image()])


def reply(protocol):
    if protocol == "chat":
        return {"choices": [{"message": {"content": "seen"}, "finish_reason": "stop"}]}
    if protocol == "responses":
        return completed()
    if protocol == "anthropic":
        return {
            "role": "assistant",
            "content": [{"type": "text", "text": "seen"}],
            "stop_reason": "end_turn",
        }
    return {"candidates": [{"content": {"parts": [{"text": "seen"}]}, "finishReason": "STOP"}]}


@pytest.mark.parametrize(
    ("name", "protocol"),
    [
        ("OpenAIChatProvider", "chat"),
        ("OpenAIResponsesProvider", "responses"),
        ("OpenAIResponsesReasoningProvider", "responses"),
        ("AnthropicProvider", "anthropic"),
        ("GeminiProvider", "gemini"),
        ("GeminiFunctionProvider", "gemini"),
    ],
)
def test_image_message_encodes_native_protocol(name, protocol):
    async def run():
        bodies = []

        async def post(request):
            bodies.append(json.loads(request.content))
            content = (
                reasoning_completed()
                if name == "OpenAIResponsesReasoningProvider"
                else reply(protocol)
            )
            return httpx.Response(200, json=content)

        adapter = getattr(r, name)
        async with httpx.AsyncClient(transport=httpx.MockTransport(post)) as client:
            provider = adapter(
                "vision-fixture",
                api_key="fixture",
                client=client,
                capabilities=r.ModelCapabilities(images=True, tools=name != "GeminiProvider"),
            )
            disabled = adapter("text-fixture", api_key="fixture", client=client)
            messages = [
                {"role": "user", "content": [{"type": "text", "text": TEXT}, image().to_dict()]}
            ]
            with pytest.raises(ValidationError, match="image"):
                await disabled.complete(messages, [])
            assert not bodies
            assert (await provider.complete(messages, [])).output
        (body,) = bodies
        data = base64.b64encode(DATA).decode("ascii")
        if protocol == "chat":
            assert body["messages"][0]["content"][1] == {
                "type": "image_url",
                "image_url": {"url": "data:image/png;base64," + data},
            }
        elif protocol == "responses":
            assert body["input"][0]["content"][1] == {
                "type": "input_image",
                "image_url": "data:image/png;base64," + data,
                "detail": "auto",
            }
        elif protocol == "anthropic":
            assert body["messages"][0]["content"][1] == {
                "type": "image",
                "source": {"type": "base64", "media_type": "image/png", "data": data},
            }
        else:
            assert body["contents"][0]["parts"][1] == {
                "inlineData": {"mimeType": "image/png", "data": data}
            }

    asyncio.run(run())


def test_image_validation_rejects_wrong_content_and_excess_payloads():
    with pytest.raises(ValidationError, match="image"):
        r.ImagePart.from_bytes(DATA, mime_type="image/jpeg")
    with pytest.raises(ValidationError, match="image"):
        r.ImagePart.from_bytes(DATA + bytes(256 * 1024), mime_type="image/png")
    with pytest.raises(ValidationError, match="image"):
        r.VisionInput(TEXT, [image()] * 5)
    with pytest.raises(ValidationError, match="image"):
        r.DeepSeekChatProvider(
            "text", api_key="fixture", capabilities=r.ModelCapabilities(images=True)
        )


def test_chat_stream_contains_original_image_and_closes_response():
    async def run():
        frames = Frames(sse([chunk({"content": "seen"}), chunk(finish="stop"), "[DONE]"]))

        async def post(request):
            body = json.loads(request.content)
            assert body["stream"] is True
            part = body["messages"][0]["content"][1]
            assert part["image_url"]["url"] == "data:image/png;base64," + image().data
            return httpx.Response(200, stream=frames)

        async with httpx.AsyncClient(transport=httpx.MockTransport(post)) as client:
            model = r.OpenAIChatProvider(
                "test",
                api_key="fixture",
                client=client,
                capabilities=r.ModelCapabilities(images=True),
                stream=True,
            )
            result = await model.complete(
                [{"role": "user", "content": vision().message_content()}], []
            )
        assert result.output == "seen" and frames.closed

    asyncio.run(run())


def test_profile_opts_into_images_without_changing_text_only_identity(tmp_path, monkeypatch):
    monkeypatch.setenv("VISION_FIXTURE_KEY", "fixture")
    for images in (False, True):
        profile = r.RuntimeProfile(
            "vision",
            "1",
            {
                "default": {
                    "adapter": "gemini-content",
                    "config": {
                        "model": "fixture",
                        "api_key_env": "VISION_FIXTURE_KEY",
                        "capabilities": {"images": images},
                    },
                }
            },
        )
        with r.RuntimeBuilder().build(profile, tmp_path / f"profile-{images}.sqlite") as engine:
            assert engine.providers["default"].capabilities.images is images
            model_identity = engine.providers["default"].identity
            if images:
                assert model_identity["capabilities"]["images"] is True
            else:
                assert model_identity == r.GeminiProvider("fixture", api_key="fixture").identity


class VisionProvider:
    identity = {"kind": "vision-fixture", "version": "1"}
    capabilities = r.ModelCapabilities(images=True)

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        self.calls.append(messages)
        assert messages[1] == {"role": "user", "content": vision().message_content()}
        if not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=(r.ToolCall("confirm", {}, "approve-image"),))
        return r.ModelResponse("inspected")


def specification():
    return r.AgentSpec("vision", "Inspect the image and verify the findings.", tools=("confirm",))


def test_vision_requires_image_provider_and_explicit_team_recipients(tmp_path):
    async def run():
        async def post(request):
            pytest.fail("A text-only Provider received an image request")

        async with httpx.AsyncClient(transport=httpx.MockTransport(post)) as client:
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "text.sqlite"),
                providers={
                    "default": r.OpenAIChatProvider("text", api_key="fixture", client=client)
                },
                tools=r.ToolRegistry(),
            )
            async with r.Runtime(engine, owned=True) as host:
                spec = r.AgentSpec("text", "Use the supplied input.")
                with pytest.raises(ValidationError, match="image_members"):
                    await host.create_agent(r.TeamSpec("team", {"text": spec})).submit(
                        vision(), command_id="team"
                    )
                handle = await host.create_agent(spec).submit(vision(), command_id="vision")
                result = (await handle.wait(wait_timeout=5, terminal_only=True)).snapshot
                assert result.state == "failed" and result.error["code"] == "validation_error"
                assert not result.actions

    asyncio.run(run())


async def approve_and_finish(host, handle, pending, wait_seconds):
    assert await handle.pending() == [pending]
    owner = await host.aattach(r.RunRef.from_dict(pending["ref"]))
    receipt = await owner.approve(pending["action_id"], pending["digest"], command_id="approve")
    assert receipt == await owner.approve(
        pending["action_id"], pending["digest"], command_id="approve"
    )
    done = (await handle.wait(wait_timeout=wait_seconds, terminal_only=True)).snapshot
    assert (done.state, done.result) == ("succeeded", "inspected"), done


def test_local_vision_input_survives_approval_and_store_reopen(tmp_path):
    async def run():
        calls, effects = [], []
        _, tools = fixture([], effects)
        definition = specification()

        def engine():
            return r.LocalEngine(
                r.SQLiteStore(tmp_path / "vision.sqlite"),
                providers={"default": VisionProvider(calls)},
                tools=tools,
            )

        original = engine()
        async with r.Runtime(original, owned=True) as host:
            agent = host.create_agent(definition)
            handle = await agent.submit(vision(), command_id="first")
            pending = await pause(handle, 5)
            ref = handle.ref
            assert (await agent.submit(vision(), command_id="first")).ref == ref
            alternate = r.ImagePart.from_bytes(DATA + b"test", mime_type="image/png")
            with pytest.raises(IdempotencyConflict):
                await agent.submit(r.VisionInput(TEXT, [alternate]), command_id="first")
            run_state = original._authorized(ref.run_id)
            assert run_state["input"] == run_state["messages"][1]["content"] == TEXT
            assert image().data not in json.dumps(run_state["actions"])
            assert len(calls) == 1 and not effects

        async with r.Runtime(engine(), owned=True) as host:
            await approve_and_finish(host, await host.aattach(ref), pending, 5)
        assert len(calls) == 2 and len(effects) == 1

    asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_vision_preserves_original_bytes_across_worker_switch_and_replay():
    async def run():
        from temporalio.client import Client

        calls, effects = [], []
        _, tools = fixture([], effects)
        execution = r.TemporalRuntime(providers={"default": VisionProvider(calls)}, tools=tools)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "vision-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("vision", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(specification()).submit(
                        vision(), command_id="first"
                    )
                    pending = await pause(handle, 20)
                    ref = handle.ref
                    assert len(calls) == 1 and not effects

            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    await approve_and_finish(host, await host.aattach(ref), pending, 25)
            history = await client.get_workflow_handle(ref.run_id).fetch_history()
            await r.replay_temporal_history(history, namespace=client.namespace)
            assert len(calls) == 2 and len(effects) == 1
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 65))
