"""Exercise signed Messages continuation through the ordinary model and Run APIs."""

import asyncio
import copy
import json
import os
import uuid

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import ProviderError, ValidationError

from .test_model_chat import Frames
from .test_model_native import native_sse
from .test_responses_reasoning import assistant

REQUEST = [{"role": "user", "content": "Check stock."}]
THINK = {"type": "thinking", "thinking": "private summary", "signature": "opaque-signature"}
REDACTED = {"type": "redacted_thinking", "data": "opaque-redacted"}
TOOL = {"type": "tool_use", "id": "toolu_lookup", "name": "lookup", "input": {}}
TOOL_TURN = [THINK, {"type": "text", "text": "Checking."}, REDACTED, TOOL]
FINAL_TURN = [
    {"type": "thinking", "thinking": "", "signature": "opaque-final"},
    {"type": "text", "text": "Ready."},
]
TOOL_DECLARATION = {
    "type": "function",
    "function": {"name": "lookup", "description": "Check stock", "parameters": {"type": "object"}},
}


def adapter(**options):
    return r.AnthropicThinkingProvider("fixture", api_key="fixture-credential", **options)


def reply(content, *, reason="end_turn", stream=False):
    usage = {"input_tokens": 7, "output_tokens": 3, "cache_read_input_tokens": 2}
    if not stream:
        return httpx.Response(
            200,
            json={"role": "assistant", "stop_reason": reason, "usage": usage, "content": content},
        )
    events = [
        {
            "type": "message_start",
            "message": {"role": "assistant", "content": [], "usage": {"input_tokens": 7}},
        }
    ]
    for index, block in enumerate(content):
        start, deltas = dict(block), []
        if block["type"] == "thinking":
            start.update(thinking="", signature="")
            text = block.get("thinking", "")
            deltas.append({"type": "thinking_delta", "thinking": text})
            if block.get("signature"):
                deltas.append({"type": "signature_delta", "signature": block["signature"]})
        if block["type"] == "tool_use":
            start["input"] = {}
            deltas.extend(
                {"type": "input_json_delta", "partial_json": part}
                for part in ("{", json.dumps(block["input"])[1:])
            )
        events.append({"type": "content_block_start", "index": index, "content_block": start})
        events.extend(
            {"type": "content_block_delta", "index": index, "delta": delta} for delta in deltas
        )
        events.append({"type": "content_block_stop", "index": index})
    events.extend(
        [
            {"type": "message_delta", "delta": {"stop_reason": reason}, "usage": usage},
            {"type": "message_stop"},
        ]
    )
    return httpx.Response(200, stream=Frames(native_sse(events)))


@pytest.mark.parametrize("stream", [False, True])
def test_signed_blocks_round_trip_without_exposure_in_text_stream(stream):
    async def run():
        bodies = []

        def http(request):
            bodies.append(json.loads(request.content))
            if len(bodies) == 1:
                return reply(TOOL_TURN, reason="tool_use", stream=stream)
            return reply(FINAL_TURN, stream=stream)

        async with httpx.AsyncClient(transport=httpx.MockTransport(http)) as client:
            provider = adapter(client=client, stream=stream)
            if stream:
                events = [event async for event in provider.stream(REQUEST, [TOOL_DECLARATION])]
                assert [event.text for event in events if event.kind == "text"] == ["Checking."]
                first = events[-1].response
            else:
                first = await provider.complete(REQUEST, [TOOL_DECLARATION])
            transcript = [
                *REQUEST,
                assistant(first),
                {"role": "tool", "tool_call_id": TOOL["id"], "content": '{"available":true}'},
            ]
            final = await provider.complete(transcript, [TOOL_DECLARATION])
            assert final.output == "Ready." and final.usage == {
                "input_tokens": 9,
                "output_tokens": 3,
            }
            assert final.continuation.data == {"content": FINAL_TURN}
            assert first.continuation.data == {"content": TOOL_TURN}
            assert bodies[0]["thinking"] == {"type": "adaptive", "display": "omitted"}
            assert bodies[0]["messages"] == bodies[1]["messages"][:1]
            assert bodies[0]["tools"] == bodies[1]["tools"]
            assert bodies[1]["messages"][1:] == [
                {"role": "assistant", "content": TOOL_TURN},
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": TOOL["id"],
                            "content": '{"available":true}',
                        }
                    ],
                },
            ]
            for invalid in (
                transcript[:-1],
                [
                    *transcript[:-1],
                    {"role": "user", "content": "Different question."},
                    transcript[-1],
                ],
                [*transcript, transcript[-1]],
            ):
                with pytest.raises(ValidationError):
                    provider.validate_request(invalid, [TOOL_DECLARATION])

            altered = copy.deepcopy(transcript)
            altered[1]["model_continuation"]["data"]["content"][-1]["input"] = {"unapproved": 9}
            with pytest.raises(ValidationError):
                provider.validate_request(altered, [TOOL_DECLARATION])
            with pytest.raises(ValidationError):
                adapter(client=client, reasoning_effort="low").validate_request(
                    transcript, [TOOL_DECLARATION]
                )

    asyncio.run(run())


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    "content,reason",
    [
        ([{**THINK, "signature": ""}, TOOL], "tool_use"),
        ([THINK], "end_turn"),
        ([THINK, TOOL], "max_tokens"),
        ([THINK, TOOL, TOOL], "tool_use"),
    ],
)
def test_incomplete_signed_frames_never_produce_a_decision(stream, content, reason):
    async def run():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _: reply(content, reason=reason, stream=stream))
        ) as client:
            with pytest.raises(ProviderError):
                await adapter(client=client, stream=stream).complete(REQUEST, [TOOL_DECLARATION])

    asyncio.run(run())


def test_profile_and_cli_preflight_preserve_an_explicit_thinking_configuration(
    tmp_path, monkeypatch
):
    from relf_agent.model_check_cli import main

    monkeypatch.setenv("ANTHROPIC_API_KEY", "fixture")
    profile = r.RuntimeProfile(
        "claude",
        "1",
        {
            "default": {
                "adapter": "anthropic-thinking",
                "config": {"model": "fixture", "reasoning_effort": "medium", "stream": True},
            }
        },
        components={"model_continuation": {"adapter": "native"}},
    )
    with r.RuntimeBuilder().build(profile, tmp_path / "assembly.sqlite") as assembly:
        provider = assembly.providers["default"]
        _, body, _, _ = provider._prepared(REQUEST, [])
        assert provider.continuation_identity["protocol"] == "anthropic-thinking-v1"
        assert body["output_config"] == {"effort": "medium"}
        assert assembly.model_continuation
    assert main(["--adapter", "anthropic-thinking", "--reasoning-effort", "medium"]) == 0
    assert main(["--adapter", "anthropic-thinking", "--reasoning-effort", "none"]) == 2
    with pytest.raises(ValidationError, match="default sampling"):
        adapter(temperature=0.5)


def fixtures():
    calls, effects = [], []
    tools = r.ToolRegistry()

    def lookup(region: str = "warehouse"):
        effects.append(region)
        return {"available": True}

    tools.register_function(lookup, effect="read_only", requires_approval=True)
    definition = r.AgentSpec("inventory", "Check inventory.", ("lookup",), max_context_chars=24000)

    def respond(request):
        body = json.loads(request.content)
        calls.append(body)
        if len(calls) == 1:
            return reply(TOOL_TURN, reason="tool_use", stream=body.get("stream", False))
        assert body["system"] == calls[0]["system"]
        assert body["tools"] == calls[0]["tools"]
        assert body["messages"][-2] == {"role": "assistant", "content": TOOL_TURN}
        assert body["messages"][-1]["content"] == [
            {
                "type": "tool_result",
                "tool_use_id": TOOL["id"],
                "content": '{"available":true}',
            }
        ]
        assert len(calls) == 2
        return reply(FINAL_TURN, stream=body.get("stream", False))

    return definition, tools, calls, effects, httpx.MockTransport(respond)


async def finish(host, ref, control, seconds):
    run = await host.aattach(ref)
    assert (await run.wait_for_control(wait_timeout=seconds)).controls == (control,)
    args = (control["action_id"], control["digest"])
    receipt = await run.approve(*args, command_id="approve")
    result = (await run.wait_for_control(wait_timeout=seconds)).snapshot
    assert result.state == "succeeded" and result.result == "Ready.", result
    assert await run.approve(*args, command_id="approve") == receipt


@pytest.mark.parametrize("stream", [False, True])
def test_approval_resume_after_sqlite_reopen_retains_native_blocks_and_original_arguments(
    tmp_path, stream
):
    async def run():
        definition, tools, calls, effects, transport = fixtures()
        async with httpx.AsyncClient(transport=transport) as client:

            def host():
                engine = r.LocalEngine(
                    r.SQLiteStore(tmp_path / "thinking.sqlite"),
                    providers={"default": adapter(client=client, stream=stream)},
                    tools=tools,
                    model_continuation=True,
                    model_history=r.CompleteModelHistory(),
                )
                return r.Runtime(engine, owned=True)

            async with host() as runtime:
                handle = await runtime.create_agent(definition).submit("q", command_id="submit")
                ref = handle.ref
                (control,) = (await handle.wait_for_control(wait_timeout=8)).controls
                assert control["kind"] == "approval" and len(calls) == 1 and not effects
                assert "opaque-signature" not in json.dumps(control)
            async with host() as runtime:
                await finish(runtime, ref, control, 8)
            assert len(calls) == 2 and effects == ["warehouse"]

    asyncio.run(asyncio.wait_for(run(), 25))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires Temporal Service")
def test_temporal_worker_replacement_reuses_signed_model_decision(tmp_path):
    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "claude-thinking-" + uuid.uuid4().hex
        definition, tools, calls, effects, transport = fixtures()
        async with (
            httpx.AsyncClient(transport=transport) as original_client,
            httpx.AsyncClient(transport=transport) as replacement_client,
        ):

            def worker_runtime(http):
                return r.TemporalRuntime(
                    providers={"default": adapter(client=http, stream=True)},
                    tools=tools,
                    model_continuation=True,
                    model_history=r.CompleteModelHistory(),
                )

            original = worker_runtime(original_client)
            engine = r.TemporalEngine(
                client,
                task_queue=queue,
                scope=r.Scope("claude-thinking", queue),
                release=original.orchestration_release,
            )
            try:
                async with r.build_temporal_worker(client, task_queue=queue, runtime=original):
                    async with r.Runtime.from_temporal(engine) as host:
                        handle = await host.create_agent(definition).submit(
                            "q", command_id="submit"
                        )
                        ref = handle.ref
                        (control,) = (await handle.wait_for_control(wait_timeout=20)).controls
                        assert control["kind"] == "approval" and len(calls) == 1 and not effects
                replacement = worker_runtime(replacement_client)
                assert replacement.orchestration_release == original.orchestration_release
                async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
                    async with r.Runtime.from_temporal(engine) as host:
                        await finish(host, ref, control, 20)
                    history = await client.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / "run-claude-thinking.json").write_text(
                        history.to_json(), encoding="utf-8"
                    )
                    await r.replay_temporal_history(history, namespace=client.namespace)
                assert len(calls) == 2 and effects == ["warehouse"]
            finally:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 70))
