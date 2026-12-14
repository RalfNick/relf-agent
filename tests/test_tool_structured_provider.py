"""Exercise structured output on tool-capable models without native JSON mode."""

import asyncio
import json
import os
import uuid
from contextlib import aclosing

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import ProviderError, ValidationError

from .test_model_chat import Frames, chunk, sse

OUTPUT = "relf_submit_output"
SCHEMA = {
    "type": "object",
    "properties": {"count": {"type": "integer"}},
    "required": ["count"],
    "additionalProperties": False,
}
MESSAGES = [{"role": "user", "content": "Return the count."}]
READ = {
    "type": "function",
    "function": {"name": "lookup", "parameters": {"type": "object"}},
}


def chat_response(calls=(), *, text=None):
    tool_calls = [
        {
            "type": "function",
            "id": call_id,
            "function": {"name": name, "arguments": json.dumps(args)},
        }
        for call_id, name, args in calls
    ]
    message = {"content": text}
    if tool_calls:
        message["tool_calls"] = tool_calls
    return {
        "choices": [{"finish_reason": "tool_calls" if tool_calls else "stop", "message": message}],
        "usage": {"prompt_tokens": 7, "completion_tokens": 3},
    }


def test_tool_structured_provider_enforces_one_schema_and_keeps_input_detached():
    async def scenario():
        sent = []

        def reply(request):
            sent.append(json.loads(request.content))
            return httpx.Response(200, json=chat_response([("out", OUTPUT, {"count": 2})]))

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            source = r.OpenAIChatProvider("fixture", api_key="fixture", client=client)
            schema = json.loads(json.dumps(SCHEMA))
            provider = r.ToolStructuredModelProvider(source, output_schema=schema)
            schema["required"].clear()
            provider.identity["output_schema"].clear()
            output = await provider.complete(MESSAGES, [READ])
        assert output == r.ModelResponse(
            {"count": 2}, usage={"input_tokens": 7, "output_tokens": 3}
        )
        assert MESSAGES == [{"role": "user", "content": "Return the count."}]
        (body,) = sent
        assert body["tools"][0] == READ
        synthetic = body["tools"][1]["function"]
        assert synthetic["name"] == OUTPUT and synthetic["parameters"] == SCHEMA
        assert OUTPUT in body["messages"][0]["content"]
        assert provider.identity["output_schema"] == SCHEMA
        assert "response_format" not in body

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "data",
    [
        chat_response(text='{"count":2}'),
        chat_response([("out", OUTPUT, {"count": True})]),
        chat_response([("out", OUTPUT, {"count": 2}), ("write", "lookup", {})]),
        chat_response([("out0", OUTPUT, {"count": 2}), ("out1", OUTPUT, {"count": 3})]),
    ],
)
def test_tool_structured_invalid_or_mixed_completion_returns_no_decision(data):
    async def scenario():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, json=data))
        ) as client:
            provider = r.ToolStructuredModelProvider(
                r.OpenAIChatProvider("fixture", api_key="fixture", client=client),
                output_schema=SCHEMA,
            )
            with pytest.raises(ProviderError):
                await provider.complete(MESSAGES, [READ])

    asyncio.run(scenario())


def test_tool_structured_refuses_existing_tool_and_incompatible_provider_before_http():
    async def scenario():
        def offline(request):
            raise AssertionError("The refusal must precede HTTP")

        async with httpx.AsyncClient(transport=httpx.MockTransport(offline)) as client:
            source = r.OpenAIChatProvider("fixture", api_key="fixture", client=client)
            provider = r.ToolStructuredModelProvider(source, output_schema=SCHEMA)
            collision = {"type": "function", "function": {"name": OUTPUT, "parameters": SCHEMA}}
            with pytest.raises(ValidationError, match="reserved"):
                await provider.complete(MESSAGES, [collision])
            with pytest.raises(ValidationError, match="tool capability"):
                r.ToolStructuredModelProvider(
                    r.GeminiProvider("fixture", api_key="fixture", client=client),
                    output_schema=SCHEMA,
                )
            with pytest.raises(ValidationError, match="continuation"):
                r.ToolStructuredModelProvider(
                    r.GeminiFunctionProvider("fixture", api_key="fixture", client=client),
                    output_schema=SCHEMA,
                )

    asyncio.run(scenario())


def test_tool_structured_sse_returns_final_only_after_source_finishes_and_closes():
    wire = Frames(
        sse(
            [
                chunk({"content": "Working."}),
                chunk(
                    {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "out",
                                "type": "function",
                                "function": {"name": OUTPUT, "arguments": '{"count":'},
                            }
                        ]
                    }
                ),
                chunk({"tool_calls": [{"index": 0, "function": {"arguments": "2}"}}]}),
                chunk(finish="tool_calls"),
                "[DONE]",
            ]
        )
    )

    async def scenario():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=wire))
        ) as client:
            provider = r.ToolStructuredModelProvider(
                r.OpenAIChatProvider("fixture", api_key="fixture", client=client),
                output_schema=SCHEMA,
            )
            async with aclosing(provider.stream(MESSAGES, [])) as stream:
                assert (await anext(stream)).text == "Working." and not wire.closed
                final = await anext(stream)
                assert wire.closed and final.response == r.ModelResponse({"count": 2})
                with pytest.raises(StopAsyncIteration):
                    await anext(stream)

    asyncio.run(scenario())


@pytest.mark.parametrize("rejected", [True, False])
def test_ordered_fallback_preserves_output_tool_and_stops_on_invalid_result(rejected):
    async def scenario():
        attempts = []

        def reply(request):
            body = json.loads(request.content)
            attempts.append(body)
            if len(attempts) == 1 and rejected:
                return httpx.Response(429)
            count = 2 if len(attempts) == 2 else False
            return httpx.Response(200, json=chat_response([("out", OUTPUT, {"count": count})]))

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            primary = r.OpenAIChatProvider("primary", api_key="fixture", client=client)
            backup = r.OpenAIChatProvider("backup", api_key="fixture", client=client)
            provider = r.ToolStructuredModelProvider(
                r.FallbackModelProvider([primary, backup]), output_schema=SCHEMA
            )
            if rejected:
                final = await provider.complete(MESSAGES, [])
                assert final.output == {"count": 2}
                assert final.usage["relf_fallback"]["selected"] == 1
            else:
                with pytest.raises(ProviderError):
                    await provider.complete(MESSAGES, [])
        assert len(attempts) == (2 if rejected else 1)
        assert all(v["tools"][0]["function"]["parameters"] == SCHEMA for v in attempts)

    asyncio.run(scenario())


def fixture_tool():
    tools, effects = r.ToolRegistry(), []

    async def lookup(arguments, context):
        effects.append(context.effect_key)
        return {"count": 2}

    tools.register(
        r.ToolSpec("lookup", "Find count", {"type": "object"}, requires_approval=True),
        lookup,
    )
    return tools, effects


def fixture_reply():
    sent = []

    def reply(request):
        body = json.loads(request.content)
        sent.append(body)
        assert body["tools"][-1]["function"]["name"] == OUTPUT
        if len(sent) == 1:
            data = chat_response([("lookup-id", "lookup", {})])
        else:
            assert len(sent) == 2
            assert body["messages"][-1]["role"] == "tool"
            assert body["messages"][-1]["tool_call_id"] == "lookup-id"
            data = chat_response([("out", OUTPUT, {"count": 2})])
        return httpx.Response(200, json=data)

    return sent, reply


async def submit_for_review(runtime):
    # The result Schema belongs to the configured provider and is declared once.
    spec = r.AgentSpec("inventory", "Look up the count.", ("lookup",))
    root = await runtime.create_agent(spec).submit("q", command_id="submit")
    (control,) = (await root.wait_for_control(wait_timeout=15)).controls
    assert control["kind"] == "approval"
    return root.ref, control


async def finish_review(runtime, ref, control):
    root = await runtime.aattach(ref)
    assert (await root.wait_for_control(wait_timeout=15)).controls == (control,)
    args = control["action_id"], control["digest"]
    receipt = await root.approve(*args, command_id="approve")
    result = await root.wait_for_control(wait_timeout=15)
    assert result.snapshot.state == "succeeded" and result.snapshot.result == {"count": 2}
    assert await root.approve(*args, command_id="approve") == receipt
    assert [a["tool"] for a in result.snapshot.actions if a["kind"] == "tool"] == ["lookup"]


def test_router_selects_tool_capable_model_and_sqlite_reopen_keeps_original_approval(tmp_path):
    async def scenario():
        sent, reply = fixture_reply()
        tools, effects = fixture_tool()
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            source = r.OpenAIChatProvider("fixture", api_key="fixture", client=client)
            text_only = r.GeminiProvider("unselected", api_key="fixture", client=client)
            router = r.ModelRouter([r.ModelRoute("text", text_only), r.ModelRoute("tools", source)])
            provider = r.ToolStructuredModelProvider(router, output_schema=SCHEMA)

            def host():
                return r.Runtime(
                    r.LocalEngine(
                        r.SQLiteStore(tmp_path / "runtime.sqlite"),
                        providers={"default": provider},
                        tools=tools,
                    ),
                    owned=True,
                )

            async with host() as runtime:
                ref, control = await submit_for_review(runtime)
                assert effects == []
            async with host() as runtime:
                await finish_review(runtime, ref, control)
            assert len(effects) == 1 and len(sent) == 2

    asyncio.run(scenario())


def test_tool_structured_profile_uses_existing_provider_and_retry_registration(
    tmp_path, monkeypatch
):
    from relf_agent.model_retry import requires_retry_admission

    monkeypatch.setenv("OPENAI_API_KEY", "isolated-fixture")
    profile = r.RuntimeProfile(
        "result",
        "1",
        {
            "default": {
                "adapter": "tool-structured",
                "config": {
                    "output_schema": SCHEMA,
                    "provider": {
                        "adapter": "model-retry",
                        "config": {
                            "provider": {
                                "adapter": "chat-completions",
                                "config": {"model": "fixture"},
                            }
                        },
                    },
                },
            }
        },
    )
    with r.RuntimeBuilder().build(profile, tmp_path / "profile.sqlite") as runtime:
        run = runtime.submit(r.AgentSpec("output", "Report count."), "q", command_id="run")
        identity = runtime.diagnostics(run.run_id).manifest["providers"]["default"]
        assert identity["output_schema"] == SCHEMA and requires_retry_admission(identity)
        assert "isolated-fixture" not in json.dumps(identity)


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires Temporal Service")
def test_temporal_worker_replacement_preserves_tool_structured_result_strategy(tmp_path):
    async def scenario():
        from temporalio.client import Client

        temporal = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "tool-output-" + uuid.uuid4().hex
        sent, reply = fixture_reply()
        tools, effects = fixture_tool()
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            provider = r.ToolStructuredModelProvider(
                r.OpenAIChatProvider("fixture", api_key="fixture", client=client),
                output_schema=SCHEMA,
            )
            execution = r.TemporalRuntime(providers={"default": provider}, tools=tools)
            engine = r.TemporalEngine(
                temporal,
                task_queue=queue,
                scope=r.Scope("tool-output", queue),
                release=execution.orchestration_release,
            )
            try:
                async with r.build_temporal_worker(temporal, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as runtime:
                        ref, control = await submit_for_review(runtime)
                        assert effects == []
                async with r.build_temporal_worker(temporal, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as runtime:
                        await finish_review(runtime, ref, control)
                    assert len(effects) == 1 and len(sent) == 2
                    history = await temporal.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / f"{ref.run_id}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=temporal.namespace)
            finally:
                await engine.aclose()

    asyncio.run(scenario())
