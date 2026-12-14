"""Validate completed Claude Messages output without admitting partial decisions."""

import asyncio
import json
import os
import uuid

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import ProviderError, ValidationError

from .test_model_chat import Frames
from .test_model_native import native_sse

SCHEMA = {
    "type": "object",
    "properties": {
        "status": {"const": "ready"},
        "count": {"$ref": "#/$defs/count"},
        "comment": {"type": "string"},
    },
    "required": ["status", "count"],
    "additionalProperties": False,
    "$defs": {"count": {"type": "integer"}},
}
MESSAGES = [{"role": "user", "content": "Return status and count."}]


def reply(body, stream, *, reason="end_turn"):
    content = (
        [{"type": "text", "text": body}]
        if isinstance(body, str)
        else [{"type": "tool_use", "id": "call-1", "name": "read", "input": {}}]
    )
    if not stream:
        return httpx.Response(
            200,
            json={
                "role": "assistant",
                "content": content,
                "stop_reason": reason,
                "usage": {"input_tokens": 7, "output_tokens": 4},
            },
        )
    frames = [
        {"type": "message_start", "message": {"role": "assistant", "usage": {"input_tokens": 7}}},
        {"type": "content_block_start", "index": 0, "content_block": content[0]},
        {"type": "content_block_stop", "index": 0},
        {"type": "message_delta", "delta": {"stop_reason": reason}, "usage": {"output_tokens": 4}},
        {"type": "message_stop"},
    ]
    if isinstance(body, str):
        first, second = body[:5], body[5:]
        frames[1]["content_block"] = {"type": "text", "text": first}
        frames.insert(
            2,
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": second},
            },
        )
    return httpx.Response(200, stream=Frames(native_sse(frames)))


@pytest.mark.parametrize("stream", [False, True])
def test_claude_native_schema_applies_at_completed_response(stream):
    async def scenario():
        bodies = []
        supplied = json.loads(json.dumps(SCHEMA))

        def http(request):
            bodies.append(json.loads(request.content))
            return reply('{"status":"ready","count":2}', stream)

        async with httpx.AsyncClient(transport=httpx.MockTransport(http)) as client:
            provider = r.AnthropicProvider(
                "fixture", api_key="fixture", client=client, stream=stream, output_schema=supplied
            )
            supplied["required"].append("comment")
            provider.identity["output_schema"]["properties"].clear()
            result = await provider.complete(MESSAGES, [])
        assert bodies[0]["output_config"] == {"format": {"type": "json_schema", "schema": SCHEMA}}
        assert json.loads(result.output) == {"status": "ready", "count": 2}
        assert result.usage == {"input_tokens": 7, "output_tokens": 4}
        default = r.AnthropicProvider("fixture", api_key="fixture")
        assert "output_schema" not in default.identity
        assert "output_config" not in default._prepared(MESSAGES, [])[1]

    asyncio.run(scenario())


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    "output,reason",
    [
        ('{"status":"ready","count":true}', "end_turn"),
        ('{"status":"ready","count":2,"count":3}', "end_turn"),
        ('{"status":"ready",', "end_turn"),
        ('{"status":"ready","count":2}', "max_tokens"),
        ('{"status":"ready","count":2}', "refusal"),
    ],
)
def test_invalid_or_incomplete_claude_json_is_not_a_decision(stream, output, reason):
    async def scenario():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _: reply(output, stream, reason=reason))
        ) as client:
            provider = r.AnthropicProvider(
                "fixture", api_key="fixture", client=client, stream=stream, output_schema=SCHEMA
            )
            with pytest.raises(ProviderError):
                await provider.complete(MESSAGES, [])

    asyncio.run(scenario())


@pytest.mark.parametrize("ref", ["https://example.invalid/schema", "#/$defs/missing", "#"])
def test_bad_claude_schema_reference_fails_before_profile_creates_database(tmp_path, ref):
    schema = {**SCHEMA, "properties": {"count": {"$ref": ref}, "status": {"type": "string"}}}
    profile = r.RuntimeProfile(
        "claude",
        "1",
        {
            "default": {
                "adapter": "anthropic-messages",
                "config": {"model": "fixture", "output_schema": schema},
            }
        },
    )
    database = tmp_path / "never-created.sqlite"
    with pytest.raises(ValidationError, match="Schema"):
        r.RuntimeBuilder().build(profile, database)
    assert not database.exists()


def test_profile_binds_anthropic_schema_to_original_manifest(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fixture-only-credential")
    profile = r.RuntimeProfile(
        "claude",
        "1",
        {
            "default": {
                "adapter": "anthropic-messages",
                "config": {"model": "fixture", "output_schema": SCHEMA},
            }
        },
    )
    with r.RuntimeBuilder().build(profile, tmp_path / "assembled.sqlite") as engine:
        handle = engine.submit(
            r.AgentSpec("summary", "Read", output_schema=SCHEMA), "q", command_id="submit"
        )
        manifest = engine.diagnostics(handle.run_id).manifest
        assert manifest["providers"]["default"]["output_schema"] == SCHEMA
        assert "fixture-only-credential" not in json.dumps(manifest)


def fixture_requests(stream):
    bodies = []

    def http(request):
        body = json.loads(request.content)
        bodies.append(body)
        assert body["output_config"]["format"]["schema"] == SCHEMA
        if len(bodies) == 1:
            return reply(None, stream, reason="tool_use")
        assert len(bodies) == 2
        assert body["messages"][-1]["content"] == [
            {
                "type": "tool_result",
                "tool_use_id": "call-1",
                "content": '{"count":2}',
            }
        ]
        return reply('{"status":"ready","count":2}', stream)

    return bodies, http


def fixture_tools():
    tools, calls = r.ToolRegistry(), []

    async def read(arguments, context):
        calls.append(context.effect_key)
        return {"count": 2}

    tools.register(
        r.ToolSpec("read", "Read inventory", {"type": "object"}, requires_approval=True),
        read,
    )
    return tools, calls


def fixture_definition():
    return r.AgentSpec("report", "Read and return a report.", ("read",), output_schema=SCHEMA)


@pytest.mark.parametrize("stream", [False, True])
def test_local_reopen_uses_same_claude_schema_and_original_tool_call(tmp_path, stream):
    async def scenario():
        bodies, http = fixture_requests(stream)
        tools, calls = fixture_tools()
        path = tmp_path / "claude.sqlite"
        async with httpx.AsyncClient(transport=httpx.MockTransport(http)) as client:
            provider = r.AnthropicProvider(
                "fixture", api_key="fixture", client=client, stream=stream, output_schema=SCHEMA
            )

            def host():
                return r.Runtime(
                    r.LocalEngine(
                        r.SQLiteStore(path), providers={"default": provider}, tools=tools
                    ),
                    owned=True,
                )

            async with host() as runtime:
                run = await runtime.create_agent(fixture_definition()).submit(
                    "q", command_id="submit"
                )
                ref = run.ref
                (control,) = (await run.wait_for_control(wait_timeout=5)).controls
                assert control["kind"] == "approval" and calls == []
            async with host() as runtime:
                run = await runtime.aattach(ref)
                assert (await run.wait_for_control(wait_timeout=1)).controls == (control,)
                args = control["action_id"], control["digest"]
                receipt = await run.approve(*args, command_id="approve")
                done = await run.wait_for_control(wait_timeout=5)
                assert done.snapshot.state == "succeeded"
                assert done.snapshot.result == {"status": "ready", "count": 2}
                assert await run.approve(*args, command_id="approve") == receipt
                assert len(bodies) == 2 and len(calls) == 1

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires Temporal Service")
def test_temporal_worker_replacement_restores_same_claude_structured_request(tmp_path):
    async def scenario():
        from temporalio.client import Client

        from relf_agent.temporal import TemporalEngine, build_temporal_worker
        from relf_agent.temporal_activities import TemporalRuntime

        temporal = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "claude-schema-" + uuid.uuid4().hex
        bodies, http = fixture_requests(True)
        tools, calls = fixture_tools()
        async with httpx.AsyncClient(transport=httpx.MockTransport(http)) as client:
            provider = r.AnthropicProvider(
                "fixture", api_key="fixture", client=client, stream=True, output_schema=SCHEMA
            )
            execution = TemporalRuntime(providers={"default": provider}, tools=tools)
            engine = TemporalEngine(
                temporal,
                task_queue=queue,
                scope=r.Scope("claude-schema", queue),
                release=execution.orchestration_release,
            )
            try:
                async with build_temporal_worker(temporal, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as runtime:
                        run = await runtime.create_agent(fixture_definition()).submit(
                            "q", command_id="submit"
                        )
                        ref = run.ref
                        (control,) = (await run.wait_for_control(wait_timeout=20)).controls
                        assert control["kind"] == "approval" and calls == []
                async with build_temporal_worker(temporal, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as runtime:
                        run = await runtime.aattach(ref)
                        assert (await run.wait_for_control(wait_timeout=20)).controls == (control,)
                        args = control["action_id"], control["digest"]
                        receipt = await run.approve(*args, command_id="approve")
                        done = await run.wait_for_control(wait_timeout=20)
                        assert done.snapshot.state == "succeeded" and done.snapshot.result == {
                            "status": "ready",
                            "count": 2,
                        }
                        assert await run.approve(*args, command_id="approve") == receipt
                        assert len(bodies) == 2 and len(calls) == 1
                        history = await temporal.get_workflow_handle(ref.run_id).fetch_history()
                        (tmp_path / f"{ref.run_id}.json").write_text(history.to_json())
                        await r.replay_temporal_history(history, namespace=temporal.namespace)
            finally:
                await engine.aclose()

    asyncio.run(scenario())
