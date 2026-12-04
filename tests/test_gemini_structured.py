"""Exercise completed JSON decisions on both GenerateContent adapters."""

import asyncio
import json
import os
import uuid

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import ProviderError, ValidationError

from .test_anthropic_structured import fixture_tools
from .test_model_chat import Frames, sse

SCHEMA = {
    "type": "object",
    "properties": {
        "status": {"type": "string", "enum": ["ready"]},
        "count": {"$ref": "#/$defs/count"},
        "comment": {"type": "string"},
    },
    "$defs": {"count": {"type": "integer"}},
    "required": ["status", "count"],
    "additionalProperties": False,
}
MESSAGES = [{"role": "user", "content": "Return a structured order status."}]
ANSWER = '{"status":"ready","count":2}'
PROVIDERS = [r.GeminiProvider, r.GeminiFunctionProvider]


def candidate(parts, reason=None):
    data = {"content": {"role": "model", "parts": parts}}
    if reason is not None:
        data["finishReason"] = reason
    return {"candidates": [data]}


def result(output, *, stream, reason="STOP"):
    usage = {"promptTokenCount": 7, "candidatesTokenCount": 4}
    if not stream:
        return httpx.Response(
            200,
            json={
                **candidate([{"text": "invisible", "thought": True}, {"text": output}], reason),
                "usageMetadata": usage,
            },
        )
    return httpx.Response(
        200,
        stream=Frames(
            sse(
                [
                    candidate([{"text": "invisible", "thought": True}]),
                    candidate([{"text": output[:5]}]),
                    candidate([{"text": output[5:]}]),
                    {"candidates": [{"finishReason": reason}], "usageMetadata": usage},
                ]
            )
        ),
    )


@pytest.mark.parametrize("provider_type", PROVIDERS)
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("root", ["object", "array"])
def test_gemini_structured_output_has_pinned_schema_and_validated_final_json(
    provider_type, stream, root
):
    async def scenario():
        schema = SCHEMA if root == "object" else {"type": "array", "items": {"type": "integer"}}
        output = ANSWER if root == "object" else "[1,2]"
        request_schema = json.loads(json.dumps(schema))
        requests = []

        def reply(request):
            requests.append((str(request.url), json.loads(request.content)))
            return result(output, stream=stream)

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            provider = provider_type(
                "fixture",
                api_key="local-fixture",
                client=client,
                output_schema=request_schema,
                stream=stream,
            )
            request_schema.clear()
            provider.identity["output_schema"].clear()
            final = await provider.complete(MESSAGES, [])
        ((url, body),) = requests
        assert url.endswith(":streamGenerateContent?alt=sse" if stream else ":generateContent")
        assert body["generationConfig"] == {
            "maxOutputTokens": 1024,
            "responseMimeType": "application/json",
            "responseJsonSchema": schema,
        }
        assert final.output == output and final.usage == {"input_tokens": 7, "output_tokens": 4}
        original = provider_type("fixture", api_key="local-fixture")
        assert "output_schema" not in original.identity
        assert original._prepared(MESSAGES, [])[1]["generationConfig"] == {"maxOutputTokens": 1024}

    asyncio.run(scenario())


@pytest.mark.parametrize("provider_type", PROVIDERS)
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize(
    "output,reason",
    [
        ('{"status":"ready","count":true}', "STOP"),
        ('{"status":"ready","count":2,"count":3}', "STOP"),
        ('{"status":"ready","count":1e500}', "STOP"),
        ('{"status":"ready",', "STOP"),
        (ANSWER, "MAX_TOKENS"),
    ],
)
def test_invalid_gemini_structured_output_cannot_complete(provider_type, stream, output, reason):
    async def scenario():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _: result(output, stream=stream, reason=reason))
        ) as client:
            provider = provider_type(
                "fixture",
                api_key="local-fixture",
                client=client,
                output_schema=SCHEMA,
                stream=stream,
            )
            with pytest.raises(ProviderError):
                await provider.complete(MESSAGES, [])

    asyncio.run(scenario())


@pytest.mark.parametrize("ref", ["https://example.invalid/schema", "#/$defs/missing", "#"])
def test_gemini_profile_rejects_unresolvable_schema_before_store_creation(tmp_path, ref):
    schema = {"type": "object", "properties": {"count": {"$ref": ref}}}
    profile = r.RuntimeProfile(
        "gemini",
        "1",
        {
            "default": {
                "adapter": "gemini-content",
                "config": {"model": "fixture", "output_schema": schema},
            }
        },
    )
    database = tmp_path / "not-created.sqlite"
    with pytest.raises(ValidationError, match="Schema"):
        r.RuntimeBuilder().build(profile, database)
    assert not database.exists()


@pytest.mark.parametrize("adapter", ["gemini-content", "gemini-functions"])
def test_gemini_profile_pins_output_schema_in_provider_release(tmp_path, monkeypatch, adapter):
    monkeypatch.setenv("GEMINI_API_KEY", "fixture-key")
    profile = r.RuntimeProfile(
        "gemini",
        "1",
        {"default": {"adapter": adapter, "config": {"model": "fixture", "output_schema": SCHEMA}}},
        {"model_continuation": {"adapter": "native"}} if adapter == "gemini-functions" else {},
    )
    with r.RuntimeBuilder().build(profile, tmp_path / "release.sqlite") as engine:
        spec = r.AgentSpec("summary", "Return the status", output_schema=SCHEMA)
        run = engine.submit(spec, "q", command_id="submit")
        manifest = engine.diagnostics(run.run_id).manifest
        assert manifest["providers"]["default"]["output_schema"] == SCHEMA
        assert "fixture-key" not in json.dumps(manifest)


def configured_functions(stream):
    part = {
        "functionCall": {"id": "native-call", "name": "read", "args": {}},
        "thoughtSignature": "c2ln",
    }
    seen = []

    def reply(request):
        body = json.loads(request.content)
        seen.append(body)
        assert body["generationConfig"]["responseJsonSchema"] == SCHEMA
        assert body["tools"][0]["functionDeclarations"][0]["name"] == "read"
        if len(seen) == 1:
            packet = candidate([part], "STOP")
            if stream:
                return httpx.Response(200, stream=Frames(sse([packet])))
            return httpx.Response(200, json=packet)
        assert len(seen) == 2
        assert body["contents"][-2] == {"role": "model", "parts": [part]}
        assert body["contents"][-1]["parts"] == [
            {"functionResponse": {"name": "read", "id": "native-call", "response": {"count": 2}}}
        ]
        return result(ANSWER, stream=stream)

    return seen, reply


async def finish_review(runtime, ref, original):
    handle = await runtime.aattach(ref)
    current = await handle.wait_for_control(wait_timeout=20)
    assert current.controls == (original,)
    args = original["action_id"], original["digest"]
    receipt = await handle.approve(*args, command_id="approve")
    done = await handle.wait_for_control(wait_timeout=20)
    assert done.snapshot.state == "succeeded" and done.snapshot.result == json.loads(ANSWER)
    assert await handle.approve(*args, command_id="approve") == receipt
    return done


@pytest.mark.parametrize("stream", [False, True])
def test_gemini_schema_survives_sqlite_reopen_and_signed_tool_approval(tmp_path, stream):
    async def scenario():
        seen, reply = configured_functions(stream)
        tools, calls = fixture_tools()
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            provider = r.GeminiFunctionProvider(
                "fixture",
                api_key="local-fixture",
                client=client,
                output_schema=SCHEMA,
                stream=stream,
            )

            def host():
                return r.Runtime(
                    r.LocalEngine(
                        r.SQLiteStore(tmp_path / "resume.sqlite"),
                        providers={"default": provider},
                        tools=tools,
                        model_continuation=True,
                    ),
                    owned=True,
                )

            async with host() as runtime:
                spec = r.AgentSpec("summary", "Read the stock", ("read",), output_schema=SCHEMA)
                handle = await runtime.create_agent(spec).submit("request", command_id="submit")
                ref = handle.ref
                (original,) = (await handle.wait_for_control(wait_timeout=5)).controls
                assert original["kind"] == "approval" and calls == []
            async with host() as runtime:
                await finish_review(runtime, ref, original)
            assert len(seen) == 2 and len(calls) == 1

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires Temporal Service")
def test_real_temporal_worker_change_preserves_gemini_schema_and_signed_call(tmp_path):
    async def scenario():
        from temporalio.client import Client

        from relf_agent.temporal import TemporalEngine, build_temporal_worker
        from relf_agent.temporal_activities import TemporalRuntime

        temporal = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "gemini-schema-" + uuid.uuid4().hex
        tools, calls = fixture_tools()
        seen, reply = configured_functions(True)
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            provider = r.GeminiFunctionProvider(
                "fixture", api_key="local-fixture", client=client, output_schema=SCHEMA, stream=True
            )
            execution = TemporalRuntime(
                providers={"default": provider}, tools=tools, model_continuation=True
            )
            engine = TemporalEngine(
                temporal,
                task_queue=queue,
                scope=r.Scope("gemini-schema", queue),
                release=execution.orchestration_release,
            )
            try:
                async with build_temporal_worker(temporal, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as runtime:
                        spec = r.AgentSpec(
                            "summary", "Read the stock", ("read",), output_schema=SCHEMA
                        )
                        handle = await runtime.create_agent(spec).submit(
                            "request", command_id="submit"
                        )
                        ref = handle.ref
                        (original,) = (await handle.wait_for_control(wait_timeout=20)).controls
                        assert original["kind"] == "approval" and calls == []
                async with build_temporal_worker(temporal, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as runtime:
                        await finish_review(runtime, ref, original)
                    assert len(seen) == 2 and len(calls) == 1
                    history = await temporal.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / f"{ref.run_id}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=temporal.namespace)
            finally:
                await engine.aclose()

    asyncio.run(scenario())
