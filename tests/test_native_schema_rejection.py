"""A complete native response can be rejected without losing its receipt."""

import asyncio
import os
import uuid

import httpx
import pytest

import relf_agent as r

from .test_anthropic_structured import reply as claude_reply
from .test_gemini_structured import result as gemini_reply
from .test_responses_provider import completed, frames, message

SCHEMA = {
    "type": "object",
    "properties": {"count": {"type": "integer"}},
    "required": ["count"],
    "additionalProperties": False,
}


def responses_reply(output, stream, *, corrupt=None):
    snapshot = completed([message(output)])
    if not stream:
        return httpx.Response(200, json=snapshot)
    events = [
        {
            "type": "response.output_text.delta",
            "output_index": 0,
            "content_index": 0,
            "item_id": "msg_1",
            "delta": "different" if corrupt == "fragments" else output,
        },
        {"type": "response.completed", "response": snapshot},
    ]
    if corrupt == "trailing":
        events.append({"type": "response.in_progress", "response": {"id": "resp_1"}})
    return httpx.Response(200, stream=frames(events))


PROTOCOLS = [
    (r.AnthropicProvider, claude_reply, 7, 4),
    (r.GeminiProvider, lambda output, stream: gemini_reply(output, stream=stream), 7, 4),
    (r.GeminiFunctionProvider, lambda output, stream: gemini_reply(output, stream=stream), 7, 4),
    (r.OpenAIResponsesProvider, responses_reply, 11, 3),
]


async def observe(path, provider_type, reply, stream):
    async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
        provider = provider_type(
            "fixture", api_key="fixture", client=client, output_schema=SCHEMA, stream=stream
        )
        engine = r.LocalEngine(
            r.SQLiteStore(path),
            providers={"default": provider},
            tools=r.ToolRegistry(),
            model_continuation=provider_type is r.GeminiFunctionProvider,
        )
        async with r.Runtime(engine, owned=True) as runtime:
            run = await runtime.create_agent(r.AgentSpec("inventory", "Return JSON")).submit(
                "Return the inventory count.", command_id="submit"
            )
            return (await run.wait(wait_timeout=5)).snapshot, (await run.diagnostics()).budget


@pytest.mark.parametrize("provider_type,wire,input_tokens,output_tokens", PROTOCOLS)
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("text", ['{"count":true}', '{"count":'])
def test_completed_native_schema_rejection_has_usage_and_no_decision(
    tmp_path, provider_type, wire, input_tokens, output_tokens, stream, text
):
    snapshot, budget = asyncio.run(
        observe(tmp_path / "run.sqlite", provider_type, lambda _: wire(text, stream), stream)
    )
    assert snapshot.state == "failed" and snapshot.error == {"code": "provider_error"}
    assert snapshot.result is None
    (action,) = snapshot.actions
    assert action["kind"] == "model" and action["status"] == "rejected"
    assert action["attempts"][0]["status"] == "completed"
    assert action["received_response"] == {
        "rejection": "output_schema_mismatch",
        "usage": {"input_tokens": input_tokens, "output_tokens": output_tokens},
        "output": None,
        "tool_calls": [],
    }
    assert budget == {"limit": 32, "spent": 1, "held": 0}


@pytest.mark.parametrize("corruption", ["fragments", "trailing"])
def test_inconsistent_responses_stream_does_not_establish_rejection_receipt(tmp_path, corruption):
    snapshot, budget = asyncio.run(
        observe(
            tmp_path / "run.sqlite",
            r.OpenAIResponsesProvider,
            lambda _: responses_reply('{"count":true}', True, corrupt=corruption),
            True,
        )
    )
    assert snapshot.state == "waiting_reconciliation"
    (action,) = snapshot.actions
    assert action["status"] == "outcome_unknown" and action.get("received_response") is None
    assert budget == {"limit": 32, "spent": 0, "held": 1}


@pytest.mark.parametrize("provider_type,wire,input_tokens,output_tokens", PROTOCOLS)
def test_temporal_restart_reuses_native_schema_rejection(
    tmp_path, provider_type, wire, input_tokens, output_tokens
):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if not address:
        pytest.skip("requires Temporal Service")
    from temporalio.client import Client

    async def scenario():
        calls = []

        def reply(request):
            calls.append(request.url.path)
            return wire('{"count":true}', True)

        temporal = await Client.connect(address)
        queue = "native-rejection-" + uuid.uuid4().hex
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            provider = provider_type(
                "fixture", api_key="fixture", client=client, output_schema=SCHEMA, stream=True
            )
            worker = r.TemporalRuntime(
                providers={"default": provider},
                tools=r.ToolRegistry(),
                model_continuation=provider_type is r.GeminiFunctionProvider,
            )
            engine = r.TemporalEngine(
                temporal,
                task_queue=queue,
                scope=r.Scope("native", queue),
                release=worker.orchestration_release,
            )
            try:
                async with r.Runtime.from_temporal(engine) as runtime:
                    async with r.build_temporal_worker(temporal, task_queue=queue, runtime=worker):
                        run = await runtime.create_agent(
                            r.AgentSpec("inventory", "Return JSON")
                        ).submit("Return count", command_id="submit")
                        snapshot = (await run.wait(wait_timeout=15)).snapshot
                        assert snapshot.state == "failed" and snapshot.error == {
                            "code": "provider_error"
                        }
                        (action,) = snapshot.actions
                        assert action["kind"] == "model" and action["status"] == "rejected"
                        assert action["attempts"][0]["status"] == "completed"
                        receipt = action["received_response"]
                        assert receipt["rejection"] == "output_schema_mismatch"
                        assert receipt["usage"] == {
                            "input_tokens": input_tokens,
                            "output_tokens": output_tokens,
                        }
                        budget = (await run.diagnostics()).budget
                        assert budget["spent"] == 1 and budget["unknown"] == 0
                    async with r.build_temporal_worker(temporal, task_queue=queue, runtime=worker):
                        reopened = await (await runtime.aattach(run.ref)).diagnostics()
                        assert reopened.snapshot == snapshot and reopened.budget == budget
                        history = await temporal.get_workflow_handle(run.ref.run_id).fetch_history()
                        (tmp_path / f"{provider_type.__name__}.json").write_text(history.to_json())
                        await r.replay_temporal_history(history, namespace=temporal.namespace)
            finally:
                await engine.aclose()
        assert len(calls) == 1

    asyncio.run(scenario())
