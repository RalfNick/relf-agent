"""Explicit correction stays within the original model invocation."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import ProviderError, ProviderUnavailable, ValidationError

from .test_model_chat import Frames, chunk, sse
from .test_tool_structured_provider import MESSAGES, OUTPUT, READ, SCHEMA, chat_response


def correcting(client, *, maximum=1):
    source = r.OpenAIChatProvider("fixture", api_key="fixture", client=client)
    return r.ToolStructuredModelProvider.with_correction(
        source, output_schema=SCHEMA, max_corrections=maximum
    )


@pytest.mark.parametrize("backend", ["local", "temporal", "temporal-continuation"])
@pytest.mark.parametrize("outcome", ["strict", "exhausted", "timeout", "correction-timeout"])
def test_schema_rejection_settles_only_a_complete_response(backend, outcome, tmp_path):
    if backend != "local" and not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires Temporal Service")

    @asynccontextmanager
    async def host(provider):
        tools = r.ToolRegistry()
        if backend == "local":
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "run.sqlite"), providers={"default": provider}, tools=tools
            )
            async with r.Runtime(engine, owned=True) as runtime:
                yield runtime, None
            return

        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "structured-rejection-" + uuid.uuid4().hex
        worker = r.TemporalRuntime(
            providers={"default": provider},
            tools=tools,
            model_continuation=backend == "temporal-continuation",
        )
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("structured", queue),
            release=worker.orchestration_release,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                async with r.Runtime.from_temporal(engine) as runtime:
                    yield runtime, client
        finally:
            await engine.aclose()

    async def scenario():
        sent = []
        attempts = 2 if outcome in {"exhausted", "correction-timeout"} else 1
        known = outcome in {"strict", "exhausted"}

        def reply(request):
            sent.append(json.loads(request.content))
            if not known and len(sent) == attempts:
                raise httpx.ReadTimeout("model response missing", request=request)
            calls = [(f"out-{len(sent)}", OUTPUT, {"count": False})]
            return httpx.Response(200, json=chat_response(calls))

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            source = r.OpenAIChatProvider("fixture", api_key="fixture", client=client)
            provider = (
                correcting(client)
                if attempts == 2
                else r.ToolStructuredModelProvider(source, output_schema=SCHEMA)
            )
            async with host(provider) as (runtime, temporal):
                run = await runtime.create_agent(r.AgentSpec("agent", "Return count.")).submit(
                    "q", command_id="submit"
                )
                snapshot = (await run.wait(wait_timeout=15)).snapshot
                expected = "failed" if known or temporal is not None else "waiting_reconciliation"
                assert snapshot.state == expected, snapshot
                assert snapshot.error["code"] == "provider_error" and snapshot.result is None
                (action,) = snapshot.actions
                assert action["kind"] == "model"
                (attempt,) = action["attempts"]
                budget = (await run.diagnostics()).budget
                held = budget["held"] if temporal is None else budget["unknown"]
                event_kinds = [event.kind for event in await run.events()]
                assert "decision_adopted" not in event_kinds
                if known:
                    assert action["status"] == "rejected" and attempt["status"] == "completed"
                    receipt = action["received_response"]
                    assert receipt["rejection"] == "output_schema_mismatch"
                    assert receipt["output"] is None and receipt["tool_calls"] == []
                    assert receipt["usage"]["input_tokens"] == attempts * 7
                    assert receipt["usage"]["output_tokens"] == attempts * 3
                    assert held == 0 and budget["spent"] == 1
                    assert event_kinds.index("model_response_recorded") < event_kinds.index(
                        "decision_rejected"
                    )
                else:
                    assert action["status"] == "outcome_unknown" and attempt["status"] == "unknown"
                    assert action.get("received_response") is None
                    assert held == 1 and budget["spent"] == 0
                ref = run.ref
                if temporal is not None and known:
                    handle = temporal.get_workflow_handle(ref.run_id)
                    history = await handle.fetch_history()
                    (tmp_path / f"{backend}-{outcome}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=temporal.namespace)
            if backend == "local":
                async with host(provider) as (runtime, _):
                    reopened = await (await runtime.aattach(ref)).diagnostics()
                    assert reopened.snapshot == snapshot and reopened.budget == budget
            assert len(sent) == attempts

    asyncio.run(scenario())


def test_correction_feedback_matches_original_call_and_aggregates_known_usage():
    async def scenario():
        requests = []

        def reply(request):
            requests.append(json.loads(request.content))
            count = False if len(requests) == 1 else 2
            return httpx.Response(
                200, json=chat_response([("call-" + str(len(requests)), OUTPUT, {"count": count})])
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            finalized = await correcting(client).complete(MESSAGES, [READ])
        assert finalized.output == {"count": 2} and finalized.tool_calls == ()
        assert finalized.usage == {
            "input_tokens": 14,
            "output_tokens": 6,
            "relf_structured_output": {"corrections": 1},
        }
        initial, correction = requests
        assert correction["messages"][:-2] == initial["messages"]
        assistant, feedback = correction["messages"][-2:]
        assert assistant["tool_calls"][0]["id"] == feedback["tool_call_id"] == "call-1"
        assert json.loads(assistant["tool_calls"][0]["function"]["arguments"]) == {"count": False}
        assert json.loads(feedback["content"])["error"]["code"] == "output_schema_mismatch"
        assert [tool["function"]["name"] for tool in correction["tools"]] == [OUTPUT]

    asyncio.run(scenario())


@pytest.mark.parametrize("second", ["invalid", "business"])
def test_correction_exhaustion_and_business_call_end_the_original_model_invocation(second):
    async def scenario():
        attempts = []

        def reply(request):
            attempts.append(request)
            call = OUTPUT if len(attempts) == 1 or second == "invalid" else "lookup"
            return httpx.Response(
                200, json=chat_response([("call-" + str(len(attempts)), call, {"count": False})])
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            with pytest.raises(ProviderError):
                await correcting(client).complete(MESSAGES, [READ])
        assert len(attempts) == 2

    asyncio.run(scenario())


def test_mixed_proposal_never_starts_output_correction():
    async def scenario():
        attempts = []

        def reply(request):
            attempts.append(request)
            return httpx.Response(
                200,
                json=chat_response([("out", OUTPUT, {"count": False}), ("write", "lookup", {})]),
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            with pytest.raises(ProviderError):
                await correcting(client, maximum=2).complete(MESSAGES, [READ])
        assert len(attempts) == 1

    asyncio.run(scenario())


def test_correction_requires_original_admission_again():
    from relf_agent.model_retry import model_retry_admission

    async def scenario():
        attempts, admissions = [], []

        def reply(request):
            attempts.append(request)
            return httpx.Response(200, json=chat_response([("out", OUTPUT, {"count": True})]))

        async def closed():
            admissions.append(True)
            raise ValidationError("Original Run closed")

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            with model_retry_admission(closed), pytest.raises(ValidationError, match="closed"):
                await correcting(client).complete(MESSAGES, [])
        assert admissions == [True] and len(attempts) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("stage", ["transport", "preflight"])
def test_late_provider_rejection_cannot_trigger_outer_model_fallback(stage):
    async def scenario():
        attempts = []

        def reply(request):
            attempts.append(json.loads(request.content)["model"])
            if len(attempts) == 1:
                return httpx.Response(200, json=chat_response([("out", OUTPUT, {"count": True})]))
            return httpx.Response(429)

        class Source(r.OpenAIChatProvider):
            def validate_request(self, messages, tools):
                if stage == "preflight" and messages[-1].get("tool_call_id") == "out":
                    raise ProviderUnavailable("provider_unavailable")
                return super().validate_request(messages, tools)

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            primary = r.ToolStructuredModelProvider.with_correction(
                Source("fixture", api_key="fixture", client=client), output_schema=SCHEMA
            )
            backup = r.ToolStructuredModelProvider(
                r.OpenAIChatProvider("backup", api_key="fixture", client=client),
                output_schema=SCHEMA,
            )
            with pytest.raises(ProviderError, match="corrective request"):
                await r.FallbackModelProvider([primary, backup]).complete(MESSAGES, [])
        assert attempts == ["fixture"] * (1 if stage == "preflight" else 2)

    asyncio.run(scenario())


def test_stream_hides_rejected_attempt_text_and_closes_each_source():
    def frames(text, value, call_id):
        return Frames(
            sse(
                [
                    chunk({"content": text}),
                    chunk(
                        {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "id": call_id,
                                    "type": "function",
                                    "function": {
                                        "name": OUTPUT,
                                        "arguments": json.dumps({"count": value}),
                                    },
                                }
                            ]
                        }
                    ),
                    chunk(finish="tool_calls"),
                    "[DONE]",
                ]
            )
        )

    raw = [frames("Rejected preview.", False, "one"), frames("Corrected preview.", 2, "two")]
    reads = []

    def reply(request):
        wire = raw[len(reads)]
        reads.append(wire)
        return httpx.Response(200, stream=wire)

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            events = [event async for event in correcting(client).stream(MESSAGES, [])]
        assert [event.kind for event in events] == ["text", "response"]
        assert events[0].text == "Corrected preview."
        assert events[1].response.output == {"count": 2}
        assert events[1].response.usage == {"relf_structured_output": {"corrections": 1}}
        assert all(source.closed for source in raw)

    asyncio.run(scenario())


def test_profile_bounds_correction_in_release(tmp_path, monkeypatch):
    from relf_agent.model_retry import requires_retry_admission

    monkeypatch.setenv("OPENAI_API_KEY", "fixture-only")
    config = {
        "provider": {"adapter": "chat-completions", "config": {"model": "fixture"}},
        "output_schema": SCHEMA,
    }
    for value in (True, 0, 4, 1):
        profile = r.RuntimeProfile(
            "correct",
            "1",
            {
                "default": {
                    "adapter": "tool-structured",
                    "config": {**config, "max_corrections": value},
                }
            },
        )
        path = tmp_path / "profile.sqlite"
        if type(value) is not int or value != 1:
            with pytest.raises(ValidationError, match="one to three"):
                r.RuntimeBuilder().build(profile, path)
            assert not path.exists()
        else:
            with r.RuntimeBuilder().build(profile, path) as runtime:
                run = runtime.submit(r.AgentSpec("agent", "Return count."), "q", command_id="test")
                identity = runtime.diagnostics(run.run_id).manifest["providers"]["default"]
                assert identity["max_corrections"] == 1 and requires_retry_admission(identity)


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires Temporal Service")
@pytest.mark.parametrize("cancel", [False, True])
def test_temporal_original_authority_allows_or_cancels_corrective_call(
    tmp_path, monkeypatch, cancel
):
    async def scenario():
        from temporalio.client import Client

        from relf_agent import model_retry

        preparing, release = asyncio.Event(), asyncio.Event()
        sent = []

        async def pause(seconds):
            preparing.set()
            await release.wait()

        def reply(request):
            sent.append(json.loads(request.content))
            count = False if len(sent) == 1 else 2
            return httpx.Response(
                200, json=chat_response([("call-" + str(len(sent)), OUTPUT, {"count": count})])
            )

        monkeypatch.setattr(model_retry, "sleep", pause)
        temporal = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "tool-correction-" + uuid.uuid4().hex
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            execution = r.TemporalRuntime(
                providers={"default": correcting(client)}, tools=r.ToolRegistry()
            )
            engine = r.TemporalEngine(
                temporal,
                task_queue=queue,
                scope=r.Scope("correction", queue),
                release=execution.orchestration_release,
            )
            try:
                async with r.build_temporal_worker(temporal, task_queue=queue, runtime=execution):
                    async with r.Runtime.from_temporal(engine) as runtime:
                        run = await runtime.create_agent(
                            r.AgentSpec("agent", "Return count.")
                        ).submit("q", command_id="submit")
                        try:
                            await asyncio.wait_for(preparing.wait(), 15)
                            assert len(sent) == 1
                            if cancel:
                                receipt = await run.cancel(command_id="cancel")
                                assert receipt == await run.cancel(command_id="cancel")
                        finally:
                            release.set()
                        done = await run.wait(wait_timeout=15, terminal_only=True)
                        assert done.snapshot.state == ("cancelled" if cancel else "succeeded")
                        if not cancel:
                            assert done.snapshot.result == {"count": 2}
                            (action,) = done.snapshot.actions
                            assert action["kind"] == "model"
                            assert action["response"]["usage"]["input_tokens"] == 14
                        history = await temporal.get_workflow_handle(run.ref.run_id).fetch_history()
                        (tmp_path / f"{run.ref.run_id}.json").write_text(history.to_json())
                        await r.replay_temporal_history(history, namespace=temporal.namespace)
                assert len(sent) == (1 if cancel else 2)
            finally:
                await engine.aclose()

    asyncio.run(scenario())
