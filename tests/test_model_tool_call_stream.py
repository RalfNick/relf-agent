"""Observe tool proposal chunks while the original response is still in flight."""

import asyncio
import json
import os
import uuid
from contextlib import aclosing, asynccontextmanager

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.stream_reporting import attempt_scope
from relf_agent.stream_updates import update_value

from .test_model_chat import Frames, chunk, sse
from .test_model_native import native_sse
from .test_responses_provider import call, completed, frames, message

ANTHROPIC_PROVIDERS = {
    "anthropic": r.AnthropicProvider,
    "anthropic-thinking": r.AnthropicThinkingProvider,
}
PROVIDERS = {
    "chat": r.OpenAIChatProvider,
    "responses": r.OpenAIResponsesProvider,
    **ANTHROPIC_PROVIDERS,
}
MESSAGES = [{"role": "user", "content": "Lookup"}]
TOOL = {"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}
FRAGMENTS = ['{"value":', "7}"]
SIGNATURE = "synthetic-signature"
THOUGHT = "synthetic-private-thought"
NATIVE_START = {"type": "message_start", "message": {"role": "assistant", "content": []}}
NATIVE_TOOL = {"type": "tool_use", "id": "call_7", "name": "lookup", "input": {}}


def payload(index, arguments="", call_id="", name=""):
    return {"index": index, "arguments": arguments, "call_id": call_id, "name": name}


def native_block(index, block, *deltas):
    return [
        {"type": "content_block_start", "index": index, "content_block": block},
        *({"type": "content_block_delta", "index": index, "delta": delta} for delta in deltas),
        {"type": "content_block_stop", "index": index},
    ]


def native_end(reason):
    return [
        {"type": "message_delta", "delta": {"stop_reason": reason}},
        {"type": "message_stop"},
    ]


def native_final():
    return native_sse(
        [
            NATIVE_START,
            *native_block(0, {"type": "text", "text": "done"}),
            *native_end("end_turn"),
        ]
    )


def native_wire(protocol, *, corrupt=False):
    thinking = protocol == "anthropic-thinking"
    prefix = [NATIVE_START]
    if thinking:
        prefix.extend(
            native_block(
                0,
                {"type": "thinking", "thinking": "", "signature": ""},
                {"type": "thinking_delta", "thinking": THOUGHT},
                {"type": "signature_delta", "signature": SIGNATURE},
            )
        )
    prefix.extend(native_block(int(thinking), {"type": "text", "text": "Preparing"}))
    index = int(thinking) + 1
    tool_events = native_block(
        index,
        NATIVE_TOOL,
        {"type": "input_json_delta", "partial_json": FRAGMENTS[0]},
        {"type": "input_json_delta", "partial_json": "[" if corrupt else FRAGMENTS[1]},
    )
    return native_sse(prefix + tool_events[:2]), native_sse(
        tool_events[2:] + native_end("tool_use")
    )


def wire(protocol, *, corrupt=False):
    if protocol in ANTHROPIC_PROVIDERS:
        return native_wire(protocol, corrupt=corrupt)
    if protocol == "chat":
        initial = sse(
            [
                chunk({"content": "Preparing"}),
                chunk(
                    {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "call_7",
                                "function": {"name": "lookup", "arguments": FRAGMENTS[0]},
                            }
                        ]
                    }
                ),
            ]
        )
        rest = sse(
            [
                chunk({"tool_calls": [{"index": 0, "function": {"arguments": FRAGMENTS[1]}}]}),
                chunk(finish="tool_calls"),
                *([] if corrupt else ["[DONE]"]),
            ]
        )
        return initial, rest
    events = [
        {
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {**call(""), "name": "lookup", "status": "in_progress"},
        },
        *(
            {
                "type": "response.function_call_arguments.delta",
                "output_index": 0,
                "item_id": "fc_item",
                "delta": fragment,
            }
            for fragment in FRAGMENTS
        ),
        {
            "type": "response.completed",
            "response": completed(
                [{**call('{"value":8}' if corrupt else '{"value":7}'), "name": "lookup"}]
            ),
        },
    ]
    blocks = frames(events).contents.split(b"\n\n")
    return b"\n\n".join(blocks[:2]) + b"\n\n", b"\n\n".join(blocks[2:])


def expected(protocol, *, corrupt=False):
    if protocol in ANTHROPIC_PROVIDERS:
        index = 2 if protocol == "anthropic-thinking" else 1
        return [
            payload(index, call_id="call_7", name="lookup"),
            payload(index, FRAGMENTS[0]),
            payload(index, "[" if corrupt else FRAGMENTS[1]),
        ]
    if protocol == "chat":
        return [payload(0, FRAGMENTS[0], "call_7", "lookup"), payload(0, FRAGMENTS[1])]
    return [payload(0, call_id="call_7", name="lookup"), *(payload(0, text) for text in FRAGMENTS)]


@pytest.mark.parametrize("protocol", PROVIDERS)
def test_native_stream_opt_in_emits_typed_fragments_with_the_same_final_response(protocol):
    async def scenario():
        content = b"".join(wire(protocol))

        def reply(_):
            return httpx.Response(200, stream=Frames(content))

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            base = PROVIDERS[protocol]("fixture", api_key="fixture", client=client)
            default = [event async for event in base.stream(MESSAGES, [TOOL])]
            opted = [event async for event in base.stream(MESSAGES, [TOOL], tool_call_deltas=True)]
        assert default == [event for event in opted if event.kind != "tool_call_delta"]
        assert [
            event.payload for event in opted if isinstance(event, r.ModelToolCallDelta)
        ] == expected(protocol)
        assert opted[-1].response.tool_calls == (r.ToolCall("lookup", {"value": 7}, "call_7"),)
        if protocol == "anthropic-thinking":
            (thought, _, _) = opted[-1].response.continuation.data["content"]
            assert thought == {"type": "thinking", "thinking": THOUGHT, "signature": SIGNATURE}
            assert SIGNATURE not in repr(opted[:-1]) and THOUGHT not in repr(opted[:-1])

    asyncio.run(scenario())


@pytest.mark.parametrize("initial", [{}, {"value": 7}])
def test_anthropic_tool_without_json_delta_displays_one_complete_argument_object(initial):
    async def scenario():
        body = native_sse(
            [
                NATIVE_START,
                *native_block(0, {**NATIVE_TOOL, "input": initial}),
                *native_end("tool_use"),
            ]
        )
        client_transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=Frames(body)))
        async with httpx.AsyncClient(transport=client_transport) as client:
            provider = r.AnthropicProvider("fixture", api_key="fixture", client=client)
            events = [
                event async for event in provider.stream(MESSAGES, [TOOL], tool_call_deltas=True)
            ]
        assert "".join(event.call_id for event in events[:-1]) == "call_7"
        assert "".join(event.name for event in events[:-1]) == "lookup"
        assert json.loads("".join(event.arguments for event in events[:-1])) == initial
        assert events[-1].response.tool_calls == (r.ToolCall("lookup", initial, "call_7"),)

    asyncio.run(scenario())


def test_policy_retains_default_identity_and_refuses_ungranted_tool_fragments():
    default = r.StreamUpdatePolicy()
    selected = r.StreamUpdatePolicy(include_tool_arguments=True)
    assert default.identity == {
        "version": 1,
        "max_deltas": 64,
        "max_bytes": 65536,
        "max_payload_bytes": 4096,
        "publish_timeout": 0.25,
    }
    assert r.StreamUpdatePolicy.from_identity(default.identity) == default
    assert r.StreamUpdatePolicy.from_identity(selected.identity) == selected
    value = {
        "version": 1,
        "action_id": "m",
        "attempt_id": "m:1",
        "sequence": 1,
        "operation": "model",
        "kind": "model_tool_call_delta",
        "payload": payload(0, "7}"),
    }
    with pytest.raises(ValidationError):
        update_value(value, default)
    assert update_value(value, selected) == value
    with pytest.raises(ValidationError):
        update_value({**value, "payload": payload(True, "7}")}, selected)
    with pytest.raises(ValidationError):
        r.StreamUpdatePolicy(include_tool_arguments="true")


def test_existing_profile_selects_argument_streaming(tmp_path):
    profile = r.RuntimeProfile(
        "model-stream",
        "1",
        {},
        {"stream_updates": {"adapter": "bounded", "config": {"include_tool_arguments": True}}},
    )
    with r.RuntimeBuilder().build(profile, tmp_path / "stream.sqlite") as engine:
        assert engine.stream_updates == r.StreamUpdatePolicy(include_tool_arguments=True)


@pytest.mark.parametrize("protocol", PROVIDERS)
def test_argument_fragments_share_the_budget_and_leave_the_final_model_response_intact(protocol):
    async def scenario():
        observed = []

        async def publish(record):
            observed.append(record)

        def reply(_):
            return httpx.Response(200, stream=Frames(b"".join(wire(protocol))))

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            base = PROVIDERS[protocol]("fixture", api_key="fixture", client=client)
            wrapper = r.StreamedModelProvider(base)
            old = r.StreamUpdatePolicy()
            with attempt_scope(old.identity, "model", "m", "m:1", publish):
                before = await wrapper.complete(MESSAGES, [TOOL])
            assert all(row["kind"] == "model_delta" for row in observed)
            observed.clear()
            limited = r.StreamUpdatePolicy(max_deltas=2, include_tool_arguments=True)
            with attempt_scope(limited.identity, "model", "m", "m:2", publish):
                after = await wrapper.complete(MESSAGES, [TOOL])
            assert before == after
            assert len(observed) == 3
            assert observed[-1]["kind"] == "gap" and observed[-1]["payload"] == {
                "reason": "capacity"
            }
            kind = "model_tool_call_delta" if protocol == "responses" else "model_delta"
            assert [row["kind"] for row in observed] == [kind, "model_tool_call_delta", "gap"]

    asyncio.run(scenario())


@pytest.mark.parametrize("protocol", PROVIDERS)
@pytest.mark.parametrize("backend", ["local", "temporal"])
def test_live_tool_arguments_reconnect_and_approval_are_independent(tmp_path, protocol, backend):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires Temporal Service")
    queue = "tool-call-stream-" + uuid.uuid4().hex

    @asynccontextmanager
    async def host(provider, tools, policy):
        thinking = protocol == "anthropic-thinking"
        continuation = (
            {"model_continuation": True, "model_history": r.CompleteModelHistory()}
            if thinking
            else {}
        )
        if backend == "local":
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "run.sqlite"),
                tools=tools,
                providers={"default": provider},
                stream_updates=policy,
                **continuation,
            )
            async with r.Runtime(engine, owned=True) as runtime:
                yield runtime, None
            return
        from temporalio.client import Client

        temporal = await Client.connect(address)
        worker = r.TemporalRuntime(
            tools=tools, providers={"default": provider}, stream_updates=policy, **continuation
        )
        engine = r.TemporalEngine(
            temporal,
            task_queue=queue,
            scope=r.Scope("stream", queue),
            release=worker.orchestration_release,
        )
        try:
            async with r.build_temporal_worker(temporal, task_queue=queue, runtime=worker):
                async with r.Runtime.from_temporal(engine) as runtime:
                    yield runtime, temporal
        finally:
            await engine.aclose()

    async def scenario():
        effects, calls = [], []
        reached, release = asyncio.Event(), asyncio.Event()
        prefix, rest = wire(protocol)
        tools = r.ToolRegistry()

        @tools.tool(effect="read_only", requires_approval=True)
        def lookup(value: int) -> int:
            """Look up the selected item."""
            effects.append(value)
            return value

        class Paused(Frames):
            async def __aiter__(self):
                yield prefix
                reached.set()
                await release.wait()
                yield rest

        def reply(request):
            calls.append(request)
            if len(calls) == 1:
                stream = Paused(b"")
            elif protocol in ANTHROPIC_PROVIDERS:
                stream = Frames(native_final())
            elif protocol == "chat":
                stream = Frames(sse([chunk({"content": "done"}), chunk(finish="stop"), "[DONE]"]))
            else:
                stream = frames(
                    [{"type": "response.completed", "response": completed([message("done")])}]
                )
            return httpx.Response(200, stream=stream)

        async def collect(run, after=0):
            async with aclosing(run.stream_updates(after=after, follow=False)) as updates:
                observed = [event async for event in updates]
                return observed, updates.cursor

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            base = PROVIDERS[protocol]("fixture", api_key="fixture", client=client)
            provider = r.StreamedModelProvider(base)
            policy = r.StreamUpdatePolicy(include_tool_arguments=True)
            async with host(provider, tools, policy) as (runtime, _):
                run = await runtime.create_agent(
                    r.AgentSpec("agent", "Lookup", ("lookup",))
                ).submit("Check item 7", command_id="submit")
                ref = run.ref
                try:
                    await asyncio.wait_for(reached.wait(), 12)
                    before, cursor = await collect(run)
                    progress = [event for event in before if event.kind == "model_tool_call_delta"]
                    assert progress and progress[-1].data["arguments"] == FRAGMENTS[0]
                    assert all(not event.authoritative for event in progress)
                    if protocol == "chat":
                        assert [e.kind for e in before if not e.authoritative][:2] == [
                            "model_delta",
                            "model_tool_call_delta",
                        ]
                    async with aclosing(run.stream_updates(after=cursor)) as following:
                        reader = asyncio.create_task(anext(following))
                        await asyncio.sleep(0.02)
                        reader.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await reader
                    assert (await run.status()).state == "running" and effects == []
                finally:
                    release.set()
                paused = (await run.wait(wait_timeout=12)).snapshot
                assert paused.state == "waiting_approval" and len(calls) == 1 and effects == []
                (approval,) = await run.pending()

            async with host(provider, tools, policy) as (runtime, temporal):
                run = await runtime.aattach(ref)
                assert await run.pending() == [approval]
                after, _ = await collect(run, cursor)
                all_events = before + after
                assert [event.envelope.event for event in all_events] == await run.events()
                fragments = [event for event in all_events if event.kind == "model_tool_call_delta"]
                assert [event.data for event in fragments] == expected(protocol)
                assert len({(event.action_id, event.attempt_id) for event in fragments}) == 1
                receipt = await run.approve(
                    approval["action_id"], approval["digest"], command_id="approve"
                )
                assert receipt == await run.approve(
                    approval["action_id"], approval["digest"], command_id="approve"
                )
                assert (
                    await run.wait(wait_timeout=12, terminal_only=True)
                ).snapshot.result == "done"
                assert effects == [7] and len(calls) == 2
                if protocol == "anthropic-thinking":
                    original_messages = json.loads(calls[-1].content)["messages"]
                    assistant = next(m for m in original_messages if m["role"] == "assistant")
                    assert assistant["content"][0]["signature"] == SIGNATURE
                    assert assistant["content"][-1]["input"] == {"value": 7}
                    assert SIGNATURE not in repr(fragments) and THOUGHT not in repr(fragments)
                if temporal is not None:
                    history = await temporal.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / f"{protocol}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=temporal.namespace)

    asyncio.run(scenario())


@pytest.mark.parametrize("protocol", PROVIDERS)
def test_corrupt_complete_frame_can_be_observed_but_never_adopted(tmp_path, protocol):
    async def scenario():
        content = b"".join(wire(protocol, corrupt=True))

        def reply(_):
            return httpx.Response(200, stream=Frames(content))

        tools = r.ToolRegistry()

        @tools.tool(effect="read_only")
        def lookup(value: int) -> int:
            """Read the fixture."""
            pytest.fail("Incomplete or conflicting proposals never execute")

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "bad.sqlite"),
                providers={
                    "default": r.StreamedModelProvider(
                        PROVIDERS[protocol]("fixture", api_key="fixture", client=client)
                    )
                },
                tools=tools,
                stream_updates=r.StreamUpdatePolicy(include_tool_arguments=True),
                model_continuation=protocol == "anthropic-thinking",
            )
            async with r.Runtime(engine, owned=True) as runtime:
                run = await runtime.create_agent(r.AgentSpec("a", "Lookup", ("lookup",))).submit(
                    "q", command_id="invalid"
                )
                snapshot = (await run.wait(wait_timeout=5)).snapshot
                assert snapshot.state == "waiting_reconciliation"
                assert len(snapshot.actions) == 1 and snapshot.actions[0]["kind"] == "model"
                assert not await run.pending()
                async with aclosing(run.stream_updates(follow=False)) as updates:
                    deltas = [e async for e in updates if e.kind == "model_tool_call_delta"]
                assert [e.data for e in deltas] == expected(protocol, corrupt=True)
                assert not any(e.authoritative for e in deltas)

    asyncio.run(scenario())
