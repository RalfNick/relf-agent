"""Image input is pinned in the original Session Turn and excluded from text history."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError

from .test_graph_shared_state import fixture, pause
from .test_temporal_sessions import session
from .test_vision_inputs import DATA, TEXT, image, specification, vision

FOLLOWUP = "Repeat the verified finding."


class Provider:
    identity = {"kind": "vision-session-test", "version": "1"}
    capabilities = r.ModelCapabilities(images=True)

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        self.calls.append(messages)
        if messages[1]["content"] == FOLLOWUP:
            prompt = json.dumps(messages, ensure_ascii=False)
            assert TEXT in prompt and "inspected" in prompt and image().data not in prompt
            return r.ModelResponse("followup")
        assert messages[1] == {"role": "user", "content": vision().message_content()}
        if not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=(r.ToolCall("confirm", {}, "confirm-image"),))
        return r.ModelResponse("inspected")


def altered_image():
    return r.VisionInput(TEXT, [r.ImagePart.from_bytes(DATA + b"different", mime_type="image/png")])


def test_temporal_session_command_pins_image_in_original_turn_identity():
    state, _ = session()
    command = {
        "kind": "submit_vision",
        "scope": state.scope,
        "command_id": "image",
        "session_ref": state.ref.to_dict(),
        "budget": 12,
        "input": TEXT,
        "vision_images": [image().to_dict()],
    }
    receipt = state.command(command)
    assert receipt["kind"] == "session_submit"
    assert state.active["request"]["input"] == TEXT
    assert state.active["request"]["vision_images"] == [image().to_dict()]
    assert state.active["request"]["session_history"] == []
    assert receipt["outcome"]["turn"]["input_digest"] == r.types.digest(
        {"input": TEXT, "vision_images": [image().to_dict()]}
    )
    assert state.command(command) == receipt
    with pytest.raises(IdempotencyConflict):
        state.command({**command, "vision_images": [altered_image().images[0].to_dict()]})
    assert len(state.records) == 1


@pytest.mark.parametrize("backend", ["local", "temporal"])
def test_vision_turn_reopens_for_approval_and_followup(backend, tmp_path):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires an actual Temporal server")
    effects, calls = [], []
    _, tools = fixture([], effects)
    definition = specification()

    @asynccontextmanager
    async def host():
        if backend == "local":
            local = r.LocalEngine(
                r.SQLiteStore(tmp_path / "vision.sqlite"),
                providers={"default": Provider(calls)},
                tools=tools,
            )
            async with r.Runtime(local, owned=True) as runtime:
                yield runtime
        else:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(raw) as runtime:
                    yield runtime

    async def verify():
        async with host() as runtime:
            session = await runtime.open_session(definition, "vision", command_id="open")
            first = await session.submit(vision(), command_id="image")
            pending = await pause(first, 20)
            session_ref = session.ref
            assert first.turn.turn_seq == 1 and not effects and len(calls) == 1
            same = await session.submit(vision(), command_id="image")
            assert (same.ref, same.turn, same.receipt) == (first.ref, first.turn, first.receipt)
        async with host() as runtime:
            session = (
                runtime.attach_session(session_ref)
                if backend == "local"
                else await runtime.aattach_session(session_ref)
            )
            same = await session.submit(vision(), command_id="image")
            assert same.receipt == first.receipt
            with pytest.raises(IdempotencyConflict):
                await session.submit(altered_image(), command_id="image")
            assert await same.pending() == [pending]
            approved = await same.approve(
                pending["action_id"], pending["digest"], command_id="approve-image"
            )
            assert approved == await same.approve(
                pending["action_id"], pending["digest"], command_id="approve-image"
            )
            done = (await same.wait(wait_timeout=20, terminal_only=True)).snapshot
            assert (done.state, done.result) == ("succeeded", "inspected"), done
            async with asyncio.timeout(15):
                while (await session.status()).busy:  # noqa: ASYNC110 -- poll original Session authority
                    await asyncio.sleep(0.03)
            followup = await session.submit(FOLLOWUP, command_id="followup")
            done = (await followup.wait(wait_timeout=20, terminal_only=True)).snapshot
            assert (done.state, done.result) == ("succeeded", "followup"), done
            assert [turn.turn_seq for turn in await session.turns()] == [1, 2]
            assert len(calls) == 3 and len(effects) == 1
            if backend == "temporal":
                for name, workflow_id in (
                    ("first", same.ref.run_id),
                    ("followup", followup.ref.run_id),
                    ("session", "ralf-temporal-session-" + session_ref.key.key_id),
                ):
                    history = await client.get_workflow_handle(workflow_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)

    async def run():
        nonlocal client, execution, queue, raw
        if backend == "local":
            await verify()
            return
        from temporalio.client import Client

        client = await Client.connect(address)
        queue = "vision-turn-" + uuid.uuid4().hex
        execution = r.TemporalRuntime(
            providers={"default": Provider(calls)}, tools=tools, enable_sessions=True
        )
        raw = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("vision-turn", queue),
            activity_timeout=10,
        )
        try:
            await verify()
        finally:
            await raw.aclose()

    client = execution = queue = raw = None
    asyncio.run(asyncio.wait_for(run(), 100))


def test_invalid_image_turn_cannot_claim_a_composite_locally(tmp_path):
    async def run():
        raw = r.LocalEngine(
            r.SQLiteStore(tmp_path / "vision.sqlite"),
            providers={"default": Provider([])},
            tools=r.ToolRegistry(),
        )
        async with r.Runtime(raw, owned=True) as runtime:
            session = await runtime.open_session(
                r.GraphWorkflowSpec(
                    "graph", [r.GraphNode("inner", r.AgentSpec("inner", "Answer"))]
                ),
                "vision",
                command_id="open",
            )
            with pytest.raises(ValidationError, match="include_images"):
                await session.submit(vision(), command_id="invalid")
            assert not (await session.status()).busy and await session.turns() == []

    asyncio.run(run())
