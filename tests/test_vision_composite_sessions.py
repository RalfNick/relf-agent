"""Image Turns reuse the original composite member and Session coordinator."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, IdempotencyConflict, ValidationError
from relf_agent.temporal_session_state import TemporalSessionState
from relf_agent.types import submission_request

from .test_a2a_vision import TEMPORAL_FLAGS, definition
from .test_graph_shared_state import fixture, pause
from .test_temporal_sessions import session
from .test_vision_inputs import TEXT, image, vision
from .test_vision_session_turn import FOLLOWUP, altered_image

ENABLE = {"enable_vision_session_workflows": True}


class Inspector:
    identity = {"kind": "composite-session-vision-fixture", "version": "1"}
    capabilities = r.ModelCapabilities(images=True)

    def __init__(self, visits, shape):
        self.visits, self.shape = visits, shape

    async def complete(self, messages, tools):
        content = messages[1]["content"]
        if isinstance(content, str):
            if self.shape == "team":
                content = json.loads(content)["task"]
            assert content == FOLLOWUP and image().data not in str(messages)
            self.visits.append("followup")
            return r.ModelResponse("followup")
        prompt, received = content
        assert received == image().to_dict()
        if self.shape == "team":
            assert json.loads(prompt["text"]) == {"task": TEXT, "results": {}}
        else:
            assert prompt["text"] == TEXT
        self.visits.append("image")
        if not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=(r.ToolCall("confirm", {}, "confirm-image"),))
        return r.ModelResponse("inspected")


class Reporter:
    identity = {"kind": "composite-session-vision-report-fixture", "version": "1"}

    def __init__(self, visits, shape):
        self.visits, self.shape = visits, shape

    async def complete(self, messages, tools):
        assert not tools and image().data not in str(messages)
        content = messages[1]["content"]
        if self.shape == "team":
            content = json.loads(content)["results"]["inspect"]
        assert content in {"inspected", "followup"}
        self.visits.append(content)
        return r.ModelResponse(content)


def test_temporal_composite_image_turn_needs_enabled_release_before_admission():
    original, _ = session()
    spec = definition("sequence")
    cmd = {
        "kind": "submit_vision",
        "scope": original.scope,
        "command_id": "image",
        "budget": 32,
        "input": TEXT,
        "vision_images": [image().to_dict()],
    }
    options = {
        "providers": {"default": Inspector([], "sequence"), "reporter": Reporter([], "sequence")},
        "tools": fixture([], [])[1],
        "enable_sessions": True,
    }
    old = r.TemporalRuntime(**options, enable_vision_workflows=True)
    candidate = r.TemporalRuntime(**options, enable_vision_workflows=True, **ENABLE)
    with pytest.raises(DefinitionMismatch):
        old.validate_release(candidate.orchestration_release)
    for release in (old.orchestration_release, candidate.orchestration_release):
        state = TemporalSessionState(
            {
                **original.binding,
                "manifest": release,
                "request": submission_request(spec, None),
                "session_id": original.key.session_id,
                "session_namespace": original.key.namespace,
                "namespace_id": original.namespace_id,
                "scope": original.scope,
                "command_id": "open",
            }
        )
        request = {**cmd, "session_ref": state.ref.to_dict()}
        if release == old.orchestration_release:
            with pytest.raises(ValidationError, match="release"):
                state.command(request)
            assert state.active is None and not state.records
        else:
            assert state.command(request)["apply_state"] == "applied"
            assert state.active["request"]["vision_images"] == [image().to_dict()]


@pytest.mark.parametrize(
    ("backend", "shape"),
    [
        ("local", "sequence"),
        ("local", "graph"),
        ("local", "team"),
        ("local", "dynamic"),
        ("temporal", "sequence"),
        ("temporal", "graph"),
        ("temporal", "team"),
        ("temporal", "dynamic"),
        ("temporal-tree", "graph"),
        ("temporal-tree", "team"),
        ("temporal-tree", "dynamic"),
    ],
)
def test_composite_image_turn_reconnects_and_followup_has_no_image(backend, shape, tmp_path):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend.startswith("temporal") and not address:
        pytest.skip("requires actual Temporal")
    visits, reports, effects = [], [], []
    providers = {"default": Inspector(visits, shape), "reporter": Reporter(reports, shape)}
    _, tools = fixture([], effects)

    @asynccontextmanager
    async def local():
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"), providers=providers, tools=tools
        )
        async with r.Runtime(engine, owned=True) as runtime:
            yield runtime

    async def scenario(host, client=None):
        async with host() as runtime:
            entry = await runtime.open_session(definition(shape), "photos", command_id="open")
            first = await entry.submit(vision(), command_id="image")
            pending = await pause(first, 20)
            ref = entry.ref
            assert first.turn.turn_seq == 1 and visits == ["image"] and not reports and not effects
            with pytest.raises(r.SessionBusy):
                await entry.submit(FOLLOWUP, command_id="too-early")
        async with host() as runtime:
            entry = (
                runtime.attach_session(ref)
                if client is None
                else await runtime.aattach_session(ref)
            )
            turn = await entry.submit(vision(), command_id="image")
            assert (turn.ref, turn.receipt, turn.turn) == (first.ref, first.receipt, first.turn)
            assert await turn.pending() == [pending]
            with pytest.raises(IdempotencyConflict):
                await entry.submit(altered_image(), command_id="image")
            owner = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
            args = pending["action_id"], pending["digest"]
            receipt = await owner.approve(*args, command_id="approved")
            assert receipt == await owner.approve(*args, command_id="approved")
            result = (await turn.wait(wait_timeout=20, terminal_only=True)).snapshot
            assert (result.state, result.result) == ("succeeded", "inspected"), result
            async with asyncio.timeout(15):
                while (await entry.status()).busy:  # noqa: ASYNC110 -- original Session is observed by polling
                    await asyncio.sleep(0.03)
            followup = await entry.submit(FOLLOWUP, command_id="followup")
            result = (await followup.wait(wait_timeout=20, terminal_only=True)).snapshot
            assert (result.state, result.result) == ("succeeded", "followup"), result
            assert [item.turn_seq for item in await entry.turns()] == [1, 2]
            assert (visits, reports, len(effects)) == (
                ["image", "image", "followup"],
                ["inspected", "followup"],
                1,
            )
            assert image().data not in str(await turn.events())
            if client is not None and (backend, shape) in {
                ("temporal", "sequence"),
                ("temporal-tree", "team"),
            }:
                ids = {
                    "session": "ralf-temporal-session-" + ref.key.key_id,
                    "image": turn.ref.run_id,
                    "followup": followup.ref.run_id,
                }
                if owner.ref.run_id != turn.ref.run_id:
                    ids["owner"] = owner.ref.run_id
                for name, run_id in ids.items():
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json(), encoding="utf-8")
                    await r.replay_temporal_history(history, namespace=client.namespace)

    async def run():
        if backend == "local":
            await scenario(local)
            return
        from temporalio.client import Client

        client = await Client.connect(address)
        queue = "vision-composite-session-" + uuid.uuid4().hex
        data = None
        options = {}
        if backend == "temporal-tree":
            from relf_agent.temporal_session_topology import CompositeSessionTopology

            data = r.SQLiteMemory(tmp_path / "data.sqlite")
            options = {
                "session_store": r.SessionBindingResource(
                    data, namespaces=("chat",), default_namespace="chat"
                ),
                "session_topology": CompositeSessionTopology(),
                "session_writes": True,
            }
        execution = r.TemporalRuntime(
            providers=providers,
            tools=tools,
            enable_sessions=True,
            **TEMPORAL_FLAGS[shape],
            **ENABLE,
            **options,
        )
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("vision-composite-session", queue),
            release=execution.orchestration_release,
            activity_timeout=3,
        )

        @asynccontextmanager
        async def temporal():
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as runtime:
                    yield runtime

        try:
            await scenario(temporal, client)
        finally:
            await execution.close_session_execution(wait_timeout=3)
            await engine.aclose()
            if data is not None:
                data.store.close()

    asyncio.run(asyncio.wait_for(run(), 105))
