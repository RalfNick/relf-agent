"""Image inspection and text reporting share the original sequential Run."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, IdempotencyConflict, ValidationError
from relf_agent.temporal_state import validate_request
from relf_agent.types import submission_request

from .test_graph_shared_state import fixture, pause
from .test_vision_inputs import DATA, VisionProvider, image, specification, vision


class Reporter:
    identity = {"kind": "workflow-text-reporter", "version": "1"}
    capabilities = r.ModelCapabilities(images=False)

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        self.calls.append(messages)
        assert messages[1] == {"role": "user", "content": "inspected"}
        assert not any(isinstance(message["content"], list) for message in messages)
        return r.ModelResponse({"status": "verified"})


def workflow():
    return r.WorkflowSpec(
        "image-review",
        (specification(), r.AgentSpec("report", "Report the finding.", provider="reporter")),
    )


def temporal_runtime(images, reports, tools, *, enabled=False):
    return r.TemporalRuntime(
        providers={"default": VisionProvider(images), "reporter": Reporter(reports)},
        tools=tools,
        enable_vision_workflows=enabled,
    )


def test_only_selected_temporal_release_accepts_an_image_sequence():
    _, tools = fixture([], [])
    request = submission_request(workflow(), vision())
    assert request["vision_images"] == [image().to_dict()]
    legacy = temporal_runtime([], [], tools)
    enabled = temporal_runtime([], [], tools, enabled=True)
    assert "workflow_vision_protocol" not in legacy.orchestration_release
    assert enabled.orchestration_release["workflow_vision_protocol"] == 1
    with pytest.raises(DefinitionMismatch):
        legacy.validate_release(enabled.orchestration_release)
    with pytest.raises(ValidationError, match="release"):
        validate_request(request, legacy.orchestration_release)
    validate_request(request, enabled.orchestration_release)
    validate_request(submission_request(workflow(), "text"), legacy.orchestration_release)
    with pytest.raises(ValidationError, match="Session"):
        submission_request(workflow(), vision(), session_id="session")


def test_temporal_profile_selects_image_workflow_without_altering_default_identity(tmp_path):
    async def run():
        spec = {"default": {"adapter": "offline-echo"}}
        legacy = r.TemporalProfile("profile", "1", spec)
        explicit_false = r.TemporalProfile(
            "profile", "1", spec, execution={"enable_vision_workflows": False}
        )
        assert legacy.to_dict() == explicit_false.to_dict()
        selected = r.TemporalProfile(
            "profile", "2", spec, execution={"enable_vision_workflows": True}
        )
        path = tmp_path / "workflow.toml"
        path.write_text(
            """kind = "temporal-profiles"
schema_version = 1
[default]
name = "profile"
version = "2"
[[profiles]]
name = "profile"
version = "2"
[profiles.providers.default]
adapter = "offline-echo"
[profiles.execution]
enable_vision_workflows = true
""",
            encoding="utf-8",
        )
        loaded = r.TemporalProfileCatalog.from_file(path).default_profile
        assert loaded.to_dict() == selected.to_dict()
        assembly = await r.TemporalRuntimeBuilder().abuild(loaded)
        try:
            assert assembly.release["workflow_vision_protocol"] == 1
        finally:
            await assembly.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["local", "temporal"])
def test_sequence_recovers_original_approval_and_keeps_image_in_first_step(backend, tmp_path):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires actual Temporal")
    images, reports, effects = [], [], []
    _, tools = fixture([], effects)
    spec = workflow()

    @asynccontextmanager
    async def local():
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "vision.sqlite"),
            providers={"default": VisionProvider(images), "reporter": Reporter(reports)},
            tools=tools,
        )
        async with r.Runtime(engine, owned=True) as host:
            yield host

    async def scenario(open_host, client=None):
        async with open_host() as host:
            app = host.create_agent(spec)
            run = await app.submit(vision(), command_id="inspect")
            first_receipt = run.receipt
            item = await pause(run, 20)
            ref = run.ref
            assert len(images) == 1 and not effects and not reports
        async with open_host() as host:
            resumed = await host.aattach(ref)
            assert await resumed.pending() == [item]
            assert (
                await host.create_agent(spec).submit(vision(), command_id="inspect")
            ).receipt == first_receipt
            changed = r.VisionInput(
                vision().text,
                [
                    r.ImagePart.from_bytes(DATA + b"changed", mime_type="image/png"),
                ],
            )
            with pytest.raises(IdempotencyConflict):
                await host.create_agent(spec).submit(changed, command_id="inspect")
            accepted = await resumed.approve(
                item["action_id"], item["digest"], command_id="approve"
            )
            assert accepted == await resumed.approve(
                item["action_id"], item["digest"], command_id="approve"
            )
            result = (await resumed.wait(wait_timeout=20, terminal_only=True)).snapshot
            assert (result.state, result.result) == ("succeeded", {"status": "verified"}), result
            assert len(images) == 2 and len(effects) == 1 and len(reports) == 1
            assert (await resumed.diagnostics()).manifest["workflow_vision_protocol"] == 1
            assert image().data not in str(await resumed.events())
            if client is not None:
                history = await client.get_workflow_handle(ref.run_id).fetch_history()
                (tmp_path / "image-workflow.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=client.namespace)

    async def run():
        if backend == "local":
            await scenario(local)
            return
        from temporalio.client import Client

        client = await Client.connect(address)
        queue = "image-workflow-" + uuid.uuid4().hex
        runtime = temporal_runtime(images, reports, tools, enabled=True)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("image-workflow", queue),
            release=runtime.orchestration_release,
        )

        @asynccontextmanager
        async def temporal():
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    yield host

        try:
            await scenario(temporal, client)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 85))
