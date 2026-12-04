"""Team selection sees text and only declared members receive root images."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, IdempotencyConflict, ValidationError
from relf_agent.temporal_state import validate_request
from relf_agent.types import canonical, submission_request

from .test_graph_shared_state import fixture, pause
from .test_vision_inputs import DATA, TEXT, image, specification, vision


class Inspector:
    identity = {"kind": "team-inspection-model", "version": "1"}
    capabilities = r.ModelCapabilities(images=True)

    def __init__(self, calls, *, parallel):
        self.calls, self.parallel = calls, parallel

    async def complete(self, messages, tools):
        expected = TEXT if self.parallel else canonical({"task": TEXT, "results": {}})
        assert messages[1] == {
            "role": "user",
            "content": [{"type": "text", "text": expected}, image().to_dict()],
        }
        self.calls.append(messages)
        if not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=(r.ToolCall("confirm", {}, "approve-image"),))
        return r.ModelResponse("inspected")


class TextAgent:
    capabilities = r.ModelCapabilities(images=False)

    def __init__(self, name, calls, *, parallel):
        self.identity = {"kind": "team-text-model", "name": name, "version": "1"}
        self.calls, self.parallel = calls, parallel

    async def complete(self, messages, tools):
        expected = (
            TEXT
            if self.identity["name"] == "observer"
            else {
                "task": TEXT,
                "results": {
                    "inspect": "inspected",
                    **({"observe": "observed"} if self.parallel else {}),
                },
            }
        )
        content = messages[1]["content"]
        assert not any(isinstance(message["content"], list) for message in messages)
        assert (content if isinstance(expected, str) else json.loads(content)) == expected
        self.calls.append(messages)
        return r.ModelResponse("observed" if self.identity["name"] == "observer" else "verified")


def team(*, selected=True, parallel=True):
    observer = r.AgentSpec("observer", "Observe the task", provider="observer")
    members = {
        "inspect": specification(),
        "observe": observer,
        "report": r.AgentSpec("report", "Report the findings", provider="reporter"),
    }
    if not parallel:
        # Sequential supplies previous member results as part of the native prompt.
        del members["observe"]
    return r.TeamSpec(
        "image-reviewers",
        members,
        **({"image_members": ("inspect",)} if selected else {}),
        strategy="supervisor" if parallel else "sequential",
        strategy_config={"supervisor": "report"} if parallel else None,
        max_concurrency=2 if parallel else 1,
    )


def test_team_image_members_are_explicit_direct_agents():
    data = team().to_dict()
    assert data["image_members"] == ["inspect"]
    assert r.TeamSpec.from_dict(data).to_dict() == data
    assert "image_members" not in team(selected=False).to_dict()
    assert submission_request(team(), "text")["input"] == "text"
    with pytest.raises(ValidationError, match="image_members"):
        submission_request(team(selected=False), vision())
    with pytest.raises(ValidationError, match="Session"):
        submission_request(team(), vision(), session_id="session")
    for invalid in ("inspect", ["wrong"], ["inspect", "inspect"], [{}]):
        with pytest.raises(ValidationError, match="image_members"):
            r.TeamSpec("invalid", {"inspect": specification()}, image_members=invalid)
    with pytest.raises(ValidationError, match="image_members"):
        r.TeamSpec("invalid", {"nested": team()}, image_members=["nested"])


def test_temporal_team_image_release_is_separate_from_graph():
    _, tools = fixture([], [])
    kw = {"providers": {"default": Inspector([], parallel=True)}, "tools": tools}
    old = r.TemporalRuntime(**kw, enable_vision_graphs=True)
    selected = r.TemporalRuntime(**kw, enable_vision_teams=True)
    request = submission_request(
        r.TeamSpec("image", {"inspect": specification()}, image_members=["inspect"]), vision()
    )
    assert "team_vision_protocol" not in old.orchestration_release
    assert "graph_vision_protocol" not in selected.orchestration_release
    assert selected.orchestration_release["team_vision_protocol"] == 1
    with pytest.raises(DefinitionMismatch):
        old.validate_release(selected.orchestration_release)
    with pytest.raises(ValidationError, match="release"):
        validate_request(request, old.orchestration_release)
    validate_request(request, selected.orchestration_release)
    profile = {"default": {"adapter": "offline-echo"}}
    a = r.TemporalProfile("profile", "1", profile)
    b = r.TemporalProfile("profile", "1", profile, execution={"enable_vision_teams": False})
    assert a.to_dict() == b.to_dict()

    async def build():
        enabled = r.TemporalProfile(
            "profile", "2", profile, execution={"enable_vision_teams": True}
        )
        assembly = await r.TemporalRuntimeBuilder().abuild(enabled)
        try:
            assert assembly.release["team_vision_protocol"] == 1
        finally:
            await assembly.aclose()

    asyncio.run(build())


@pytest.mark.parametrize(
    ("backend", "parallel"),
    [("local", False), ("local", True), ("temporal", False), ("temporal", True)],
)
def test_team_recovers_original_image_and_approval(backend, parallel, tmp_path):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires actual Temporal")
    images, observations, reports, effects = [], [], [], []
    _, tools = fixture([], effects)
    supervisor = TextAgent("reporter", reports, parallel=parallel)
    providers = {
        "default": Inspector(images, parallel=parallel),
        "observer": TextAgent("observer", observations, parallel=parallel),
        "reporter": supervisor,
    }
    expected_observations = int(parallel)
    spec = team(parallel=parallel)

    @asynccontextmanager
    async def local():
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "vision.sqlite"), providers=providers, tools=tools
        )
        async with r.Runtime(engine, owned=True) as host:
            yield host

    async def scenario(open_host, client=None):
        async with open_host() as host:
            run = await host.create_agent(spec).submit(vision(), command_id="inspect")
            item = await pause(run, 20)
            ref, original_receipt = run.ref, run.receipt
            assert len(images) == 1 and not effects and not reports
        async with open_host() as host:
            resumed = await host.aattach(ref)
            assert await resumed.pending() == [item]
            app = host.create_agent(spec)
            assert (await app.submit(vision(), command_id="inspect")).receipt == original_receipt
            changed = r.VisionInput(
                TEXT, [r.ImagePart.from_bytes(DATA + b"x", mime_type="image/png")]
            )
            with pytest.raises(IdempotencyConflict):
                await app.submit(changed, command_id="inspect")
            owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
            receipt = await owner.approve(item["action_id"], item["digest"], command_id="approve")
            assert receipt == await owner.approve(
                item["action_id"], item["digest"], command_id="approve"
            )
            result = (await resumed.wait(wait_timeout=20, terminal_only=True)).snapshot
            assert (result.state, result.result) == ("succeeded", "verified"), result
            assert (len(images), len(observations), len(reports), len(effects)) == (
                2,
                expected_observations,
                1,
                1,
            )
            info = await resumed.diagnostics()
            assert info.manifest["team_vision_protocol"] == 1
            assert image().data not in str(await resumed.events())
            assert image().data not in str(info.workflow)
            if client is not None:
                workflows = {
                    "parent": ref.run_id,
                    **{c["member"]: c["run_id"] for c in info.workflow["children"]},
                }
                for name, run_id in workflows.items():
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"team-{name}.json").write_text(history.to_json(), encoding="utf-8")
                    await r.replay_temporal_history(history, namespace=client.namespace)

    async def run():
        if backend == "local":
            await scenario(local)
            return
        from temporalio.client import Client

        client = await Client.connect(address)
        queue = "image-team-" + uuid.uuid4().hex
        runtime = r.TemporalRuntime(providers=providers, tools=tools, enable_vision_teams=True)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("image-team", queue),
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
