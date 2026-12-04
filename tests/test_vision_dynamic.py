"""Dynamic planning and replanning keep image access on the declared worker alias."""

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

REVIEW = {"stage": "inspect", "request": TEXT}


def plan(mode, revision, *, inspection_member="inspect", output_schema=None):
    if mode == "flat":
        if revision == 0:
            return r.PlanProposal([r.PlanStep("skim", "text", "skim")])
        return r.PlanProposal(
            [
                r.PlanStep("review", inspection_member, REVIEW),
                r.PlanStep("report", "text", "report"),
            ]
        )
    if revision == 0:
        return r.DAGProposal([r.DAGNode("skim", "text", input=r.Literal("skim"))])
    return r.DAGProposal(
        [
            r.DAGNode("review", inspection_member, input=r.Literal(REVIEW)),
            r.DAGNode(
                "report",
                "text",
                depends_on=("review",),
                input=r.ValueRef("review"),
            ),
        ],
        output=r.ValueRef("report"),
        output_schema=output_schema,
    )


class PlannerModel:
    def __init__(self, mode, requests):
        self.mode, self.requests = mode, requests
        self.identity = {"kind": "image-task-planner-fixture", "mode": mode, "version": "1"}

    async def complete(self, messages, tools):
        assert not tools
        assert image().data not in canonical(messages)
        request = json.loads(messages[1]["content"])
        assert request["task"] == TEXT
        assert "image_members" not in request and "vision_images" not in request
        revision = request["revision"]
        assert [item["result"] for item in request["results"]] == (
            [] if revision == 0 else ["skimmed"]
        )
        self.requests.append(revision)
        return r.ModelResponse(plan(self.mode, revision).to_dict())


class Inspector:
    identity = {"kind": "dynamic-image-inspector-fixture", "version": "1"}
    capabilities = r.ModelCapabilities(images=True)

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        assert messages[1] == {
            "role": "user",
            "content": [{"type": "text", "text": canonical(REVIEW)}, image().to_dict()],
        }
        self.calls.append(messages)
        if not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=(r.ToolCall("confirm", {}, "confirm"),))
        return r.ModelResponse("inspected")


class TextModel:
    identity = {"kind": "dynamic-image-task-text-fixture", "version": "1"}

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        assert not tools and image().data not in canonical(messages)
        content = messages[1]["content"]
        assert content in ("skim", "report", "inspected")
        self.calls.append(content)
        return r.ModelResponse("skimmed" if content == "skim" else "verified")


class ReplanOnce:
    identity = {"kind": "image-task-check-fixture", "version": "1"}

    def verify(self, request):
        assert request.task == TEXT and image().data not in canonical(request.to_dict())
        outputs = [item["result"] for item in request.results]
        if request.revision == 0:
            assert outputs == ["skimmed"]
            return r.Verification("replan")
        assert "inspected" in outputs and "verified" in outputs
        return r.Verification("succeeded", "verified")


def definition(mode="dag", *, selected=True):
    return r.DynamicWorkflowSpec(
        "image-review",
        {
            "inspect": specification(),
            "text": r.AgentSpec("text", "Review text only.", provider="text"),
        },
        planner="review-plan",
        verifier="review-check",
        plan_mode=mode,
        max_revisions=2,
        **({"image_members": ["inspect"]} if selected else {}),
    )


def test_dynamic_image_members_are_trusted_definition_fields():
    value = definition().to_dict()
    assert value["image_members"] == ["inspect"]
    assert r.DynamicWorkflowSpec.from_dict(value).to_dict() == value
    assert "image_members" not in definition(selected=False).to_dict()
    assert submission_request(definition(), vision())["input"] == TEXT
    assert "vision_images" not in submission_request(definition(), "text")
    with pytest.raises(ValidationError, match="image_members"):
        submission_request(definition(selected=False), vision())
    with pytest.raises(ValidationError, match="Session"):
        submission_request(definition(), vision(), session_id="session")
    for invalid in ("inspect", ["unknown"], ["inspect", "inspect"], ["@planner"]):
        with pytest.raises(ValidationError, match="image_members"):
            r.DynamicWorkflowSpec("image", {"inspect": specification()}, image_members=invalid)
    with pytest.raises(ValidationError, match="image_members"):
        r.DynamicWorkflowSpec("image", {"nested": definition()}, image_members=["nested"])
    proposal = plan("dag", 1).to_dict()
    with pytest.raises(ValidationError):
        r.DAGProposal.from_dict({**proposal, "image_members": ["text"]})


def test_dynamic_temporal_image_release_is_independent():
    _, tools = fixture([], [])
    options = {
        "providers": {
            "default": Inspector([]),
            "text": TextModel([]),
            "planner": PlannerModel("dag", []),
        },
        "tools": tools,
        "planners": {"review-plan": r.ModelDAGPlanner(provider="planner")},
        "plan_verifiers": {"review-check": ReplanOnce()},
    }
    current = r.TemporalRuntime(**options, enable_vision_dynamic_workflows=True)
    team = r.TemporalRuntime(**options, enable_vision_teams=True)
    request = submission_request(definition(), vision())
    assert current.orchestration_release["dynamic_vision_protocol"] == 1
    assert "team_vision_protocol" not in current.orchestration_release
    assert "dynamic_vision_protocol" not in team.orchestration_release
    with pytest.raises(DefinitionMismatch):
        team.validate_release(current.orchestration_release)
    with pytest.raises(ValidationError, match="release"):
        validate_request(request, team.orchestration_release)
    validate_request(request, current.orchestration_release)

    async def build():
        models = {"default": {"adapter": "offline-echo"}}
        defaults = r.TemporalProfile("profile", "1", models)
        disabled = r.TemporalProfile(
            "profile", "1", models, execution={"enable_vision_dynamic_workflows": False}
        )
        assert defaults.to_dict() == disabled.to_dict()
        enabled = r.TemporalProfile(
            "profile", "2", models, execution={"enable_vision_dynamic_workflows": True}
        )
        assembly = await r.TemporalRuntimeBuilder().abuild(enabled)
        try:
            assert assembly.release["dynamic_vision_protocol"] == 1
        finally:
            await assembly.aclose()

    asyncio.run(build())


@pytest.mark.parametrize("mode", ["flat", "dag"])
@pytest.mark.parametrize("backend", ["local", "temporal"])
def test_dynamic_replans_from_text_and_recovers_original_image_approval(backend, mode, tmp_path):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires actual Temporal")
    images, requests, texts, effects = [], [], [], []
    _, tools = fixture([], effects)
    planner = r.ModelDAGPlanner if mode == "dag" else r.ModelPlanner
    options = {
        "providers": {
            "default": Inspector(images),
            "planner": PlannerModel(mode, requests),
            "text": TextModel(texts),
        },
        "tools": tools,
        "planners": {"review-plan": planner(provider="planner")},
        "plan_verifiers": {"review-check": ReplanOnce()},
    }
    spec = definition(mode)

    @asynccontextmanager
    async def local():
        engine = r.LocalEngine(r.SQLiteStore(tmp_path / "vision.sqlite"), **options)
        async with r.Runtime(engine, owned=True) as host:
            yield host

    async def patch(host, ref, proposal, revision, command_id, *, remote):
        receipt = host.engine.patch_plan(
            ref.run_id, proposal, expected_plan_revision=revision, command_id=command_id
        )
        return await receipt if remote else receipt

    async def scenario(open_host, client=None):
        remote = client is not None
        permitted_patch = plan(mode, 1, output_schema={"type": "string"})
        async with open_host() as host:
            run = await host.create_agent(spec).submit(vision(), command_id="submit")
            pending = await pause(run, 20)
            ref, original_receipt = run.ref, run.receipt
            assert requests == [0, 1] and len(images) == 1 and texts == ["skim"] and not effects
            if mode == "dag":
                diagnostics = (await run.diagnostics()).workflow
                revision = diagnostics.get("plan_revision", diagnostics.get("revision"))
                # Temporal returns a sanitized exception for any refused patch.
                with pytest.raises(ValidationError):
                    await patch(
                        host,
                        ref,
                        plan(mode, 1, inspection_member="text"),
                        revision,
                        "redistribute",
                        remote=remote,
                    )
                patch_receipt = await patch(
                    host, ref, permitted_patch, revision, "pin-output", remote=remote
                )
                assert patch_receipt.outcome["plan_revision"] == revision + 1
        async with open_host() as host:
            run = await host.aattach(ref)
            assert await run.pending() == [pending]
            if mode == "dag":
                assert (
                    await patch(host, ref, permitted_patch, revision, "pin-output", remote=remote)
                    == patch_receipt
                )
            app = host.create_agent(spec)
            assert (await app.submit(vision(), command_id="submit")).receipt == original_receipt
            changed = r.VisionInput(
                TEXT, [r.ImagePart.from_bytes(DATA + b"x", mime_type="image/png")]
            )
            with pytest.raises(IdempotencyConflict):
                await app.submit(changed, command_id="submit")
            child = await host.aattach(r.RunRef.from_dict(pending["ref"]))
            args = pending["action_id"], pending["digest"]
            receipt = await child.approve(*args, command_id="approve")
            assert receipt == await child.approve(*args, command_id="approve")
            snapshot = (await run.wait(wait_timeout=20, terminal_only=True)).snapshot
            assert (snapshot.state, snapshot.result) == ("succeeded", "verified"), snapshot
            assert requests == [0, 1] and len(images) == 2 and len(effects) == 1
            assert texts == ["skim", "report" if mode == "flat" else "inspected"]
            info = await run.diagnostics()
            assert info.manifest["dynamic_vision_protocol"] == 1
            assert image().data not in canonical(info.workflow)
            assert image().data not in str(await run.events())
            if client is not None:
                ids = [ref.run_id, *(record["run_id"] for record in info.workflow["children"])]
                for index, run_id in enumerate(ids):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"dynamic-{index}.json").write_text(
                        history.to_json(), encoding="utf-8"
                    )
                    await r.replay_temporal_history(history, namespace=client.namespace)

    async def run():
        if backend == "local":
            await scenario(local)
            return
        from temporalio.client import Client

        client = await Client.connect(address)
        queue = "image-plan-" + uuid.uuid4().hex
        runtime = r.TemporalRuntime(**options, enable_vision_dynamic_workflows=True)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("image-plan", queue),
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
