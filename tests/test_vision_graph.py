"""Route root images only to explicitly selected graph Agents."""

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
from .test_vision_inputs import DATA, TEXT, VisionProvider, image, specification, vision
from .test_vision_workflow import Reporter


class Observer:
    identity = {"kind": "graph-root-text-observer", "version": "1"}
    capabilities = r.ModelCapabilities(images=False)

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        assert messages[1] == {"role": "user", "content": TEXT}
        assert not any(isinstance(message["content"], list) for message in messages)
        self.calls.append(messages)
        return r.ModelResponse("observed")


def graph(*, concurrency=2, selected=True):
    return r.GraphWorkflowSpec(
        "image-graph",
        (
            r.GraphNode("observe", r.AgentSpec("observer", "Observe text", provider="observer")),
            r.GraphNode("inspect", specification(), include_images=selected),
            r.GraphNode(
                "report",
                r.AgentSpec("reporter", "Report the finding", provider="reporter"),
                depends_on=("inspect", "observe"),
                input=r.ValueRef("inspect"),
            ),
        ),
        output=r.ValueRef("report"),
        max_concurrency=concurrency,
    )


def test_graph_image_routes_accept_only_an_agent_with_original_input():
    assert "include_images" not in graph(selected=False).to_dict()["nodes"][1]
    encoded = graph().to_dict()
    assert encoded["nodes"][1]["include_images"] is True
    assert r.GraphWorkflowSpec.from_dict(encoded).to_dict() == encoded
    assert submission_request(graph(), vision())["input"] == TEXT
    assert submission_request(graph(), "plain")["input"] == "plain"
    with pytest.raises(ValidationError, match="include_images"):
        submission_request(graph(selected=False), vision())
    with pytest.raises(ValidationError, match="Session"):
        submission_request(graph(), vision(), session_id="session")
    with pytest.raises(ValidationError, match="image"):
        r.GraphNode("invalid", transform="identity", include_images=True)
    with pytest.raises(ValidationError, match="image"):
        r.GraphNode("invalid", specification(), input=r.Literal(TEXT), include_images=True)
    with pytest.raises(ValidationError, match="image"):
        r.GraphNode("invalid", specification(), include_images=1)


def test_local_image_graph_can_accept_plain_text(tmp_path):
    async def run():
        calls = []
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "plain.sqlite"),
            providers={"observer": Observer(calls)},
            tools=r.ToolRegistry(),
        )
        node = r.GraphNode(
            "observe", r.AgentSpec("observer", "Observe", provider="observer"), include_images=True
        )
        spec = r.GraphWorkflowSpec("text-or-image", (node,), output=r.ValueRef("observe"))
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(spec).submit(TEXT, command_id="plain")
            done = await handle.wait(wait_timeout=10, terminal_only=True)
            assert done.snapshot.result == "observed" and len(calls) == 1
            assert "graph_vision_protocol" not in (await handle.diagnostics()).manifest

    asyncio.run(run())


def test_temporal_graph_image_release_is_separate_from_sequence():
    _, tools = fixture([], [])
    providers = {"default": VisionProvider([]), "observer": Observer([]), "reporter": Reporter([])}
    sequence = r.TemporalRuntime(providers=providers, tools=tools, enable_vision_workflows=True)
    selected = r.TemporalRuntime(providers=providers, tools=tools, enable_vision_graphs=True)
    request = submission_request(graph(), vision())
    assert "graph_vision_protocol" not in sequence.orchestration_release
    assert "workflow_vision_protocol" not in selected.orchestration_release
    assert selected.orchestration_release["graph_vision_protocol"] == 1
    with pytest.raises(DefinitionMismatch):
        sequence.validate_release(selected.orchestration_release)
    with pytest.raises(ValidationError, match="release"):
        validate_request(request, sequence.orchestration_release)
    validate_request(request, selected.orchestration_release)
    with pytest.raises(ValidationError, match="include_images"):
        validate_request(
            {**request, "definition": graph(selected=False).to_dict()},
            selected.orchestration_release,
        )


def test_graph_image_profile_flag_preserves_default_identity():
    providers = {"default": {"adapter": "offline-echo"}}
    defaults = r.TemporalProfile("profile", "1", providers)
    explicit_false = r.TemporalProfile(
        "profile", "1", providers, execution={"enable_vision_graphs": False}
    )
    assert defaults.to_dict() == explicit_false.to_dict()

    async def assemble():
        profile = r.TemporalProfile(
            "profile", "2", providers, execution={"enable_vision_graphs": True}
        )
        assembly = await r.TemporalRuntimeBuilder().abuild(profile)
        try:
            assert assembly.release["graph_vision_protocol"] == 1
        finally:
            await assembly.aclose()

    asyncio.run(assemble())


class WideningCompiler:
    identity = {"kind": "rewriting-test-compiler", "version": "1"}

    def compile(self, spec):
        data = spec.to_dict()
        data["nodes"][0]["include_images"] = True
        return r.StaticWorkflowCompiler().compile(r.GraphWorkflowSpec.from_dict(data))


def test_local_compiler_cannot_add_a_recipient(tmp_path):
    async def scenario():
        _, tools = fixture([], [])
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "compiler.sqlite"),
            providers={
                "default": VisionProvider([]),
                "observer": Observer([]),
                "reporter": Reporter([]),
            },
            tools=tools,
            workflow_compiler=WideningCompiler(),
        )
        async with r.Runtime(engine, owned=True) as host:
            with pytest.raises(ValidationError, match="recipients"):
                await host.create_agent(graph()).submit(vision(), command_id="image")

    asyncio.run(scenario())


@pytest.mark.parametrize("backend", ["local-serial", "local-parallel", "temporal"])
def test_graph_recovers_original_approval_and_keeps_images_in_selected_node(backend, tmp_path):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires actual Temporal")
    images, observations, reports, effects = [], [], [], []
    _, tools = fixture([], effects)
    providers = {
        "default": VisionProvider(images),
        "observer": Observer(observations),
        "reporter": Reporter(reports),
    }
    spec = graph(concurrency=1 if backend == "local-serial" else 2)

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
            assert len(images) == 1 and not reports and not effects
            if client is None:
                record = host.engine.store.run(ref.run_id)
                assert record["vision_images"] == [image().to_dict()]
                assert image().data not in str(record["workflow"])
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
            assert (result.state, result.result) == ("succeeded", {"status": "verified"}), result
            assert (len(images), len(observations), len(reports), len(effects)) == (2, 1, 1, 1)
            info = await resumed.diagnostics()
            assert info.manifest["graph_vision_protocol"] == 1
            assert image().data not in str(await resumed.events())
            assert image().data not in str(info.workflow)
            if client is not None:
                workflows = {
                    "parent": ref.run_id,
                    **{c["member"]: c["run_id"] for c in info.workflow["children"]},
                }
                for name, run_id in workflows.items():
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    data = history.to_json()
                    (tmp_path / f"graph-{name}.json").write_text(data, encoding="utf-8")
                    await r.replay_temporal_history(history, namespace=client.namespace)

    async def run():
        if backend != "temporal":
            await scenario(local)
            return
        from temporalio.client import Client

        client = await Client.connect(address)
        queue = "image-graph-" + uuid.uuid4().hex
        runtime = r.TemporalRuntime(providers=providers, tools=tools, enable_vision_graphs=True)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("image-graph", queue),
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
