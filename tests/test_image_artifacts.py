"""Resolve authorized media once, then use original Run recovery."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, DefinitionMismatch, NotFound, ValidationError

from .test_graph_shared_state import fixture, pause
from .test_vision_inputs import DATA, image

SCOPE = r.Scope("media", "editor")
NAMESPACE = "screenshots"


def media(backend, scope=SCOPE, namespace=NAMESPACE):
    resource = r.ArtifactBindingResource(
        backend, version="1", namespaces=(namespace,), default_namespace=namespace
    )
    return r.ImageArtifacts(resource.select({}, scope))


@pytest.mark.parametrize("kind", ["memory", "sqlite", "file"])
def test_image_artifact_roundtrip_with_real_store(kind, tmp_path):
    async def run():
        if kind == "file":
            opened = r.FileArtifactStore(tmp_path / "files", max_bytes=1024)
        elif kind == "sqlite":
            opened = r.SQLiteArtifactStore(tmp_path / "images.db", max_bytes=1024)
        else:
            opened = r.InMemoryArtifactStore(max_bytes=1024)
        with opened as backend:
            images = media(backend)
            first = await images.put(image())
            alternate = r.ImagePart.from_bytes(DATA + b"second", mime_type="image/png")
            second = await images.put(alternate)
            assert await images.put(image()) == first
            restored = r.ArtifactReference.from_dict(first.to_dict())
            pair = await images.load("compare", [second, restored])
            assert pair == r.VisionInput("compare", [alternate, image()])
            assert backend.get(SCOPE, first) == image().to_dict()

    asyncio.run(run())


class AsyncBackend:
    backend_id = "remote-fixture"
    identity = {"kind": "async-fixture", "backend_id": backend_id}

    def __init__(self):
        self.store = r.InMemoryArtifactStore(backend_id=self.backend_id)
        self.reads = []
        self.before_read = None
        self.tamper = False

    async def put(self, scope, namespace, value, *, expires_at=None):
        return self.store.put(scope, namespace, value, expires_at=expires_at)

    async def get(self, scope, reference, *, max_bytes=None):
        self.reads.append((reference, max_bytes))
        result = self.store.get(scope, reference, max_bytes=max_bytes)
        if self.before_read is not None:
            self.before_read()
        return {**result, "data": "invalid"} if self.tamper else result


def test_all_media_refs_are_authorized_before_any_backend_read():
    async def run():
        backend = AsyncBackend()
        images = media(backend)
        valid = await images.put(image())
        wrong_scope = await media(backend, r.Scope("media", "someone-else")).put(image())
        wrong_namespace = await media(backend, namespace="private").put(image())
        with r.InMemoryArtifactStore() as other:
            wrong_backend = await media(other).put(image())
        for ref in (wrong_scope, wrong_namespace, wrong_backend):
            with pytest.raises(AuthorizationDenied):
                await images.load("q", [valid, ref])
        with pytest.raises(ValidationError):
            await images.load("   ", [valid])
        with pytest.raises(ValidationError):
            await images.load("q", [valid] * 5)
        assert backend.reads == []

    asyncio.run(run())


def test_image_reference_size_expiry_and_returned_data_are_checked(monkeypatch):
    async def run():
        backend = AsyncBackend()
        images = media(backend)
        now = [10]
        monkeypatch.setattr("relf_agent.image_artifacts.time.time", lambda: now[0])
        expiring = await images.put(image(), expires_at=11)
        large = await images.put(
            r.ImagePart.from_bytes(DATA + bytes(190 * 1024), mime_type="image/png")
        )
        with pytest.raises(ValidationError, match="aggregate"):
            await images.load("q", [large, large])
        assert backend.reads == []
        backend.tamper = True
        with pytest.raises(DefinitionMismatch):
            await images.load("q", [expiring])
        assert backend.reads == [(expiring, expiring.byte_length)]
        backend.tamper = False
        backend.before_read = lambda: now.__setitem__(0, 12)
        with pytest.raises(NotFound, match="expired"):
            await images.load("q", [expiring])

    asyncio.run(run())


class PhotoProvider:
    identity = {"kind": "artifact-image-turn", "version": "1"}
    capabilities = r.ModelCapabilities(images=True)

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        content = messages[1]["content"]
        self.calls.append(content)
        if content[0]["text"] == "first":
            return r.ModelResponse("earlier screenshot")
        if not any(item["role"] == "tool" for item in messages):
            return r.ModelResponse(tool_calls=(r.ToolCall("confirm", {}, "photo-compare"),))
        return r.ModelResponse("compared")


@pytest.mark.parametrize("backend", ["local", "temporal"])
def test_reuse_first_turn_image_from_reopened_store_and_recover_fixed_comparison(backend, tmp_path):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires a Temporal Service")
    calls, effects = [], []
    _, tools = fixture([], effects)
    scope = r.Scope("media-artifacts", uuid.uuid4().hex)
    photo_store = tmp_path / "images.sqlite"
    alternate = r.ImagePart.from_bytes(DATA + b"other", mime_type="image/png")

    @asynccontextmanager
    async def local_host():
        async with r.Runtime(
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"),
                providers={"default": PhotoProvider(calls)},
                tools=tools,
                scope=scope,
            ),
            owned=True,
        ) as host:
            yield host

    async def execute(open_host, client=None):
        spec = r.AgentSpec("assistant", "Inspect both screenshot versions.", tools=("confirm",))
        async with open_host() as host:
            session = await host.open_session(spec, "case", command_id="open")
            with r.SQLiteArtifactStore(photo_store) as store:
                ref = await media(store, scope).put(image())
                first = await media(store, scope).load("first", [ref])
            run = await session.submit(first, command_id="first")
            assert (
                await run.wait(wait_timeout=15, terminal_only=True)
            ).snapshot.result == "earlier screenshot"
            async with asyncio.timeout(15):
                while (await session.status()).busy:  # noqa: ASYNC110 -- original Session turn settlement
                    await asyncio.sleep(0.03)
            with r.SQLiteArtifactStore(photo_store) as store:
                images = media(store, scope)
                ref = r.ArtifactReference.from_dict(ref.to_dict())
                latest = await images.put(alternate)
                request = await images.load("compare", [ref, latest])
                comparison = await session.submit(request, command_id="compare")
                pending = await pause(comparison, 15)
                assert store.delete(scope, ref) and store.delete(scope, latest)
                with pytest.raises(NotFound):
                    await images.load("compare", [ref, latest])
            session_ref = session.ref
            assert len(calls) == 2 and not effects
        async with open_host() as host:
            session = (
                host.attach_session(session_ref)
                if client is None
                else await host.aattach_session(session_ref)
            )
            again = await session.submit(request, command_id="compare")
            assert (again.ref, again.receipt) == (comparison.ref, comparison.receipt)
            assert await again.pending() == [pending]
            receipt = await again.approve(pending["action_id"], pending["digest"], command_id="ok")
            assert receipt == await again.approve(
                pending["action_id"], pending["digest"], command_id="ok"
            )
            assert (
                await again.wait(wait_timeout=15, terminal_only=True)
            ).snapshot.result == "compared"
            assert calls == [
                first.message_content(),
                request.message_content(),
                request.message_content(),
            ]
            assert len(effects) == 1
            if client is not None:
                for filename, ref_id in (
                    ("first", run.ref.run_id),
                    ("compare", again.ref.run_id),
                    ("coordinator", "ralf-temporal-session-" + session_ref.key.key_id),
                ):
                    history = await client.get_workflow_handle(ref_id).fetch_history()
                    (tmp_path / f"{filename}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)

    async def run():
        if backend == "local":
            await execute(local_host)
            return
        from temporalio.client import Client

        client = await Client.connect(address)
        queue = "media-" + uuid.uuid4().hex
        runtime = r.TemporalRuntime(
            providers={"default": PhotoProvider(calls)}, tools=tools, enable_sessions=True
        )
        engine = r.TemporalEngine(
            client, task_queue=queue, scope=scope, release=runtime.orchestration_release
        )

        @asynccontextmanager
        async def temporal_host():
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    yield host

        try:
            await execute(temporal_host, client)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 100))
