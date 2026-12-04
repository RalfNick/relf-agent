"""Typed remote image admission and recovery through the original A2A receipt."""

import asyncio
import os
import uuid
from contextlib import aclosing, asynccontextmanager

import httpx
import pytest

import relf_agent as r
from relf_agent.a2a import A2ARemoteError
from relf_agent.errors import AuthorizationDenied, ValidationError
from relf_agent.handoff import SQLiteInbox

from .test_graph_shared_state import fixture
from .test_vision_inputs import DATA, VisionProvider, image, specification, vision
from .test_vision_team import Inspector as TeamInspector
from .test_vision_team import TextAgent as TeamReporter
from .test_vision_workflow import Reporter

TEMPORAL_FLAGS = {
    "native": {},
    "sequence": {"enable_vision_workflows": True},
    "graph": {"enable_vision_graphs": True},
    "team": {"enable_vision_teams": True},
    "dynamic": {"enable_vision_dynamic_workflows": True},
}


def definition(shape):
    inspect = specification()
    report = r.AgentSpec("report", "Report the finding.", provider="reporter")
    if shape == "native":
        return inspect
    if shape == "sequence":
        return r.WorkflowSpec("remote-sequence", (inspect, report))
    if shape == "graph":
        return r.GraphWorkflowSpec(
            "remote-graph",
            (
                r.GraphNode("inspect", inspect, include_images=True),
                r.GraphNode("report", report, depends_on=("inspect",), input=r.ValueRef("inspect")),
            ),
            output=r.ValueRef("report"),
        )
    members = {"inspect": inspect, "report": report}
    if shape == "team":
        return r.TeamSpec("remote-team", members, image_members=["inspect"])
    return r.DynamicWorkflowSpec(
        "remote-dynamic", members, image_members=["inspect"], plan_mode="dag"
    )


URL = "http://test/rpc"
AUTH = {"Authorization": "Bearer owner"}
EXTENSION = "urn:relf:a2a:image-input:v1"


def application(engine, inbox, **options):
    async def authenticate(headers):
        if headers.get("authorization") == "Bearer owner":
            return engine.scope
        raise AuthorizationDenied("Invalid fixture headers")

    return r.A2AApplication(
        engine_for_scope=lambda scope: engine,
        spec=options.pop("spec", specification()),
        inbox=inbox,
        authenticate=authenticate,
        url=URL,
        enable_run_controls=True,
        enable_run_events=True,
        **options,
    )


@asynccontextmanager
async def remote(engine, inbox, **options):
    native_receipts = options.get("enable_native_receipts", False)
    app = application(engine, inbox, **options)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
        async with aclosing(
            r.A2AClient(
                URL,
                client=http,
                headers=AUTH,
                protocol_version="1.0" if native_receipts else "0.3",
                native_receipts=native_receipts,
            )
        ) as client:
            yield client, http


def test_native_image_receipt_recovers_before_inbox_completion(tmp_path):
    from relf_agent.messaging import MessageEnvelope

    from .test_a2a_admission_receipts import LostCompletion

    async def run():
        calls = []
        _, tools = fixture([], [])
        path, inbox_path = tmp_path / "runs.sqlite", tmp_path / "inbox.sqlite"
        options = dict(enable_image_input=True, enable_native_receipts=True, enable_v1_jsonrpc=True)
        providers = {"default": VisionProvider(calls)}
        with r.LocalEngine(r.SQLiteStore(path), providers=providers, tools=tools) as engine:
            with LostCompletion(inbox_path) as inbox:
                async with remote(engine, inbox, **options) as (client, _):
                    with pytest.raises(A2ARemoteError) as lost:
                        await client.send_message("image-lost", vision())
                    assert lost.value.rpc_code == -32603
                original = inbox.lost["image-lost"]
                assert engine.status(original).run_id == original
                assert inbox.result(engine.scope, "image-lost") is None
        with (
            r.LocalEngine(r.SQLiteStore(path), providers=providers, tools=tools) as engine,
            SQLiteInbox(inbox_path) as inbox,
        ):
            async with remote(engine, inbox, **options, budget=7) as (client, _):
                assert (await client.get_by_message("image-lost"))["id"] == original
                saved = inbox.envelope(engine.scope, "image-lost")
                assert set(saved.payload) == {"request_digest", "admission"}
                assert image().data not in str(saved.payload) and vision().text not in str(
                    saved.payload
                )
                assert inbox.result(engine.scope, "image-lost") is None

                other = r.VisionInput(
                    vision().text, [r.ImagePart.from_bytes(DATA + b"other", mime_type="image/png")]
                )
                with pytest.raises(A2ARemoteError) as conflict:
                    await client.send_message("image-lost", other)
                assert conflict.value.rpc_code == -32602

                # Exact pending proof alone cannot create a replacement task.
                inbox.accept(
                    engine.scope, MessageEnvelope("not-admitted", "a2a:vision", saved.payload)
                )
                with pytest.raises(A2ARemoteError) as absent:
                    await client.get_by_message("not-admitted")
                assert absent.value.rpc_code == -32001
                assert (await client.send_message("image-lost", vision()))["id"] == original
                assert inbox.result(engine.scope, "image-lost") == {"run_id": original}
            assert calls == []
            assert engine.store.conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 1

        with (
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "other.sqlite"), providers=providers, tools=tools
            ) as engine,
            SQLiteInbox(inbox_path) as inbox,
        ):
            command_id = "authority-lost"
            engine.submit(specification(), vision(), command_id=command_id)
            inbox.accept(engine.scope, MessageEnvelope(command_id, "a2a:vision", saved.payload))
            async with remote(engine, inbox, **options) as (client, _):
                with pytest.raises(A2ARemoteError) as absent:
                    await client.get_by_message(command_id)
                assert absent.value.rpc_code == -32001

    asyncio.run(run())


def test_legacy_image_envelope_survives_native_receipt_upgrade(tmp_path):
    from .test_a2a_admission_receipts import LostCompletion

    async def run():
        _, tools = fixture([], [])
        path = tmp_path / "inbox.sqlite"
        options = dict(enable_image_input=True, enable_native_receipts=True, enable_v1_jsonrpc=True)
        with r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            providers={"default": VisionProvider([])},
            tools=tools,
        ) as engine:
            with LostCompletion(path) as inbox:
                async with remote(engine, inbox, enable_image_input=True) as (client, _):
                    with pytest.raises(A2ARemoteError):
                        await client.send_message("legacy-lost", vision())
                original = inbox.lost["legacy-lost"]
            with SQLiteInbox(path) as inbox:
                async with remote(engine, inbox, **options) as (client, _):
                    old = inbox.envelope(engine.scope, "legacy-lost")
                    assert set(old.payload) == {"request_digest"}
                    with pytest.raises(A2ARemoteError) as absent:
                        await client.get_by_message("legacy-lost")
                    assert absent.value.rpc_code == -32001
                    assert (await client.send_message("legacy-lost", vision()))["id"] == original
                    assert (await client.get_by_message("legacy-lost"))["id"] == original
                    assert inbox.envelope(engine.scope, "legacy-lost") == old

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["scoped", "graph", "public"])
def test_temporal_image_receipt_recovers_without_inbox_completion(tmp_path, mode):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if not address:
        pytest.skip("requires actual Temporal")
    from temporalio.client import Client, WorkflowExecutionStatus
    from temporalio.service import RPCError, RPCStatusCode

    from .test_a2a_admission_receipts import LostCompletion
    from .test_temporal_deployment_public_service import public_system

    class Provider:
        identity = {"kind": "image-receipt-fixture", "version": "1"}
        capabilities = r.ModelCapabilities(images=True)

        async def complete(self, messages, tools):
            assert image().to_dict() in messages[-1]["content"]
            calls.append("image")
            return r.ModelResponse(output="image inspected")

    calls = []
    options = {"providers": {"default": Provider()}, "tools": r.ToolRegistry()}
    spec = r.AgentSpec("image-inspector", "Inspect this image.")
    if mode == "graph":
        options["enable_vision_graphs"] = True
        spec = r.GraphWorkflowSpec(
            "image-graph",
            [r.GraphNode("inspect", spec, include_images=True)],
            output=r.ValueRef("inspect"),
        )

    async def exercise(engine, targets):
        settings = dict(
            enable_image_input=True,
            enable_native_receipts=True,
            enable_v1_jsonrpc=True,
            spec=spec,
        )
        path = tmp_path / "inbox.sqlite"
        with LostCompletion(path) as inbox:
            async with remote(engine, inbox, **settings) as (client, _):
                with pytest.raises(A2ARemoteError) as lost:
                    await client.send_message("image-lost", vision())
                assert lost.value.rpc_code == -32603
            original = inbox.lost["image-lost"]
            targets.add(original)
        with SQLiteInbox(path) as inbox:
            async with remote(engine, inbox, **settings, budget=7) as (client, _):
                assert (await client.get_by_message("image-lost"))["id"] == original
                assert inbox.result(engine.scope, "image-lost") is None
                observed = inbox.envelope(engine.scope, "image-lost").payload
                assert set(observed) == {"request_digest", "admission"}
                assert image().data not in str(observed) and vision().text not in str(observed)
            async with asyncio.timeout(20):
                while (status := await engine.status(original)).state in {  # noqa: ASYNC110
                    "queued",
                    "running",
                }:
                    await asyncio.sleep(0.05)
            assert status.state == "succeeded", status
            assert calls == ["image"]
            history = await engine.client.get_workflow_handle(original).fetch_history()
            await r.replay_temporal_history(history, namespace=engine.client.namespace)
            (tmp_path / f"{original}.json").write_text(history.to_json(), encoding="utf-8")

    async def run():
        if mode == "public":
            async with public_system(tmp_path, options=options) as system, system.worker():
                await exercise(system.engine, system.targets)
                await system.count(0)
            return

        client = await Client.connect(address)
        queue = "a2a-image-receipt-" + uuid.uuid4().hex
        runtime = r.TemporalRuntime(**options)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("a2a-vision", queue),
            release=runtime.orchestration_release,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                await exercise(engine, set())
        finally:
            registry = client.get_workflow_handle(engine.command_registry_id)
            try:
                if (await registry.describe()).status == WorkflowExecutionStatus.RUNNING:
                    await registry.terminate(reason="Owned image receipt fixture cleanup")
            except RPCError as exc:
                if exc.status != RPCStatusCode.NOT_FOUND:
                    raise
            finally:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 90))


def request(parts, **message_fields):
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "message/send",
        "params": {
            "message": {
                "kind": "message",
                "role": "user",
                "messageId": "wire",
                "parts": parts,
                **message_fields,
            }
        },
    }


def test_negotiated_card_and_invalid_image_wire_leave_no_original_command(tmp_path):
    async def run():
        calls = []
        _, tools = fixture([], [])
        raw = r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            providers={"default": VisionProvider(calls)},
            tools=tools,
        )
        inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
        prompt = {"kind": "text", "text": "Read image"}
        picture = {"kind": "file", "file": {"mimeType": "image/png", "bytes": image().data}}
        try:
            for unsupported, match in (
                (
                    r.GraphWorkflowSpec("no-recipient", [r.GraphNode("inspect", specification())]),
                    "include_images",
                ),
                (r.TeamSpec("no-recipient", {"inspect": specification()}), "image_members"),
                (
                    r.DynamicWorkflowSpec("no-recipient", {"inspect": specification()}),
                    "image_members",
                ),
            ):
                with pytest.raises(ValidationError, match=match):
                    application(raw, inbox, enable_image_input=True, spec=unsupported)
            for shape in TEMPORAL_FLAGS:
                spec = definition(shape)
                if shape != "native":
                    spec = r.BoundDefinition(spec, {})
                app = application(raw, inbox, enable_image_input=True, spec=spec)
                assert EXTENSION in str(app.agent_card())
            async with remote(raw, inbox) as (client, http):
                assert EXTENSION not in str(await client.discover())
                disabled = await http.post(URL, headers=AUTH, json=request([prompt, picture]))
                assert disabled.json()["error"]["code"] == -32602
            async with remote(raw, inbox, enable_image_input=True) as (client, http):
                card = await client.discover()
                capability = next(
                    ext for ext in card["capabilities"]["extensions"] if ext["uri"] == EXTENSION
                )
                assert capability["params"]["maxImages"] == 4
                assert "image/png" in card["defaultInputModes"]
                wrong = [
                    request(
                        [prompt, {"kind": "file", "file": {"uri": "https://example.test/photo"}}]
                    ),
                    request([prompt, {**picture, "metadata": {"anything": "private"}}]),
                    request([picture, prompt]),
                    request([prompt, *[picture] * 5]),
                    request([prompt, {"kind": "data", "data": {}}, picture]),
                    request(
                        [
                            prompt,
                            {
                                "kind": "file",
                                "file": {"mimeType": "image/jpeg", "bytes": image().data},
                            },
                        ]
                    ),
                    request([prompt, picture], metadata={"alias": True}),
                ]
                for rejected in wrong:
                    response = await http.post(URL, headers=AUTH, json=rejected)
                    assert response.json()["error"]["code"] == -32602
                assert (await http.post(URL, json=request([prompt, picture]))).status_code == 401
                # The stricter transport limit includes file encoding and JSON-RPC overhead.
                async with remote(raw, inbox, enable_image_input=True, max_request_bytes=1024) as (
                    _,
                    limited,
                ):
                    larger = r.ImagePart.from_bytes(DATA + bytes(1024), mime_type="image/png")
                    part = {
                        "kind": "file",
                        "file": {"mimeType": larger.mime_type, "bytes": larger.data},
                    }
                    refused = await limited.post(URL, headers=AUTH, json=request([prompt, part]))
                    assert refused.json()["error"]["code"] == -32600
            assert calls == [] and inbox.pending(raw.scope) == []
            assert raw.store.conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 0
        finally:
            raw.close()
            inbox.close()

    asyncio.run(run())


@pytest.mark.parametrize("shape", tuple(TEMPORAL_FLAGS))
@pytest.mark.parametrize("backend", ["local", "temporal"])
def test_image_submission_repairs_inbox_and_reconnects_to_original_approval(
    backend, shape, tmp_path
):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires actual Temporal")
    calls, effects, reports = [], [], []
    _, tools = fixture([], effects)
    spec = definition(shape)
    providers = {
        "default": TeamInspector(calls, parallel=False)
        if shape == "team"
        else VisionProvider(calls),
        "reporter": TeamReporter("reporter", reports, parallel=False)
        if shape == "team"
        else Reporter(reports),
    }
    scope = r.Scope("a2a-vision", uuid.uuid4().hex)

    class BrokenInbox(SQLiteInbox):
        accepted = None

        def complete(self, scope, message, result):
            self.accepted = result["run_id"]
            raise RuntimeError("Fixture interruption after original native acceptance")

    @asynccontextmanager
    async def local():
        raw = r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            scope=scope,
            providers=providers,
            tools=tools,
        )
        try:
            yield raw
        finally:
            raw.close()

    async def scenario(host, temporal=None):
        async with host() as first:
            inbox = BrokenInbox(tmp_path / "inbox.sqlite")
            try:
                async with remote(first, inbox, enable_image_input=True, spec=spec) as (client, _):
                    with pytest.raises(A2ARemoteError):
                        await client.send_message("original", vision())
                    original = inbox.accepted
                    assert original and inbox.result(scope, "original") is None
                    (unfinished,) = inbox.pending(scope)
                    assert unfinished.topic == "a2a:vision"
                    assert set(unfinished.payload) == {"request_digest"}
                    assert image().data not in str(unfinished.to_dict())
                    # Lose the HTTP receipt independently of the Activity.
                    # Replace the Worker only once the original model decision
                    # is adopted and the Run is paused for approval.
                    pending = await first.drive(original)
                    assert pending.state == "waiting_approval" and len(calls) == 1, pending
            finally:
                inbox.close()
        async with host() as second:
            inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
            try:
                async with remote(second, inbox, enable_image_input=True, spec=spec) as (client, _):
                    first_task = await client.send_message("original", vision())
                    assert first_task["id"] == original
                    assert (await client.get_by_message("original"))["id"] == original
                    assert (await client.send_message("original", vision()))["id"] == original
                    other = r.VisionInput(
                        vision().text,
                        [
                            r.ImagePart.from_bytes(DATA + b"different", mime_type="image/png"),
                        ],
                    )
                    for changed in (other, vision().text):
                        with pytest.raises(A2ARemoteError) as conflict:
                            await client.send_message("original", changed)
                        assert conflict.value.rpc_code == -32602
                    status = second.status(original)
                    if temporal is not None:
                        status = await status
                    assert status == pending and len(calls) == 1
                    (target,) = (await client.get_pending_controls(original))["controls"]
                    assert target["kind"] == "approval"
                    owner = target["ownerTaskId"]
                    nested = (
                        shape in {"team", "dynamic"} or shape == "graph" and temporal is not None
                    )
                    assert (owner != original) == nested
                    args = (owner, target["actionId"], target["targetDigest"])
                    receipt = await client.approve_task(*args, command_id="original-approval")
                    assert receipt == await client.approve_task(
                        *args, command_id="original-approval"
                    )
                    expected = {
                        "native": "inspected",
                        "team": "verified",
                    }.get(shape, {"status": "verified"})
                    if temporal is None:
                        await second.drive(original)
                    async with asyncio.timeout(20):
                        done = await client.get_task(original)
                        while done["status"]["state"] not in {"completed", "failed", "canceled"}:
                            await asyncio.sleep(0.02)
                            done = await client.get_task(original)
                    assert done["status"]["state"] == "completed", done
                    assert done["artifacts"][0]["parts"][0]["data"]["result"] == expected
                    assert len(calls) == 2 and len(effects) == 1
                    assert len(reports) == int(shape != "native")
                    assert image().data not in str(done)
                    assert image().data not in str(await client.get_events(original))
                    assert (await client.get_pending_controls(original))["controls"] == []
                    if temporal is not None:
                        runs = {
                            "image-http": original,
                            **({"image-owner": owner} if nested else {}),
                        }
                        for label, run_id in runs.items():
                            history = await temporal.get_workflow_handle(run_id).fetch_history()
                            (tmp_path / f"{label}.json").write_text(
                                history.to_json(), encoding="utf-8"
                            )
                            await r.replay_temporal_history(history, namespace=temporal.namespace)
            finally:
                inbox.close()

    async def run():
        if backend == "local":
            await scenario(local)
            return
        from temporalio.client import Client

        client = await Client.connect(address)
        queue = "remote-vision-" + uuid.uuid4().hex
        runtime = r.TemporalRuntime(providers=providers, tools=tools, **TEMPORAL_FLAGS[shape])
        engine = r.TemporalEngine(
            client, task_queue=queue, scope=scope, release=runtime.orchestration_release
        )

        @asynccontextmanager
        async def temporal():
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                yield engine

        try:
            await scenario(temporal, client)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 90))
