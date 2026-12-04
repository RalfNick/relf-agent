"""A tree subscription can deliver a durable interaction stopping point."""

import asyncio
import json
import os
import uuid
from contextlib import aclosing

import httpx
import pytest

import relf_agent as r
from relf_agent.handoff import SQLiteInbox

from .test_agent_tool_team import assembly, definition
from .test_model_chat import chunk, sse


def test_tree_observer_stops_at_original_expert_approval(tmp_path):
    async def run():
        calls, effects = [], []
        registry, providers, components = assembly(calls, effects)
        profile = r.RuntimeProfile("tree-stop", "1", providers, components)
        builder = r.RuntimeBuilder(registry, base_dir=tmp_path)
        async with r.Runtime.from_profile(
            profile, tmp_path / "runs.sqlite", builder=builder
        ) as host:
            root = await host.create_agent(definition(approval=True)).submit(
                "Check", command_id="one"
            )
            async with aclosing(root.stream_tree_updates(stop_on_control=True)) as stream:
                async with asyncio.timeout(5):
                    rows = [row async for row in stream]
            assert rows and stream.cursor == rows[-1].cursor
            (approval,) = stream.control.controls
            assert approval["kind"] == "approval"
            assert (await root.status()).state == "waiting_approval" and not effects
            assert len(calls) == 1

    asyncio.run(run())


class SSEBody(httpx.AsyncByteStream):
    def __init__(self, first, last=b"", release=None):
        self.first, self.last, self.release = first, last, release
        self.closed = False

    async def __aiter__(self):
        yield self.first
        if self.release is not None:
            await self.release.wait()
        if self.last:
            yield self.last

    async def aclose(self):
        self.closed = True


class ManagerSSE:
    def __init__(self, release, *, truncate=False):
        self.release, self.truncate = release, truncate
        self.requests, self.bodies = [], []

    def reply(self, request):
        payload = json.loads(request.content)
        self.requests.append(payload)
        assert payload["stream"] is True
        if len(self.requests) == 1:
            calls = [
                {
                    "index": index,
                    "id": name + "-call",
                    "function": {"name": name, "arguments": '{"product":'},
                }
                for index, name in enumerate(("catalog", "pricing"))
            ]
            initial = sse([chunk({"content": "Checking. "}), chunk({"tool_calls": calls})])
            tail = [
                chunk(
                    {
                        "tool_calls": [
                            {"index": index, "function": {"arguments": '"blue"}'}}
                            for index in range(2)
                        ]
                    }
                ),
                chunk(finish="tool_calls"),
            ]
            if not self.truncate:
                tail.append("[DONE]")
            body = SSEBody(initial, sse(tail), self.release)
        else:
            models = [message for message in payload["messages"] if message["role"] == "tool"]
            assert [(m["tool_call_id"], json.loads(m["content"])) for m in models] == [
                ("catalog-call", "stock: blue"),
                ("pricing-call", "price: blue"),
            ]
            body = SSEBody(
                sse([chunk({"content": "The blue item is ready."}), chunk(finish="stop"), "[DONE]"])
            )
        self.bodies.append(body)
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=body)


def streaming_profile(client, effects, profile_type):
    registry, providers, components = assembly([], effects)
    registry.register(
        "provider",
        "manager-sse",
        lambda _config, _ctx: r.OpenAIChatProvider("fixture", api_key="fixture", client=client),
    )
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True, context_parameter="context")
    async def check_price(*, context):
        effects.append(context.effect_key)
        assert await r.emit_tool_delta({"stage": "price-read"})
        return "price evidence"

    registry.register("tools", "specialist-progress", lambda _config, _ctx: tools)
    providers["manager"]["config"] = {
        "provider": {"adapter": "manager-sse"},
        "stream": {"chunk_chars": 1},
    }
    components["tools"] = {"adapter": "specialist-progress"}
    components["stream_updates"] = {
        "adapter": "bounded",
        "config": {"include_tool_arguments": True, "max_deltas": 128},
    }
    return registry, profile_type("tree-experts", "1", providers, components)


async def collect_until_approval(root, fixture, effects, *, budget=25):
    seen = []
    async with aclosing(root.stream_tree_updates(stop_on_control=True)) as stream:
        try:
            async with asyncio.timeout(budget):
                async for row in stream:
                    seen.append(row)
                    if row.event.kind == "model_tool_call_delta" and not fixture.release.is_set():
                        assert not row.event.authoritative
                        assert row.event.data["name"] == "catalog"
                        children = (await root.diagnostics()).workflow["children"]
                        assert [child["member"] for child in children] == ["manager"]
                        fixture.release.set()
        except TimeoutError as exc:
            info = await root.diagnostics()
            raise AssertionError(
                (
                    info.snapshot.state,
                    [(c["member"], c["state"]) for c in info.workflow["children"]],
                    len(fixture.requests),
                    [(row.event.kind, row.event.source_kind) for row in seen],
                )
            ) from exc
        finally:
            fixture.release.set()
    assert stream.control.wait_reason == "control_available" and not stream.terminal
    (item,) = stream.control.controls
    assert item["kind"] == "approval"
    assert len(fixture.requests) == 1 and not effects and fixture.bodies[0].closed
    assert stream.cursor == seen[-1].cursor
    return item, stream.cursor.to_dict(), seen


async def resume_from_approval(host, root, item, checkpoint, seen, fixture, effects):
    owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
    args = item["action_id"], item["digest"]
    receipt = await owner.approve(*args, command_id="price-approval")
    assert await owner.approve(*args, command_id="price-approval") == receipt
    tail = []
    async with aclosing(
        root.stream_tree_updates(after=r.RunTreeCursor.from_dict(checkpoint), stop_on_control=True)
    ) as view:
        async with asyncio.timeout(30):
            tail = [row async for row in view]
    assert view.control is None and view.terminal
    assert (await root.status()).result == "The blue item is ready."
    assert len(effects) == 1 and len(fixture.requests) == 2
    assert all(body.closed for body in fixture.bodies)
    assert [(row.path[-1], row.event.data) for row in tail if row.event.kind == "tool_delta"] == [
        (owner.ref.run_id, {"stage": "price-read"})
    ]
    assert "".join(row.event.data["text"] for row in tail if row.event.kind == "model_delta") == (
        "The blue item is ready."
    )
    keys = {(row.path[-1], row.event.cursor.after) for row in [*seen, *tail]}
    assert len(keys) == len(seen) + len(tail)


def test_manager_native_sse_and_expert_updates_reconnect_after_sqlite_reopen(tmp_path):
    async def run():
        effects = []
        fixture = ManagerSSE(asyncio.Event())
        async with httpx.AsyncClient(transport=httpx.MockTransport(fixture.reply)) as http:
            registry, profile = streaming_profile(http, effects, r.RuntimeProfile)
            builder = r.RuntimeBuilder(registry, base_dir=tmp_path)
            db = tmp_path / "stream.sqlite"
            async with await r.Runtime.afrom_profile(profile, db, builder=builder) as host:
                root = await host.create_agent(definition(approval=True)).submit(
                    "Check", command_id="tree"
                )
                item, checkpoint, seen = await collect_until_approval(root, fixture, effects)
                ref = root.ref
            async with await r.Runtime.afrom_profile(profile, db, builder=builder) as host:
                root = await host.aattach(ref)
                await resume_from_approval(host, root, item, checkpoint, seen, fixture, effects)

    asyncio.run(run())


def test_incomplete_manager_stream_never_dispatches_a_specialist(tmp_path):
    async def run():
        release = asyncio.Event()
        release.set()
        effects = []
        fixture = ManagerSSE(release, truncate=True)
        async with httpx.AsyncClient(transport=httpx.MockTransport(fixture.reply)) as http:
            registry, profile = streaming_profile(http, effects, r.RuntimeProfile)
            builder = r.RuntimeBuilder(registry, base_dir=tmp_path)
            async with await r.Runtime.afrom_profile(
                profile, tmp_path / "stream.sqlite", builder=builder
            ) as host:
                root = await host.create_agent(definition(approval=True)).submit(
                    "Check", command_id="broken"
                )
                result = await root.wait(wait_timeout=5)
                assert result.snapshot.state in {"failed", "outcome_unknown"}, result
                assert not effects and len(fixture.requests) == 1 and fixture.bodies[0].closed
                assert [
                    child["member"] for child in (await root.diagnostics()).workflow["children"]
                ] == ["manager"]
                async with aclosing(root.stream_tree_updates(follow=False)) as view:
                    seen = [row async for row in view]
                assert any(row.event.kind == "model_tool_call_delta" for row in seen)
                assert all(row.event.kind != "model_end" for row in seen)
                await root.cancel(command_id="stop-incomplete")
                assert (
                    await root.wait(wait_timeout=5, terminal_only=True)
                ).snapshot.state == "cancelled"
                assert len(fixture.requests) == 1 and not effects

    asyncio.run(run())


@pytest.mark.parametrize("accepted_during_read", [False, True])
def test_a2a_tree_drains_before_returning_original_interaction(tmp_path, accepted_during_read):
    async def run():
        calls, effects = [], []
        registry, providers, components = assembly(calls, effects)
        profile = r.RuntimeProfile("tree-stop", "1", providers, components)
        builder = r.RuntimeBuilder(registry, base_dir=tmp_path)

        async with r.Runtime.from_profile(
            profile, tmp_path / "runs.sqlite", builder=builder
        ) as host:
            spec = definition(approval=True)
            root = await host.create_agent(spec).submit("Check", command_id="one")
            inbox = SQLiteInbox(tmp_path / "inbox.sqlite")

            async def authenticate(headers):
                assert headers.get("authorization") == "Bearer owner"
                return host.scope

            app = r.A2AApplication(
                engine_for_scope=lambda _: host.engine,
                authenticate=authenticate,
                spec=spec,
                url="http://test/rpc",
                inbox=inbox,
                run_tree_authority_locator="test-tree",
                enable_user_input=True,
                enable_run_controls=True,
            )
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    client = r.A2AClient(
                        "http://test/rpc", client=http, headers={"Authorization": "Bearer owner"}
                    )
                    if accepted_during_read:
                        read_interaction = client.get_interaction

                        async def act_while_view_is_in_flight(task_id, *, scope):
                            observation = await read_interaction(task_id, scope=scope)
                            if observation["controls"]:
                                (approval,) = observation["controls"]
                                owner = await host.aattach(
                                    await host.areference(approval["ownerTaskId"])
                                )
                                await owner.approve(
                                    approval["actionId"],
                                    approval["targetDigest"],
                                    command_id="concurrent-approval",
                                )
                            return observation

                        client.get_interaction = act_while_view_is_in_flight
                    async with aclosing(
                        client.stream_tree_updates(
                            root.ref.run_id, scope=host.scope, page_size=1, stop_on_control=True
                        )
                    ) as view:
                        async with asyncio.timeout(8):
                            seen = [row async for row in view]
                    if accepted_during_read:
                        assert view.control is None and view.terminal
                        assert (await root.status()).state == "succeeded" and len(effects) == 1
                        return
                    (item,) = view.control.interaction["controls"]
                    assert item["kind"] == "approval" and not view.terminal
                    assert any(row.path[-1] == item["ownerTaskId"] for row in seen)
                    assert view.cursor == seen[-1].cursor
                    assert (await root.status()).state == "waiting_approval" and not effects
                    owner = await host.aattach(await host.areference(item["ownerTaskId"]))
                    await owner.approve(
                        item["actionId"], item["targetDigest"], command_id="remote-check"
                    )
                    async with aclosing(
                        client.stream_tree_updates(
                            root.ref.run_id,
                            scope=host.scope,
                            after=view.cursor,
                            stop_on_control=True,
                        )
                    ) as resumed:
                        async with asyncio.timeout(8):
                            tail = [row async for row in resumed]
                    assert tail and resumed.control is None and resumed.terminal
                    keys = {(row.path[-1], row.event.cursor.after) for row in [*seen, *tail]}
                    assert len(keys) == len(seen) + len(tail) and len(effects) == 1
            finally:
                inbox.close()

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_manager_progress_reconnects_at_approval_after_worker_replacement(tmp_path):
    from temporalio.client import Client

    from relf_agent.temporal import replay_temporal_history

    async def run():
        effects = []
        fixture = ManagerSSE(asyncio.Event())
        async with httpx.AsyncClient(transport=httpx.MockTransport(fixture.reply)) as http:
            registry, profile = streaming_profile(http, effects, r.TemporalProfile)
            builder = r.TemporalRuntimeBuilder(registry, base_dir=tmp_path)
            server = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "expert-stream-" + uuid.uuid4().hex
            scope = r.Scope("agent-tools", queue)
            for first in (True, False):
                composition = await builder.abuild(profile, scope=scope)
                try:
                    await composition.start_worker(server, task_queue=queue)
                    engine = composition.create_engine(
                        server, task_queue=queue, activity_timeout=35
                    )
                    async with r.Runtime.from_temporal(engine) as host:
                        if first:
                            root = await host.create_agent(definition(approval=True)).submit(
                                "Check", command_id="tree"
                            )
                            item, checkpoint, seen = await collect_until_approval(
                                root, fixture, effects
                            )
                            ref = root.ref
                        else:
                            root = await host.aattach(ref)
                            await resume_from_approval(
                                host, root, item, checkpoint, seen, fixture, effects
                            )
                            children = (await root.diagnostics()).workflow["children"]
                    if not first:
                        for run_id in [ref.run_id, *(child["run_id"] for child in children)]:
                            history = await server.get_workflow_handle(run_id).fetch_history()
                            await replay_temporal_history(history, namespace=server.namespace)
                finally:
                    fixture.release.set()
                    await composition.aclose()

    asyncio.run(asyncio.wait_for(run(), 110))
