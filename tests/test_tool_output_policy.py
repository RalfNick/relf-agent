"""Output policies preserve actual receipts and govern downstream publication."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

RAW = {"order": {"id": "A25", "internal": "synthetic-internal-note"}, "count": 2}
PUBLIC = {"order_id": "A25", "count": 2}
BLOCKED = {"error": {"code": "guardrail_rejected"}}


class Model:
    identity = {"kind": "tool-publication-model-fixture", "version": "1"}

    def __init__(self, seen):
        self.seen = seen

    async def complete(self, messages, tools):
        tool_reply = next((msg for msg in messages if msg["role"] == "tool"), None)
        if tool_reply is not None:
            output = json.loads(tool_reply["content"])
            self.seen.append(output)
            return r.ModelResponse(output=output)
        return r.ModelResponse(tool_calls=(r.ToolCall("reserve", {}, "reserve"),))


def reserve_tools(effects, *, lose_reply=False):
    tools = r.ToolRegistry()

    @tools.tool(effect="unqueryable_write", requires_approval=True)
    async def reserve():
        effects.append("write")
        if lose_reply:
            raise OSError("synthetic lost acknowledgement")
        return RAW

    return tools


def registered(effects, mode, *, lose_reply=False):
    tools = reserve_tools(effects, lose_reply=lose_reply)
    projection = r.InputMap(
        {"order_id": r.ValueRef(path=("order", "id")), "count": r.ValueRef(path=("count",))}
    )
    tools.project_output(
        "reserve",
        r.ToolOutputPolicy(
            projection=projection,
            schema=False if mode != "publish" else None,
            on_reject="replace" if mode == "replace" else "fail",
        ),
    )
    return tools


@pytest.mark.parametrize("temporal", [False, True], ids=["local", "temporal"])
@pytest.mark.parametrize("mode", ["publish", "replace", "fail"])
def test_bundle_publication_uses_original_approval_and_receipt(tmp_path, temporal, mode):
    if temporal and not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires actual Temporal")

    async def run():
        effects, seen = [], []
        borrowed = reserve_tools(effects)
        entry = borrowed.get("reserve")
        registry = r.ComponentRegistry()
        registry.register("tools", "stock-fixture", lambda config, context: borrowed)
        registry.register("provider", "policy-fixture", lambda config, context: Model(seen))
        providers = {"default": {"adapter": "policy-fixture"}}
        components = {
            "tools": {
                "adapter": "bundle",
                "config": {
                    "sources": [{"adapter": "stock-fixture"}],
                    "output_policies": {
                        "reserve": {
                            "schema": mode == "publish",
                            "projection": {
                                "kind": "object",
                                "fields": {
                                    "order_id": {"kind": "ref", "path": ["order", "id"]},
                                    "count": {"kind": "ref", "path": ["count"]},
                                },
                            },
                            "on_reject": "replace" if mode == "replace" else "fail",
                        }
                    },
                },
            }
        }
        scope = r.Scope("profile-publication", uuid.uuid4().hex)
        if temporal:
            from temporalio.client import Client

            from .test_temporal_engine import JournalContractFixture

            journal = JournalContractFixture()
            registry.register("effect_journal", "policy-fixture", lambda config, context: journal)
            components["effect_journal"] = {"adapter": "policy-fixture"}
            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "profile-publication-" + scope.principal
            profile = r.TemporalProfile("publications", "1", providers, components)
            builder = r.TemporalRuntimeBuilder(registry)

            @asynccontextmanager
            async def opened():
                assembly = await builder.abuild(profile, scope=scope)
                try:
                    await assembly.start_worker(client, task_queue=queue)
                    engine = assembly.create_engine(client, task_queue=queue)
                    async with r.Runtime.from_temporal(engine) as host:
                        yield host
                finally:
                    await assembly.aclose(wait_timeout=30)
        else:
            profile = r.RuntimeProfile("publications", "1", providers, components)
            builder = r.RuntimeBuilder(registry)

            @asynccontextmanager
            async def opened():
                async with r.Runtime.from_profile(
                    profile, tmp_path / "runs.sqlite", builder=builder, scope=scope
                ) as host:
                    yield host

        async with opened() as host:
            handle, approval = await pending(host)
            ref = handle.ref
            assert effects == []
        async with opened() as host:
            await finish(await host.aattach(ref), approval, effects, seen, mode)
        assert borrowed.get("reserve").manifest == entry.manifest
        if temporal:
            history = await client.get_workflow_handle(ref.run_id).fetch_history()
            await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(run())


async def pending(host, *, direct_concurrency=None):
    spec = (
        r.GraphWorkflowSpec(
            "reserve-graph",
            [r.GraphNode("write", tool="reserve")],
            output=r.ValueRef("write"),
            max_concurrency=direct_concurrency,
        )
        if direct_concurrency is not None
        else r.AgentSpec("reserve-agent", "Reserve inventory", ("reserve",))
    )
    run = await host.create_agent(spec).submit({}, command_id="submit")
    result = await run.wait_for_control(wait_timeout=8)
    (approval,) = result.controls
    return run, approval


async def finish(run, approval, effects, seen, mode, *, direct=False):
    args = approval["action_id"], approval["digest"]
    receipt = await run.approve(*args, command_id="approve")
    assert await run.approve(*args, command_id="approve") == receipt
    result = (await run.wait(wait_timeout=10, terminal_only=True)).snapshot
    check_finished(result, effects, seen, mode, direct=direct)


def check_finished(result, effects, seen, mode, *, direct=False):
    expected = PUBLIC if mode == "publish" else BLOCKED
    (action,) = [row for row in result.actions if row["kind"] == "tool"]
    assert action["status"] == "completed" and action["receipt"]
    assert action["result"] == RAW and action["published_result"] == expected
    assert effects == ["write"]
    if mode == "fail":
        assert result.state == "failed" and result.error["code"] == "guardrail_rejected"
        assert not seen
    else:
        assert result.state == "succeeded" and result.result == expected
        assert seen == ([] if direct else [expected])


@pytest.mark.parametrize("mode", ["publish", "replace", "fail"])
def test_local_projection_keeps_original_receipt_after_reopen(tmp_path, mode):
    async def run():
        effects, seen = [], []
        for first in (True, False):
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"),
                providers={"default": Model(seen)},
                tools=registered(effects, mode),
            )
            async with r.Runtime(engine, owned=True) as host:
                if first:
                    handle, approval = await pending(host)
                    ref = handle.ref
                else:
                    await finish(await host.aattach(ref), approval, effects, seen, mode)

    asyncio.run(run())


@pytest.mark.parametrize("concurrency", [1, 2])
@pytest.mark.parametrize("mode", ["publish", "fail"])
def test_local_graph_only_receives_projected_output(tmp_path, concurrency, mode):
    async def run():
        effects, seen = [], []
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            providers={"default": Model(seen)},
            tools=registered(effects, mode),
        )
        async with r.Runtime(engine, owned=True) as host:
            handle, approval = await pending(host, direct_concurrency=concurrency)
            await finish(handle, approval, effects, seen, mode, direct=True)

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("mode", ["publish", "replace", "fail", "reconcile"])
def test_temporal_policy_preserves_effect_after_worker_replacement(tmp_path, mode):
    from temporalio.client import Client

    from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history

    from .test_temporal_engine import JournalContractFixture

    async def run():
        effects, seen = [], []
        runtime = r.TemporalRuntime(
            providers={"default": Model(seen)},
            tools=registered(
                effects, "publish" if mode == "reconcile" else mode, lose_reply=mode == "reconcile"
            ),
            journal=JournalContractFixture(),
            model_continuation=mode == "publish",
        )
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "tool-publication-" + uuid.uuid4().hex
        for first in (True, False):
            engine = TemporalEngine(
                client,
                task_queue=queue,
                release=runtime.orchestration_release,
                scope=r.Scope("tool-publication", queue),
            )
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    if first:
                        handle, approval = await pending(host)
                        ref = handle.ref
                    else:
                        run = await host.aattach(ref)
                        if mode == "reconcile":
                            await manually_reconcile(run, approval, effects, seen)
                        else:
                            await finish(run, approval, effects, seen, mode)
                        history = await client.get_workflow_handle(ref.run_id).fetch_history()
                        (tmp_path / "tool-output.json").write_text(history.to_json())
                        await replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 40))


async def manually_reconcile(run, approval, effects, seen):
    action_id = approval["action_id"]
    await run.approve(action_id, approval["digest"], command_id="approve")
    waiting = (await run.wait(wait_timeout=8)).snapshot
    assert waiting.state in {"outcome_unknown", "waiting_reconciliation"}, waiting
    assert effects == ["write"] and not seen
    receipt = await run.reconcile(action_id, RAW, command_id="confirm")
    assert await run.reconcile(action_id, RAW, command_id="confirm") == receipt
    result = (await run.wait(wait_timeout=10, terminal_only=True)).snapshot
    check_finished(result, effects, seen, "publish")


def test_local_manual_confirmation_uses_the_same_policy(tmp_path):
    async def run():
        effects, seen = [], []
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "manual.sqlite"),
            providers={"default": Model(seen)},
            tools=registered(effects, "publish", lose_reply=True),
        )
        async with r.Runtime(engine, owned=True) as host:
            await manually_reconcile(*(await pending(host)), effects, seen)

    asyncio.run(run())


def test_rejects_nonlocal_tool_output_bindings():
    with pytest.raises(ValidationError, match="only reference its own input"):
        r.ToolOutputPolicy(projection=r.ValueRef("another-node"))
    with pytest.raises(ValidationError, match="local pointers"):
        r.ToolOutputPolicy(schema={"$ref": "https://example.invalid/type.json"})


def test_compensation_uses_the_raw_receipt_of_a_projected_tool(tmp_path):
    from dataclasses import replace

    from .test_graph_failure_routes import Provider
    from .test_workflow_compensation import graph

    async def run():
        effects, inputs = [], []
        tools = registered(effects, "publish")

        @tools.tool(
            effect="unqueryable_write",
            requires_approval=True,
            input_schema={
                "type": "object",
                "properties": {"original": {"type": "object"}},
                "required": ["original"],
                "additionalProperties": False,
            },
        )
        async def compensate(original):
            inputs.append(original)
            return {"status": "compensated"}

        source, verify, undo = graph().nodes
        definition = r.GraphWorkflowSpec(
            "projection-compensation",
            [
                replace(source, executor=None, tool="reserve"),
                verify,
                replace(undo, executor=None, tool="compensate"),
            ],
        )
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "compensation.sqlite"),
            providers={"primary": Provider("primary", [], "failure")},
            tools=tools,
        )
        with engine:
            run = engine.submit(definition, {}, command_id="submit")
            before = await engine.drive(run.run_id)
            (approval,) = before.pending
            engine.approve(
                run.run_id, approval["action_id"], approval["digest"], command_id="write"
            )
            after = await engine.drive(run.run_id)
            (approval,) = after.pending
            assert approval["arguments"]["original"]["result"] == RAW
            engine.approve(run.run_id, approval["action_id"], approval["digest"], command_id="undo")
            result = await engine.drive(run.run_id)
            assert result.state == "succeeded" and result.result["reserve"] == PUBLIC
            assert len(inputs) == 1 and inputs[0]["result"] == RAW

    asyncio.run(run())
