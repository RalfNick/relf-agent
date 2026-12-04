"""Tool input guards inspect effective arguments before approvals and effects."""

import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, GuardrailRejected, ValidationError


class Limit:
    def __init__(self, seen, maximum=3):
        self.seen = seen
        self.maximum = maximum

    @property
    def identity(self):
        return {"kind": "test-quantity", "version": "1", "maximum": self.maximum}

    def validate_input(self, spec, arguments):
        self.seen.append(arguments["quantity"])
        if arguments["quantity"] > self.maximum:
            raise GuardrailRejected("Quantity exceeds the business limit")
        arguments["quantity"] = 0
        spec.config.clear()


class OrderModel:
    identity = {"kind": "test-order-input", "version": "1"}

    async def complete(self, messages, tools):
        if any(msg["role"] == "tool" for msg in messages):
            return r.ModelResponse(output="Order recorded")
        return r.ModelResponse(
            tool_calls=(r.ToolCall("order", json.loads(messages[1]["content"]), "one"),)
        )


def order_registry(guard, effects):
    tools = r.ToolRegistry()

    @tools.tool(effect="idempotent_write", requires_approval=True)
    async def order(quantity: int = 7):
        effects.append(quantity)
        return {"stored": quantity}

    tools.guard("order", guard)
    return r.ToolRegistry.combine(tools)


async def submit(host, task):
    definition = r.AgentSpec("order-agent", "Store the requested order", ("order",))
    return await host.create_agent(definition).submit(task, command_id="submit")


async def assert_rejected(host, effects, seen):
    run = await submit(host, {})
    waiting = await run.wait_for_control(wait_timeout=5)
    assert waiting.snapshot.state == "failed" and waiting.controls == ()
    assert waiting.snapshot.error["code"] == "guardrail_rejected"
    assert all(action["kind"] != "tool" for action in waiting.snapshot.actions)
    assert seen == [7] and not effects
    return run.ref.run_id


async def assert_approved(host, effects, seen):
    run = await submit(host, {"quantity": 2})
    waiting = await run.wait_for_control(wait_timeout=5)
    (approval,) = waiting.controls
    assert approval["arguments"] == {"quantity": 2}
    assert seen and set(seen) == {2} and not effects
    attempts = len(seen)
    args = approval["action_id"], approval["digest"]
    receipt = await run.approve(*args, command_id="approve")
    assert await run.approve(*args, command_id="approve") == receipt
    result = (await run.wait(wait_timeout=6, terminal_only=True)).snapshot
    assert (result.state, result.result) == ("succeeded", "Order recorded")
    assert effects == [2] and len(seen) > attempts and set(seen) == {2}
    return run.ref.run_id


@pytest.mark.parametrize("case", [assert_rejected, assert_approved])
def test_local_checks_effective_arguments_at_acceptance_and_dispatch(tmp_path, case):
    async def run():
        seen, effects = [], []
        tools = order_registry(Limit(seen), effects)
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            providers={"default": OrderModel()},
            tools=tools,
        )
        async with r.Runtime(engine, owned=True) as host:
            await case(host, effects, seen)

    asyncio.run(run())


def test_input_guard_identity_is_pinned():
    seen, effects = [], []
    guard = Limit(seen)
    tools = order_registry(guard, effects)
    guard.maximum = 10
    with pytest.raises(DefinitionMismatch, match="guard registration changed"):
        tools.get("order").resolve_arguments({"quantity": 5})
    assert not seen and not effects


def test_input_guard_rejects_async_policy_at_registration():
    class AsyncLimit(Limit):
        async def validate_input(self, spec, arguments):
            pass

    with pytest.raises(ValidationError, match="synchronous"):
        order_registry(AsyncLimit([]), [])


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("case", [assert_rejected, assert_approved])
@pytest.mark.parametrize("continuation", [False, True])
def test_temporal_checks_effective_arguments_at_acceptance_and_dispatch(
    tmp_path, case, continuation
):
    from temporalio.client import Client

    from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history

    from .test_temporal_engine import JournalContractFixture

    async def run():
        seen, effects = [], []
        tools = order_registry(Limit(seen), effects)
        journal = JournalContractFixture()
        runtime = r.TemporalRuntime(
            providers={"default": OrderModel()},
            tools=tools,
            journal=journal,
            model_continuation=continuation,
        )
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "tool-input-guard-" + uuid.uuid4().hex
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.orchestration_release,
            scope=r.Scope("tool-input-guard", queue),
        )
        async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
            async with r.Runtime.from_temporal(engine) as host:
                run_id = await case(host, effects, seen)
            assert journal.intent is (case is assert_approved)
            history = await client.get_workflow_handle(run_id).fetch_history()
            (tmp_path / "tool-guard.json").write_text(history.to_json())
            await replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 30))


def test_guards_a_direct_workflow_tool_before_approval(tmp_path):
    async def run():
        seen, effects = [], []
        tools = order_registry(Limit(seen), effects)
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "work.sqlite"),
            providers={"default": OrderModel()},
            tools=tools,
        )
        workflow = r.GraphWorkflowSpec("order-graph", [r.GraphNode("reserve", tool="order")])
        async with r.Runtime(engine, owned=True) as host:
            root = await host.create_agent(workflow).submit({}, command_id="graph")
            result = await root.wait_for_control(wait_timeout=4)
            assert result.snapshot.state == "failed" and result.controls == ()
            assert result.snapshot.error["code"] == "guardrail_rejected"
        assert seen == [7] and not effects

    asyncio.run(run())


def test_registry_does_not_accept_metadata_only_guard():
    from dataclasses import replace

    guarded = order_registry(Limit([]), []).get("order")
    with pytest.raises(ValidationError, match="executable registration"):
        r.ToolRegistry().register(replace(guarded.spec), guarded.handler)


def test_cold_local_resume_preserves_guard_and_original_approval(tmp_path):
    async def run():
        seen, effects = [], []
        for cold in (False, True):
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "restore.sqlite"),
                providers={"default": OrderModel()},
                tools=order_registry(Limit(seen), effects),
            )
            async with r.Runtime(engine, owned=True) as host:
                if not cold:
                    run = await submit(host, {"quantity": 2})
                    pending = await run.wait_for_control(wait_timeout=5)
                    (target,) = pending.controls
                    ref = run.ref
                else:
                    run = await host.aattach(ref)
                    assert await run.pending() == [target]
                    assert not effects
                    args = target["action_id"], target["digest"]
                    receipt = await run.approve(*args, command_id="approve")
                    outcome = (await run.wait(wait_timeout=5, terminal_only=True)).snapshot
                    assert outcome.state == "succeeded"
                    assert await run.approve(*args, command_id="approve") == receipt
        assert effects == [2] and set(seen) == {2}

    asyncio.run(run())
