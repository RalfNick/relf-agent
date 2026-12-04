"""Caller deadlines retain the original scoped Run and native controls."""

import asyncio
import os
import time

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError

from .temporal_agent_fixture import engine as fixture_engine
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_workflow_node_sessions import host


@pytest.mark.parametrize("value", [True, 0, -1, float("inf"), float("nan"), "12"])
def test_invalid_temporal_absolute_deadline_fails_before_registry(monkeypatch, value):
    async def scenario():
        engine = fixture_engine(monkeypatch)
        async with r.Runtime.from_temporal(engine) as runtime:
            agent = runtime.create_agent(r.AgentSpec("a", "Answer"))
            with pytest.raises(ValidationError, match="finite positive UTC epoch"):
                await agent.submit("q", command_id="same", deadline_at=value)
            assert not engine.client.states and not engine.client.registries

    asyncio.run(scenario())


class ApprovalProvider:
    identity = {"kind": "absolute-deadline-approval", "version": "1"}

    def __init__(self):
        self.calls = 0

    async def complete(self, messages, tools):
        self.calls += 1
        return r.ModelResponse(tool_calls=(r.ToolCall("lookup", {}, "one-call"),))


def setup():
    provider, results = ApprovalProvider(), []
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True)
    async def lookup() -> str:
        """Record one allowed lookup."""
        results.append("called")
        return "tool result"

    spec = r.AgentSpec("a", "Use lookup", ("lookup",))
    return spec, provider, tools, results


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("sequential", [False, True], ids=["agent", "sequence"])
def test_past_cutoff_records_original_admission_but_never_dispatches(tmp_path, sequential):
    async def scenario():
        spec, provider, tools, results = setup()
        definition = (
            r.WorkflowSpec("flow", [spec, r.AgentSpec("done", "Finish")]) if sequential else spec
        )
        async with host(
            tmp_path, "ordinary", {"providers": {"default": provider}, "tools": tools}
        ) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                agent = runtime.create_agent(definition)
                cutoff = time.time() - 1
                handle = await agent.submit("q", command_id="original", deadline_at=cutoff)
                result = (await handle.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert result.state == "cancelled" and result.error == {"code": "deadline_exceeded"}
                assert provider.calls == 0 and results == []
                assert (
                    await agent.submit("q", command_id="original", deadline_at=cutoff)
                ).receipt == handle.receipt
                with pytest.raises(IdempotencyConflict):
                    await agent.submit("q", command_id="original", deadline_at=cutoff + 1)
                with pytest.raises(IdempotencyConflict):
                    await agent.submit("q", command_id="original")
                history = await sdk.get_workflow_handle(handle.ref.run_id).fetch_history()
                await r.replay_temporal_history(history, namespace=sdk.namespace)
                (tmp_path / "expired.json").write_text(history.to_json())

    asyncio.run(asyncio.wait_for(scenario(), 60))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_original_deadline_closes_approval_after_worker_replacement(tmp_path):
    async def scenario():
        spec, provider, tools, results = setup()
        async with host(
            tmp_path, "ordinary", {"providers": {"default": provider}, "tools": tools}
        ) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                cutoff = time.time() + 5
                handle = await runtime.create_agent(spec).submit(
                    "q", command_id="one", deadline_at=cutoff
                )
                pending = await handle.wait_for_control(wait_timeout=4)
                assert pending.wait_reason == "control_available", pending
                (approval,) = pending.controls
                assert (
                    await handle.wait(wait_timeout=0, terminal_only=True)
                ).wait_reason == "observation_timeout"
                ref, receipt = handle.ref, handle.receipt
                assert provider.calls == 1 and results == []
            await asyncio.sleep(max(0, cutoff - time.time()) + 0.05)
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                handle = await runtime.aattach(ref)
                rejected = await handle.approve(
                    approval["action_id"], approval["digest"], command_id="late"
                )
                assert rejected.outcome["reason"] == "target_closed"
                assert (
                    await handle.approve(
                        approval["action_id"], approval["digest"], command_id="late"
                    )
                    == rejected
                )
                result = (await handle.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert result.state == "cancelled" and result.error == {"code": "deadline_exceeded"}
                assert (
                    await runtime.create_agent(spec).submit(
                        "q", command_id="one", deadline_at=cutoff
                    )
                ).receipt == receipt
                assert provider.calls == 1 and results == []
                events = [
                    item for item in await handle.events() if item.kind == "deadline_exceeded"
                ]
                assert len(events) == 1 and events[0].data["deadline_at"] == cutoff
                history = await sdk.get_workflow_handle(ref.run_id).fetch_history()
                await r.replay_temporal_history(history, namespace=sdk.namespace)
                (tmp_path / "cold.json").write_text(history.to_json())

    asyncio.run(asyncio.wait_for(scenario(), 60))


def test_unregistered_graph_deadline_is_refused_before_admission(monkeypatch):
    async def scenario():
        engine = fixture_engine(monkeypatch)
        original = r.AgentSpec("a", "Answer")
        graph = r.GraphWorkflowSpec("graph", [r.GraphNode("node", agent=original)])
        async with r.Runtime.from_temporal(engine) as runtime:
            with pytest.raises(ValidationError):
                await runtime.create_agent(graph).submit("q", command_id="same", deadline_at=1)
            assert not engine.client.states and not engine.client.registries

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_original_host_run_policy_can_expire_earlier_than_caller_cutoff(tmp_path):
    async def scenario():
        spec, provider, tools, results = setup()
        options = {
            "providers": {"default": provider},
            "tools": tools,
            "execution_policy": r.TemporalExecutionPolicy(run_timeout_seconds=1),
        }
        async with host(tmp_path, "ordinary", options) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                cutoff = time.time() + 45
                handle = await runtime.create_agent(spec).submit(
                    "q", command_id="policy-first", deadline_at=cutoff
                )
                result = (await handle.wait(wait_timeout=15, terminal_only=True)).snapshot
                assert result.state == "cancelled" and result.error == {"code": "deadline_exceeded"}
                assert time.time() < cutoff and results == []
                history = await sdk.get_workflow_handle(handle.ref.run_id).fetch_history()
                await r.replay_temporal_history(history, namespace=sdk.namespace)
                (tmp_path / "policy.json").write_text(history.to_json())

    asyncio.run(asyncio.wait_for(scenario(), 60))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_late_model_result_cannot_replace_deadline_or_create_a_tool_call(tmp_path):
    async def scenario():
        started, release, ended = asyncio.Event(), asyncio.Event(), asyncio.Event()

        class DelayedProvider(ApprovalProvider):
            identity = {"kind": "absolute-deadline-inflight-model", "version": "1"}

            async def complete(self, messages, tools):
                started.set()
                try:
                    await release.wait()
                    return await super().complete(messages, tools)
                finally:
                    ended.set()

        spec, _, tools, results = setup()
        provider = DelayedProvider()
        async with host(
            tmp_path, "ordinary", {"providers": {"default": provider}, "tools": tools}
        ) as (sdk, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                cutoff = time.time() + 3.5
                handle = await runtime.create_agent(spec).submit(
                    "q", command_id="late-model", deadline_at=cutoff
                )
                try:
                    await asyncio.wait_for(started.wait(), 3)
                    await _eventually(
                        handle.status, lambda state: state.state == "cancelled", seconds=10
                    )
                    assert not ended.is_set() and results == []
                finally:
                    release.set()
                result = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
                assert result.state == "cancelled" and result.error == {"code": "deadline_exceeded"}
                assert ended.is_set() and provider.calls == 1 and results == []
                assert await handle.pending() == []
                assert all(action["kind"] != "tool" for action in result.actions)
                history = await sdk.get_workflow_handle(handle.ref.run_id).fetch_history()
                await r.replay_temporal_history(history, namespace=sdk.namespace)
                (tmp_path / "inflight.json").write_text(history.to_json())

    asyncio.run(asyncio.wait_for(scenario(), 60))
