import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ProviderError, ValidationError

from .test_graph_shared_state import fixture


def graph(minimum=1, *, tools=()):
    return r.GraphWorkflowSpec(
        "quorum",
        [
            r.GraphNode("slow", agent=r.AgentSpec("slow", "Slow", tools, provider="slow")),
            r.GraphNode("fast", agent=r.AgentSpec("fast", "Fast", provider="fast")),
            r.GraphNode(
                "join",
                agent=r.AgentSpec("join", "Join", provider="join"),
                depends_on=("slow", "fast"),
                input=r.ValueRef("$join"),
                min_successes=minimum,
            ),
        ],
        output=r.ValueRef("join"),
        max_concurrency=2,
    )


def test_quorum_admits_first_durable_success_and_detects_impossibility():
    plan = r.StaticWorkflowCompiler().compile(graph())
    scheduler = r.StaticWorkflowScheduler()
    states = {
        "slow": {"state": "running"},
        "fast": {"state": "completed", "result": "fast", "completion_order": 1},
        "join": {"state": "pending"},
    }
    first = scheduler.select(plan, {}, states, 1)
    assert [(call.node_id, call.input) for call in first.selections] == [("join", {"fast": "fast"})]
    states["slow"] = {"state": "completed", "result": "slow", "completion_order": 2}
    assert scheduler.select(plan, {}, states, 1) == first
    states["slow"] = {"state": "failed"}
    with pytest.raises(ValidationError, match="quorum"):
        scheduler.select(r.StaticWorkflowCompiler().compile(graph(2)), {}, states, 1)
    assert r.GraphWorkflowSpec.from_dict(graph().to_dict()).to_dict() == graph().to_dict()


def test_late_branch_cannot_change_state_visible_through_admitted_join():
    agent = r.AgentSpec("reader", "Read.")
    definition = r.GraphWorkflowSpec(
        "quorum-state",
        [
            r.GraphNode("slow", agent=agent, writes_state=True),
            r.GraphNode("fast", agent=agent, writes_state=True),
            r.GraphNode("join", agent=agent, depends_on=("slow", "fast"), min_successes=1),
            r.GraphNode("next", agent=agent, depends_on=("join",), input=r.ValueRef("$state")),
        ],
        state=r.GraphState(initial={"notes": []}, reducers={"notes": "append"}),
        max_concurrency=2,
    )
    plan = r.StaticWorkflowCompiler().compile(definition)
    states = {
        "slow": {"state": "completed", "result": {"notes": ["slow"]}, "completion_order": 3},
        "fast": {"state": "completed", "result": {"notes": ["fast"]}, "completion_order": 1},
        "join": {"state": "completed", "result": None, "completion_order": 2, "joined": ["fast"]},
        "next": {"state": "pending"},
    }
    batch = r.StaticWorkflowScheduler().select(plan, {}, states, 1)
    assert batch.selections[0].input == {"notes": ["fast"]}


class Provider:
    def __init__(self, name, slow, joined, *, outcome="success"):
        self.name, self.slow, self.joined, self.outcome = name, slow, joined, outcome
        self.identity = {"kind": "quorum-fixture", "version": "1", "name": name, "outcome": outcome}

    async def complete(self, messages, tools):
        if self.name == "slow":
            await self.slow.wait()
            if self.outcome == "failed":
                return r.ModelResponse()
            if self.outcome == "unknown":
                raise ProviderError("read source did not confirm its response")
        if self.name == "join":
            payload = json.loads(next(m["content"] for m in messages if m["role"] == "user"))
            self.joined.set()
            return r.ModelResponse(payload)
        return r.ModelResponse(self.name)


@pytest.mark.parametrize("outcome", ["success", "failed", "unknown"])
def test_local_quorum_admits_join_before_slow_branch_settles(tmp_path, outcome):
    async def run():
        slow, joined = asyncio.Event(), asyncio.Event()
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "quorum.sqlite"),
            providers={
                name: Provider(name, slow, joined, outcome=outcome)
                for name in ("slow", "fast", "join")
            },
            tools=r.ToolRegistry(),
        )
        async with r.Runtime(engine, owned=True) as host:
            try:
                handle = await host.create_agent(graph()).submit({}, command_id="first")
                await asyncio.wait_for(joined.wait(), 10)
                assert (await handle.status()).state in {"running", "queued"}
                assert (await handle.diagnostics()).workflow["nodes"]["slow"][
                    "state"
                ] != "completed"
            finally:
                slow.set()
            if outcome == "unknown":
                paused = (await handle.wait(wait_timeout=10)).snapshot
                assert paused.state == "waiting_reconciliation" and paused.result is None, paused
                assert (await handle.diagnostics()).budget["held"] > 0
                return
            done = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert done.state == "succeeded" and done.result == {"fast": "fast"}, done

    asyncio.run(asyncio.wait_for(run(), 30))


def test_quorum_branch_with_a_write_tool_is_refused_before_submission(tmp_path):
    tools = r.ToolRegistry()

    @tools.tool(effect="idempotent_write")
    def write_record():
        return {"written": True}

    signal = asyncio.Event()
    with r.LocalEngine(
        r.SQLiteStore(tmp_path / "writes.sqlite"),
        providers={name: Provider(name, signal, signal) for name in ("slow", "fast", "join")},
        tools=tools,
    ) as engine:
        with pytest.raises(ValidationError, match="read-only"):
            engine.submit(graph(tools=("write_record",)), {}, command_id="write")


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("minimum", [1, 2])
def test_actual_temporal_quorum_preserves_joined_inputs_across_worker_switch(minimum):
    class ReadProvider(Provider):
        async def complete(self, messages, tools):
            if self.name != "slow":
                return await super().complete(messages, tools)
            if not any(message["role"] == "tool" for message in messages):
                return r.ModelResponse(tool_calls=[r.ToolCall("confirm", {}, "slow-review")])
            return r.ModelResponse()

    async def run():
        from temporalio.client import Client

        effects, joined = [], asyncio.Event()
        _, tools = fixture([], effects)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        execution = r.TemporalRuntime(
            providers={
                name: ReadProvider(name, joined, joined) for name in ("slow", "fast", "join")
            },
            tools=tools,
        )
        queue = "quorum-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("quorum", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(graph(minimum, tools=("confirm",))).submit(
                        {}, command_id="first"
                    )
                    ref = handle.ref
                    first = await handle.wait(wait_timeout=20)
                    assert first.snapshot.state == "waiting_approval", first
                    (item,) = await handle.pending()
                    if minimum == 1:
                        await asyncio.wait_for(joined.wait(), 20)
                    else:
                        assert not joined.is_set()
                    assert not effects
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    assert await handle.pending() == [item]
                    owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
                    await owner.approve(
                        item["action_id"], item["digest"], command_id="slow-approve"
                    )
                    done = (await handle.wait(wait_timeout=25, terminal_only=True)).snapshot
                    assert done.state == ("succeeded" if minimum == 1 else "failed"), done
                    info = await handle.diagnostics()
                    if minimum == 1:
                        assert done.result == {"fast": "fast"}
                        assert info.workflow["dag"]["nodes"]["join"]["joined"] == ["fast"]
                    else:
                        assert not joined.is_set()
                    assert len(effects) == 1
                for run_id in [
                    ref.run_id,
                    *(child["run_id"] for child in info.workflow["children"]),
                ]:
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 90))
