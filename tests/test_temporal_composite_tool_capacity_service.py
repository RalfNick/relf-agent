"""Exercise scoped parent Runs against the original Tool owner on a real Worker."""

import asyncio
import json
import os
from uuid import uuid4

import pytest

import relf_agent as r
from relf_agent.errors import NotFound, SessionBusy
from relf_agent.temporal_session_state import workflow_id

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)


async def waiting_for_capacity(engine, run_id):
    try:
        info = await engine.diagnostics(run_id)
    except NotFound:  # The parent can record the intent before SDK start.
        return None
    assert info.snapshot.state != "failed", info.snapshot.error
    if any(
        action.get("node_capacity", {}).get("phase") == "waiting"
        for action in info.snapshot.actions
    ):
        return info
    return None


@pytest.mark.parametrize("kind", ["team", "dag-team"])
@pytest.mark.parametrize("cancel", [False, True], ids=["approve", "cancel"])
def test_nested_sequences_share_original_capacity_and_parent_escrow(tmp_path, kind, cancel):
    async def run():
        from temporalio.client import Client

        from relf_agent.temporal_activities import TemporalRuntime

        holder_full, release_reads = asyncio.Event(), asyncio.Event()
        calls, reviewed, finished = [], [], []
        active = peak = 0

        async def lookup(arguments, context):
            nonlocal active, peak
            key = arguments["key"]
            calls.append((key, context.run_id))
            active += 1
            peak = max(peak, active)
            try:
                if key.startswith("holder:"):
                    if active == 2:
                        holder_full.set()
                    await release_reads.wait()
                return key
            finally:
                active -= 1

        async def review(arguments, context):
            reviewed.append((context.run_id, context.action_id))
            return "review"

        class Provider:
            identity = {"kind": "composite-tool-capacity", "version": "1"}

            async def complete(self, messages, tools):
                role, task = (message["content"] for message in messages[:2])
                if role == "Supervisor":
                    finished.append(role)
                    return r.ModelResponse(output=json.loads(task)["results"])
                if role.startswith("Finish "):
                    finished.append(role)
                    return r.ModelResponse(output=json.loads(task))
                replies = [m["tool_call_id"] for m in messages if m["role"] == "tool"]
                if replies:
                    return r.ModelResponse(output=replies)
                if role == "waiter":
                    await holder_full.wait()
                calls = tuple(
                    r.ToolCall("lookup", {"key": f"{role}:{key}"}, key) for key in ("one", "two")
                )
                if role == "waiter":
                    calls += (r.ToolCall("review", {}, "review"),)
                return r.ModelResponse(tool_calls=calls)

        tools = r.ToolRegistry()
        tools.register(
            r.ToolSpec(
                "lookup",
                "Read a fixture value.",
                {"type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"]},
                config={"relf_parallel_safe": True},
            ),
            lookup,
        )
        tools.register(
            r.ToolSpec("review", "Review.", {"type": "object"}, requires_approval=True), review
        )

        def execution():
            return TemporalRuntime(
                providers={"default": Provider()},
                tools=tools,
                execution_policy=r.TemporalExecutionPolicy(max_parallel_read_tools=2),
                enable_sessions=True,
            )

        def worker(role, names):
            return r.WorkflowSpec(
                role,
                (
                    r.AgentSpec("read", role, names),
                    r.AgentSpec("finish", f"Finish {role}"),
                ),
            )

        team = r.TeamSpec(
            "team",
            {
                "holder": worker("holder", ("lookup",)),
                "waiter": worker("waiter", ("lookup", "review")),
                "supervisor": r.AgentSpec("summary", "Supervisor"),
            },
            strategy="supervisor",
            strategy_config={"supervisor": "supervisor"},
            child_budget=8,
            max_concurrency=2,
        )
        definition = (
            r.DynamicWorkflowSpec("dag", {"team": team}, plan_mode="dag", child_budget=24)
            if kind == "dag-team"
            else team
        )
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "composite-tool-capacity-" + uuid4().hex
        runtime = execution()
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.orchestration_release,
            scope=r.Scope("composite-tool-capacity", queue),
            activity_timeout=12,
            drive_timeout=30,
        )
        host = r.Runtime.from_temporal(engine)

        async def find_leaves(root_id):
            todo, leaves = [root_id], {}
            while todo:
                for child in (await engine.diagnostics(todo.pop())).workflow["children"]:
                    if child["member"] in {"holder", "waiter"}:
                        leaves[child["member"]] = child["run_id"]
                    elif child["member"] == "team":
                        todo.append(child["run_id"])
            return leaves

        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                session = await host.open_session(definition, "chat", command_id="open")
                turn = await session.submit("go", budget=24, command_id="turn")
                try:
                    await asyncio.wait_for(holder_full.wait(), 8)
                    async with asyncio.timeout(8):
                        while True:
                            leaves = await find_leaves(turn.ref.run_id)
                            if len(leaves) == 2:
                                pending = await waiting_for_capacity(engine, leaves["waiter"])
                                if pending is not None:
                                    break
                            await asyncio.sleep(0.04)
                    assert pending.budget["reserved"] == 2 and pending.budget["unknown"] == 0
                    assert sorted(calls) == [
                        ("holder:one", leaves["holder"]),
                        ("holder:two", leaves["holder"]),
                    ]
                    if cancel:
                        receipt = await turn.cancel(command_id="cancel")
                        assert await turn.cancel(command_id="cancel") == receipt
                        async with asyncio.timeout(8):
                            while (await engine.status(leaves["waiter"])).state != "cancelled":  # noqa: ASYNC110 -- remote History observation
                                await asyncio.sleep(0.04)
                        assert not (await engine.diagnostics(leaves["holder"])).workflow[
                            "remote_stop_confirmed"
                        ]
                    with pytest.raises(SessionBusy):
                        await session.submit("busy", command_id="busy")
                finally:
                    holder_full.set()
                    release_reads.set()
                before = await turn.wait(wait_timeout=20, terminal_only=cancel)
                assert before.snapshot.state == ("cancelled" if cancel else "waiting_approval")

            replacement = execution()
            assert replacement.orchestration_release == runtime.orchestration_release
            async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
                session = await host.aattach_session(session.ref)
                assert (await session.submit("go", budget=24, command_id="turn")).turn == turn.turn
                attached = await host.aattach(turn.ref)
                if not cancel:
                    (pending_item,) = await attached.pending()
                    target = (pending_item["action_id"], pending_item["digest"])
                    owner = await host.aattach(r.RunRef.from_dict(pending_item["ref"]))
                    assert owner.ref.run_id == leaves["waiter"]
                    receipt = await owner.approve(*target, command_id="approve")
                    assert await owner.approve(*target, command_id="approve") == receipt
                    result = await attached.wait(wait_timeout=20, terminal_only=True)
                    assert result.snapshot.state == "succeeded"
                    assert result.snapshot.result == {
                        "holder": ["one", "two"],
                        "waiter": ["one", "two", "review"],
                    }
                    assert reviewed == [(leaves["waiter"], target[0])]
                    assert sorted(finished) == ["Finish holder", "Finish waiter", "Supervisor"]
                else:
                    assert finished == reviewed == []
                async with asyncio.timeout(12):
                    while (await session.status()).busy:  # noqa: ASYNC110 -- remote Session observation
                        await asyncio.sleep(0.05)
                for run_id, spent in (
                    (attached.ref.run_id, 4 if cancel else 12),
                    (leaves["holder"], 3 if cancel else 5),
                    (leaves["waiter"], 1 if cancel else 6),
                ):
                    info = await engine.diagnostics(run_id)
                    assert info.workflow["quiescent"]
                    assert info.budget["reserved"] == info.budget["unknown"] == 0
                    assert info.budget["spent"] == spent
                expected = ["holder:one", "holder:two"]
                if not cancel:
                    expected += ["waiter:one", "waiter:two"]
                assert sorted(key for key, _ in calls) == expected and peak == 2
                todo, seen = [attached.ref.run_id], set()
                while todo:
                    run_id = todo.pop()
                    assert run_id not in seen
                    seen.add(run_id)
                    info = await engine.diagnostics(run_id)
                    todo.extend(child["run_id"] for child in info.workflow.get("children", []))
                for name, run_id in (
                    ("session", workflow_id(session.ref.key)),
                    ("registry", engine.command_registry_id),
                    *((f"run-{index}", run_id) for index, run_id in enumerate(sorted(seen))),
                ):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json(), encoding="utf-8")
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await host.aclose()
            await engine.aclose()

    asyncio.run(run())


def test_graph_node_executors_and_agent_reads_share_worker_slots(tmp_path):
    async def run():
        from temporalio.client import Client

        from relf_agent.temporal_activities import TemporalRuntime
        from relf_agent.temporal_node_capacity_owner import NodeCapacityOwner

        full, release = asyncio.Event(), asyncio.Event()
        calls = []
        in_flight = peak = 0

        async def invoke(label, *, hold):
            nonlocal in_flight, peak
            calls.append(label)
            in_flight += 1
            peak = max(peak, in_flight)
            try:
                if hold:
                    if in_flight == 2:
                        full.set()
                    await release.wait()
                return label
            finally:
                in_flight -= 1

        class Node:
            identity = {"kind": "mixed-capacity-node", "version": "1"}

            async def execute(self, value, config, context):
                return await invoke(config["label"], hold=True)

        class Model:
            identity = {"kind": "mixed-capacity-model", "version": "1"}

            async def complete(self, messages, tools):
                replies = [m["tool_call_id"] for m in messages if m["role"] == "tool"]
                if replies:
                    return r.ModelResponse(output=replies)
                await full.wait()
                return r.ModelResponse(
                    tool_calls=tuple(
                        r.ToolCall("lookup", {"key": key}, key) for key in ("first", "second")
                    )
                )

        async def lookup(key: str) -> str:
            """Read a fixture key."""
            return await invoke(key, hold=False)

        tools = r.ToolRegistry()
        tools.register_function(lookup, effect="read_only", config={"relf_parallel_safe": True})
        nodes = r.NodeExecutorRegistry()
        nodes.register(r.NodeExecutorSpec("hold", "Hold a slot.", effect="read_only"), Node())
        runtime = TemporalRuntime(
            providers={"default": Model()},
            tools=tools,
            workflow_executors=nodes,
            execution_policy=r.TemporalExecutionPolicy(max_parallel_read_tools=2),
            tool_execution=NodeCapacityOwner(max_calls=2),
        )
        assert runtime.manifest["parallel_read_capacity_protocol"] == 1
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "mixed-tool-capacity-" + uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.orchestration_release,
            scope=r.Scope("mixed-tool-capacity", queue),
            activity_timeout=12,
            drive_timeout=30,
        )
        graph = r.GraphWorkflowSpec(
            "mixed",
            [
                r.GraphNode(label, executor="hold", config={"label": label})
                for label in ("left", "right")
            ]
            + [r.GraphNode("read", agent=r.AgentSpec("lookup", "Lookup.", ("lookup",)))],
            max_concurrency=3,
            output=r.InputMap({key: r.ValueRef(key) for key in ("left", "right", "read")}),
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                submitted = await engine.submit(graph, "go", budget=24, command_id="graph")
                try:
                    async with asyncio.timeout(8):
                        await full.wait()
                        while True:
                            root = await engine.diagnostics(submitted.run_id)
                            reader = next(
                                (
                                    item
                                    for item in root.workflow["children"]
                                    if item["member"] == "read"
                                ),
                                None,
                            )
                            if reader is not None:
                                pending = await waiting_for_capacity(engine, reader["run_id"])
                                if pending is not None:
                                    break
                            await asyncio.sleep(0.04)
                    assert sorted(calls) == ["left", "right"]
                    assert pending.budget["reserved"] == 2 and pending.budget["unknown"] == 0
                finally:
                    full.set()
                    release.set()
                result = await engine.drive(submitted.run_id)
                assert result.state == "succeeded" and result.result == {
                    "left": "left",
                    "right": "right",
                    "read": ["first", "second"],
                }
                root = await engine.diagnostics(submitted.run_id)
                assert root.workflow["quiescent"] and root.budget["spent"] == 6
                assert root.budget["reserved"] == root.budget["unknown"] == 0
                assert sorted(calls) == ["first", "left", "right", "second"] and peak == 2
                for label, run_id in (
                    ("root", submitted.run_id),
                    *((item["member"], item["run_id"]) for item in root.workflow["children"]),
                ):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{label}.json").write_text(history.to_json(), encoding="utf-8")
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(run())
