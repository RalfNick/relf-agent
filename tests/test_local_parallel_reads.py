import asyncio
import json

import pytest

from relf_agent import (
    AgentSpec,
    DynamicWorkflowSpec,
    LocalEngine,
    LocalExecutionPolicy,
    ModelResponse,
    Runtime,
    SQLiteMemory,
    TeamSpec,
    ToolCall,
    ToolRegistry,
    ToolSpec,
    WorkflowSpec,
)
from relf_agent.errors import SessionBusy, ValidationError
from relf_agent.storage import SQLiteStore

SCHEMA = {"type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"]}


class LookupModel:
    identity = {"kind": "lookup-batch-fixture", "version": "1"}

    def __init__(self, keys, *, tool="lookup"):
        self.keys = keys
        self.tool = tool
        self.calls = 0

    async def complete(self, messages, tools):
        self.calls += 1
        results = [msg["tool_call_id"] for msg in messages if msg["role"] == "tool"]
        if results:
            return ModelResponse(output=results)
        return ModelResponse(
            tool_calls=tuple(ToolCall(self.tool, {"key": key}, key) for key in self.keys)
        )


def runtime(path, model, handler, *, concurrency=2, safe=True, approval=False):
    registry = ToolRegistry()
    registry.register(
        ToolSpec(
            "lookup",
            "Look up a test key.",
            SCHEMA,
            requires_approval=approval,
            config={"relf_parallel_safe": safe},
        ),
        handler,
    )
    return LocalEngine(
        SQLiteStore(path),
        providers={"default": model},
        tools=registry,
        execution_policy=LocalExecutionPolicy(max_parallel_read_tools=concurrency),
    )


def test_overlapping_reads_use_original_action_order_after_completion(tmp_path):
    async def run():
        first_started, second_finished = asyncio.Event(), asyncio.Event()

        async def read(args, context):
            if args["key"] == "first":
                first_started.set()
                await second_finished.wait()
            else:
                await first_started.wait()
                second_finished.set()
            return args["key"]

        model = LookupModel(("first", "second"))
        with runtime(tmp_path / "runs.sqlite", model, read) as engine:
            receipt = engine.submit(
                AgentSpec("a", "Look up both.", ("lookup",)), "go", command_id="s"
            )
            done = await asyncio.wait_for(engine.drive(receipt.run_id), 3)
            assert done.state == "succeeded" and done.result == ["first", "second"]
            record = engine.store.run(receipt.run_id)
            actions = [a for a in record["actions"] if a["kind"] == "tool"]
            lookup_ids = [a["id"] for a in actions]
            events = engine.events(receipt.run_id)
            arrivals = [e.data["action_id"] for e in events if e.kind == "tool_receipt_recorded"]
            assert arrivals == list(reversed(lookup_ids))
            assert engine.store.budget(receipt.run_id) == {"limit": 32, "held": 0, "spent": 4}

    asyncio.run(run())


def test_out_of_order_receipt_survives_close_without_reissuing_its_read(tmp_path):
    async def run():
        calls = []
        second_completed = asyncio.Event()

        async def read(args, context):
            key = args["key"]
            calls.append(key)
            if key == "first" and calls.count(key) == 1:
                await second_completed.wait()
                raise RuntimeError("temporary read failure")
            if key == "second":
                second_completed.set()
            return key

        model = LookupModel(("first", "second"))
        path = tmp_path / "runs.sqlite"
        with runtime(path, model, read) as engine:
            receipt = engine.submit(
                AgentSpec("a", "Look up both.", ("lookup",)), "go", command_id="s"
            )
            stopped = await asyncio.wait_for(engine.drive(receipt.run_id), 3)
            assert stopped.state == "waiting_reconciliation"
            tools = [a for a in engine.store.run(receipt.run_id)["actions"] if a["kind"] == "tool"]
            assert [a["status"] for a in tools] == ["outcome_unknown", "receipt_received"]
            assert model.calls == 1

        with runtime(path, model, read) as engine:
            done = await asyncio.wait_for(engine.drive(receipt.run_id), 3)
            assert done.state == "succeeded" and done.result == ["first", "second"]
            assert calls == ["first", "second", "first"]
            assert model.calls == 2

    asyncio.run(run())


@pytest.mark.parametrize("cancel", [False, True], ids=["approve", "cancel"])
def test_sequence_session_adopts_parallel_reads_before_advancing(tmp_path, cancel):
    async def run():
        started, returned, approvals, next_step = [], [], [], []
        both_started = asyncio.Event()
        release_reads = asyncio.Event()
        second_returned = asyncio.Event()

        async def lookup(args, context):
            key = args["key"]
            started.append(key)
            if len(started) == 2:
                both_started.set()
            await release_reads.wait()
            if key == "first":
                await second_returned.wait()
            returned.append(key)
            if key == "second":
                second_returned.set()
            return key

        async def review(args, context):
            approvals.append(context.action_id)
            return "approved"

        class Model:
            identity = {"kind": "sequence-local-lookup-fixture", "version": "1"}

            async def complete(self, messages, tools):
                task = messages[1]["content"]
                if messages[0]["content"] == "Summarize.":
                    next_step.append(task)
                    return ModelResponse(output=json.loads(task))
                if task == "follow up":
                    return ModelResponse(output=["follow up"])
                results = [m["tool_call_id"] for m in messages if m["role"] == "tool"]
                if results:
                    assert results == ["first", "second", "review"]
                    return ModelResponse(output=results)
                return ModelResponse(
                    tool_calls=(
                        ToolCall("lookup", {"key": "first"}, "first"),
                        ToolCall("lookup", {"key": "second"}, "second"),
                        ToolCall("review", {}, "review"),
                    )
                )

        def host():
            registry = ToolRegistry()
            registry.register(
                ToolSpec("lookup", "Lookup.", SCHEMA, config={"relf_parallel_safe": True}), lookup
            )
            registry.register(
                ToolSpec("review", "Review.", {"type": "object"}, requires_approval=True), review
            )
            store = SQLiteStore(tmp_path / "runs.sqlite")
            return Runtime(
                LocalEngine(
                    store,
                    providers={"default": Model()},
                    tools=registry,
                    session_store=SQLiteMemory(store),
                    execution_policy=LocalExecutionPolicy(max_parallel_read_tools=2),
                ),
                owned=True,
            )

        definition = WorkflowSpec(
            "sequence",
            (
                AgentSpec("lookup", "Lookup.", ("lookup", "review")),
                AgentSpec("finish", "Summarize."),
            ),
        )
        async with host() as runtime:
            session = await runtime.open_session(definition, "chat", command_id="open")
            turn = await session.submit("go", command_id="turn")
            try:
                await asyncio.wait_for(both_started.wait(), 3)
                if cancel:
                    receipt = await turn.cancel(command_id="cancel")
                    assert await turn.cancel(command_id="cancel") == receipt
                    assert (await turn.status()).state == "cancelling"
                with pytest.raises(SessionBusy):
                    await session.submit("later", command_id="busy")
            finally:
                release_reads.set()
                if not both_started.is_set():
                    second_returned.set()
            before = await turn.wait(wait_timeout=5, terminal_only=cancel)
            assert before.snapshot.state == ("cancelled" if cancel else "waiting_approval")
            assert approvals == next_step == []

        async with host() as runtime:
            attached = runtime.attach_session(session.ref)
            assert (await attached.submit("go", command_id="turn")).turn == turn.turn
            original = runtime.attach(turn.ref)
            if not cancel:
                (pending,) = await original.pending()
                target = (pending["action_id"], pending["digest"])
                receipt = await original.approve(*target, command_id="approve")
                assert await original.approve(*target, command_id="approve") == receipt
                done = await original.wait(wait_timeout=5, terminal_only=True)
                assert done.snapshot.state == "succeeded"
                assert done.snapshot.result == ["first", "second", "review"]
                assert len(next_step) == 1 and approvals == [target[0]]
            else:
                assert (await original.status()).state == "cancelled"
                assert approvals == next_step == []
            assert sorted(started) == ["first", "second"] and returned == ["second", "first"]
            assert runtime.engine.store.budget(turn.ref.run_id)["held"] == 0
            following = await attached.submit("follow up", command_id="following")
            assert following.turn.turn_seq == 2
            assert (await following.wait(wait_timeout=5)).snapshot.result == ["follow up"]

    asyncio.run(run())


@pytest.mark.parametrize("composite", [False, True], ids=["team", "dag-team"])
@pytest.mark.parametrize("cancel", [False, True], ids=["approve", "cancel"])
def test_parent_controls_original_nested_sequence_with_parallel_reads(tmp_path, composite, cancel):
    async def run():
        reads, returned, reviews, finishes = [], [], [], []
        both_started, first_released, second_ended = (
            asyncio.Event(),
            asyncio.Event(),
            asyncio.Event(),
        )

        async def lookup(args, context):
            key = args["key"]
            reads.append((key, context.run_id))
            if len(reads) == 2:
                both_started.set()
            await first_released.wait()
            if key == "first":
                await second_ended.wait()
            returned.append(key)
            if key == "second":
                second_ended.set()
            return key

        async def review(args, context):
            reviews.append((context.run_id, context.action_id))
            return "ok"

        class Model:
            identity = {"kind": "nested-local-parallel-read-fixture", "version": "1"}

            async def complete(self, messages, tools):
                if messages[0]["content"] == "Finish":
                    value = json.loads(messages[1]["content"])
                    finishes.append(value)
                    return ModelResponse(output=value)
                ordered = [m["tool_call_id"] for m in messages if m["role"] == "tool"]
                if ordered:
                    assert ordered == ["first", "second", "review"]
                    return ModelResponse(output=ordered)
                return ModelResponse(
                    tool_calls=(
                        ToolCall("lookup", {"key": "first"}, "first"),
                        ToolCall("lookup", {"key": "second"}, "second"),
                        ToolCall("review", {}, "review"),
                    )
                )

        registry = ToolRegistry()
        registry.register(
            ToolSpec("lookup", "Lookup.", SCHEMA, config={"relf_parallel_safe": True}), lookup
        )
        registry.register(
            ToolSpec("review", "Review.", {"type": "object"}, requires_approval=True), review
        )

        def host():
            store = SQLiteStore(tmp_path / "nested.sqlite")
            return Runtime(
                LocalEngine(
                    store,
                    providers={"default": Model()},
                    tools=registry,
                    session_store=SQLiteMemory(store),
                    execution_policy=LocalExecutionPolicy(max_parallel_read_tools=2),
                ),
                owned=True,
            )

        sequence = WorkflowSpec(
            "sequence",
            (
                AgentSpec("read", "Read", ("lookup", "review")),
                AgentSpec("finish", "Finish"),
            ),
        )
        team = TeamSpec("team", {"sequence": sequence}, child_budget=8)
        definition = (
            DynamicWorkflowSpec("dag", {"team": team}, plan_mode="dag", child_budget=8)
            if composite
            else team
        )
        async with host() as runtime:
            session = await runtime.open_session(definition, "test", command_id="open")
            parent = await session.submit("go", command_id="parent", budget=8)
            try:
                await asyncio.wait_for(both_started.wait(), 3)
                leaf_id = reads[0][1]
                assert sorted(reads) == [("first", leaf_id), ("second", leaf_id)]
                assert runtime.engine.store.budget(parent.ref.run_id)["held"] == 8
                if cancel:
                    receipt = await parent.cancel(command_id="cancel")
                    assert await parent.cancel(command_id="cancel") == receipt
                    assert runtime.engine.status(leaf_id).state == "cancelling"
                    assert (await session.status()).busy
            finally:
                first_released.set()
                if not both_started.is_set():
                    second_ended.set()
            before = await parent.wait(wait_timeout=5, terminal_only=cancel)
            assert before.snapshot.state == ("cancelled" if cancel else "waiting_approval")
            assert returned == ["second", "first"] and reviews == finishes == []

        async with host() as runtime:
            session = runtime.attach_session(session.ref)
            assert (await session.submit("go", command_id="parent", budget=8)).turn == parent.turn
            original = runtime.attach(parent.ref)
            if cancel:
                assert (await original.status()).state == "cancelled"
                assert runtime.engine.status(leaf_id).state == "cancelled"
                assert reviews == finishes == []
            else:
                (pending,) = await original.pending()
                assert pending["ref"]["run_id"] == leaf_id
                owner = runtime.attach(runtime.reference(leaf_id))
                target = (pending["action_id"], pending["digest"])
                receipt = await owner.approve(*target, command_id="approve")
                assert await owner.approve(*target, command_id="approve") == receipt
                assert (
                    await original.wait(wait_timeout=5, terminal_only=True)
                ).snapshot.state == "succeeded"
                assert finishes == [["first", "second", "review"]]
                assert reviews == [(leaf_id, target[0])]
            assert runtime.engine.store.budget(leaf_id)["held"] == 0
            assert runtime.engine.store.budget(parent.ref.run_id) == {
                "limit": 8,
                "held": 0,
                "spent": 3 if cancel else 6,
            }
            assert not (await session.status()).busy
            assert len(reads) == 2

    asyncio.run(run())


def test_cancel_drains_current_wave_and_does_not_start_next_read(tmp_path):
    async def run():
        calls = []
        both_started, stop_reads = asyncio.Event(), asyncio.Event()

        async def read(args, context):
            calls.append(args["key"])
            if len(calls) == 2:
                both_started.set()
            await stop_reads.wait()
            return args["key"]

        model = LookupModel(("first", "second", "third"))
        with runtime(tmp_path / "runs.sqlite", model, read) as engine:
            receipt = engine.submit(
                AgentSpec("a", "Look up three.", ("lookup",)), "go", command_id="s"
            )
            driving = asyncio.create_task(engine.drive(receipt.run_id))
            try:
                await asyncio.wait_for(both_started.wait(), 3)
                engine.cancel(receipt.run_id, command_id="cancel")
                assert engine.status(receipt.run_id).state == "cancelling"
                with pytest.raises(ValidationError, match="Finish active"):
                    engine.close()
            finally:
                stop_reads.set()
                done = await asyncio.wait_for(driving, 3)
            assert done.state == "cancelled"
            assert calls == ["first", "second"] and model.calls == 1
            assert engine.store.budget(receipt.run_id)["held"] == 0

    asyncio.run(run())


def test_approval_still_blocks_each_read(tmp_path):
    async def run():
        calls = []

        async def read(args, context):
            calls.append(args["key"])
            return args["key"]

        with runtime(
            tmp_path / "runs.sqlite",
            LookupModel(("first", "second")),
            read,
            safe=False,
            approval=True,
        ) as engine:
            receipt = engine.submit(
                AgentSpec("a", "Look up both.", ("lookup",)), "go", command_id="s"
            )
            stopped = await engine.drive(receipt.run_id)
            assert stopped.state == "waiting_approval" and calls == []
            target = stopped.pending[0]
            engine.approve(
                receipt.run_id, target["action_id"], target["digest"], command_id="approve"
            )
            stopped = await engine.drive(receipt.run_id)
            assert stopped.state == "waiting_approval" and calls == ["first"]

    asyncio.run(run())


@pytest.mark.parametrize("cancelled", [False, True])
def test_one_read_fails_while_peer_is_still_running(tmp_path, monkeypatch, cancelled):
    async def run():
        both_started, fail, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
        unknown = asyncio.Event()

        async def read(args, context):
            if args["key"] == "first":
                await fail.wait()
                raise RuntimeError("unknown read outcome")
            both_started.set()
            await finish.wait()
            return args["key"]

        with runtime(tmp_path / "runs.sqlite", LookupModel(("first", "second")), read) as engine:
            original_emit = engine.store.emit

            def emit(run_id, kind, data=None):
                result = original_emit(run_id, kind, data)
                if kind == "effect_unknown":
                    unknown.set()
                return result

            monkeypatch.setattr(engine.store, "emit", emit)
            receipt = engine.submit(
                AgentSpec("a", "Look up both.", ("lookup",)), "go", command_id="s"
            )
            driving = asyncio.create_task(engine.drive(receipt.run_id))
            try:
                await asyncio.wait_for(both_started.wait(), 3)
                if cancelled:
                    engine.cancel(receipt.run_id, command_id="cancel")
                fail.set()
                await asyncio.wait_for(unknown.wait(), 3)
                assert engine.status(receipt.run_id).state == (
                    "cancelling" if cancelled else "running"
                )
            finally:
                finish.set()
                done = await asyncio.wait_for(driving, 3)
            assert done.state == ("cancelled" if cancelled else "waiting_reconciliation")

    asyncio.run(run())
