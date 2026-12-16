"""A registered Worker must not redirect an in-flight write or its recovery."""

import asyncio
from dataclasses import asdict

import pytest

from relf_agent import AgentSpec, EffectObservation, Scope, TemporalRuntime, ToolRegistry, ToolSpec
from relf_agent.temporal_state import TemporalRunState
from relf_agent.types import submission_request

from .test_temporal_engine import Provider


class Journal:
    identity = {"kind": "original-journal", "version": "1"}

    def __init__(self):
        self.intents = {}
        self.acks = []

    async def begin(self, envelope):
        key = envelope.context.effect_key
        if key in self.intents:
            return {"execute": False, "observation": self.intents[key]}
        self.intents[key] = None
        return {"execute": True}

    async def observation(self, envelope):
        return self.intents[envelope.context.effect_key]

    async def received(self, envelope, observation):
        self.intents[envelope.context.effect_key] = observation

    async def acknowledge(self, envelope, observation):
        self.acks.append(envelope.context.effect_key)


class Executor:
    identity = {"kind": "business", "version": "1"}

    def __init__(self):
        self.writes, self.queries = [], []

    async def execute(self, envelope):
        self.writes.append(envelope.context.effect_key)
        return EffectObservation("written")

    async def reconcile(self, envelope):
        self.queries.append(envelope.context.effect_key)
        return EffectObservation("confirmed", "business-query")


def authorize(*args):
    return None


def worker(journal, executor):
    tools = ToolRegistry()
    tools.register(
        ToolSpec("write", "Write", {"type": "object"}, effect="queryable_write"),
        unused,
    )
    return TemporalRuntime(
        providers={"default": Provider()},
        tools=tools,
        tool_executor=executor,
        journal=journal,
        policy=authorize,
        policy_identity={"kind": "test-policy", "version": "1"},
    )


async def unused(arguments, context):
    raise AssertionError("Registered executor owns dispatch")


def operation(runtime):
    state = TemporalRunState(
        "run",
        asdict(Scope()),
        "submit",
        submission_request(AgentSpec("a", "write", tools=("write",)), "hi", budget=3),
        runtime.manifest,
    )
    model, _ = state.next_operation()
    state.accept_model(
        model["id"],
        {
            "ok": True,
            "output": None,
            "tool_calls": [{"name": "write", "arguments": {}, "call_id": "c"}],
            "usage": None,
        },
    )
    action, request = state.next_operation()
    return state, action, request


async def query(runtime, state, action, command):
    state.command(
        command,
        {"kind": "reconcile", "scope": asdict(Scope()), "action_id": action["id"], "query": True},
    )
    response = await runtime.reconcile_tool(state.envelope(state.reconcile_requests.pop(0)))
    if response["ok"]:
        state.accept_tool(action["id"], response, reconciled=True)
    return response


async def verify_recovery(runtime, state, action, expected):
    key = action["effect_key"]
    assert action["status"] == "outcome_unknown" and state.budget["unknown"] == 1
    assert state.pending_acks == []
    response = await query(runtime, state, action, "retry")
    assert response["ok"] and action["status"] == "completed"
    assert action["result"] == expected and state.budget["unknown"] == 0
    (evidence,) = state.pending_acks
    assert evidence["effect_key"] == key
    assert await runtime.acknowledge_evidence(evidence) == {"ok": True}
    assert runtime.journal.acks == [key]
    assert runtime.executor.writes == []


@pytest.mark.parametrize("change", ["executor", "journal", "policy", "method"])
def test_query_rechecks_original_ports_after_journal_read(change):
    async def run():
        started, resume = asyncio.Event(), asyncio.Event()

        class PausedJournal(Journal):
            async def observation(self, envelope):
                started.set()
                await resume.wait()
                return await super().observation(envelope)

        journal, executor, replacement = PausedJournal(), Executor(), Executor()
        runtime = worker(journal, executor)
        state, action, request = operation(runtime)
        envelope, _ = runtime._envelope(request)
        await journal.begin(envelope)
        state.operation_unknown(action["id"], "activity_timeout")
        pending = asyncio.create_task(query(runtime, state, action, "query"))
        await asyncio.wait_for(started.wait(), 1)
        if change == "executor":
            runtime.executor = replacement
        elif change == "journal":
            runtime.journal = Journal()
        elif change == "policy":
            runtime.policy = None
        else:
            executor.reconcile = replacement.reconcile
        resume.set()
        response = await pending
        assert response == {"ok": False, "code": "definition_mismatch", "dispatched": False}
        assert executor.queries == replacement.queries == []
        assert journal.intents == {action["effect_key"]: None}
        restored = worker(journal, Executor())
        await verify_recovery(restored, state, action, "confirmed")
        assert restored.executor.queries == [action["effect_key"]]

    asyncio.run(run())


@pytest.mark.parametrize("change", ["remove", "replace"])
@pytest.mark.parametrize("selected", [False, True])
def test_write_receipt_stays_in_original_journal_and_recovers_once(change, selected):
    from relf_agent.temporal_bindings import selected_runtime

    async def run():
        started, resume = asyncio.Event(), asyncio.Event()

        class PausedExecutor(Executor):
            async def execute(self, envelope):
                result = await super().execute(envelope)
                started.set()
                await resume.wait()
                return result

        journal, replacement, executor = Journal(), Journal(), PausedExecutor()
        runtime = worker(journal, executor)
        state, action, request = operation(runtime)
        dispatch = selected_runtime(runtime, request) if selected else runtime
        task = asyncio.create_task(dispatch.execute_tool(request))
        await asyncio.wait_for(started.wait(), 1)
        runtime.journal = None if change == "remove" else replacement
        resume.set()
        result = await task
        state.accept_tool(action["id"], result)
        assert not result["ok"] and result["dispatched"]
        assert journal.intents[action["effect_key"]].result == "written"
        assert not replacement.intents
        restored = worker(journal, Executor())
        await verify_recovery(restored, state, action, "written")
        assert executor.writes == [action["effect_key"]]
        assert not restored.executor.queries

    asyncio.run(run())


def test_identity_drift_while_storing_receipt_does_not_confirm_effect():
    async def run():
        class ChangedJournal(Journal):
            async def received(self, envelope, observation):
                await super().received(envelope, observation)
                self.identity = {"kind": "another-journal", "version": "1"}

        journal, executor = ChangedJournal(), Executor()
        runtime = worker(journal, executor)
        state, action, request = operation(runtime)
        response = await runtime.execute_tool(request)
        assert response == {"ok": False, "code": "definition_mismatch", "dispatched": True}
        state.accept_tool(action["id"], response)
        assert state.budget["unknown"] == 1 and state.pending_acks == []
        assert executor.writes == [action["effect_key"]]

    asyncio.run(run())


def test_begin_does_not_adopt_a_cached_receipt_from_a_changed_journal():
    async def run():
        class ChangedJournal(Journal):
            async def begin(self, envelope):
                begun = await super().begin(envelope)
                if not begun["execute"]:
                    self.identity = {"kind": "another-journal", "version": "1"}
                return begun

        journal, executor = ChangedJournal(), Executor()
        runtime = worker(journal, executor)
        state, action, request = operation(runtime)
        assert (await runtime.execute_tool(request))["ok"]
        # The first Activity result never reached History.
        response = await runtime.execute_tool(request)
        assert response == {"ok": False, "code": "definition_mismatch", "dispatched": True}
        state.accept_tool(action["id"], response)
        assert executor.writes == [action["effect_key"]]
        journal.identity = Journal.identity
        await verify_recovery(worker(journal, Executor()), state, action, "written")

    asyncio.run(run())


def test_acknowledgement_rechecks_the_original_journal_before_confirming():
    async def run():
        class ChangedJournal(Journal):
            async def acknowledge(self, envelope, observation):
                await super().acknowledge(envelope, observation)
                self.identity = {"kind": "another-journal", "version": "1"}

        journal, executor = ChangedJournal(), Executor()
        runtime = worker(journal, executor)
        state, action, request = operation(runtime)
        state.accept_tool(action["id"], await runtime.execute_tool(request))
        (evidence,) = state.pending_acks
        response = await runtime.acknowledge_evidence(evidence)
        assert response == {"ok": False, "code": "definition_mismatch"}
        assert journal.acks == executor.writes == [action["effect_key"]]

    asyncio.run(run())
