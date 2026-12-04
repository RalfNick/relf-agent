import asyncio
from dataclasses import asdict

import pytest

from relf_agent import (
    AgentSpec,
    Scope,
    TemporalExecutionPolicy,
    ToolExecutionOwner,
    ToolRegistry,
    ToolSpec,
    WorkflowSpec,
)
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.temporal_activities import TemporalRuntime
from relf_agent.temporal_journal import PostgresEffectJournal
from relf_agent.temporal_state import TemporalRunState, validate_manifest
from relf_agent.types import digest, submission_request
from tests.test_local_parallel_reads import SCHEMA, LookupModel
from tests.test_temporal_managed_context import completed
from tests.test_temporal_tool_execution import admission, proof


async def make_state(
    keys=("one", "two", "three"), *, width=2, budget=16, sequence=False, legacy=False
):
    async def lookup(args, context):
        return args["key"]

    tools = ToolRegistry()
    tools.register(
        ToolSpec("lookup", "Lookup.", SCHEMA, config={"relf_parallel_safe": True}), lookup
    )
    runtime = TemporalRuntime(
        providers={"default": LookupModel(keys)},
        tools=tools,
        execution_policy=TemporalExecutionPolicy(max_parallel_read_tools=width),
        tool_execution=ToolExecutionOwner(version="parallel-reads-1", max_calls=width)
        if legacy
        else None,
    )
    step = AgentSpec("lookup", "Read.", ("lookup",))
    definition = WorkflowSpec("sequence", (step, step)) if sequence else step
    state = TemporalRunState(
        "run",
        asdict(Scope()),
        "s",
        submission_request(definition, "go", budget=budget),
        runtime.manifest,
    )
    action, request = state.next_operation()
    state.accept_model(action["id"], await completed(runtime, state, request))
    return state


def test_parallel_read_actions_keep_independent_admissions_and_result_order():
    from relf_agent.temporal_parallel_reads import accept, expand

    async def run():
        state = await make_state()
        first, request = state.next_operation()
        wave = expand(state, first, request)
        assert len(wave) == 2 and state.budget["reserved"] == 2
        assert not state.quiescent
        for index, (action, envelope) in enumerate(reversed(wave)):
            proof = {
                "scope": state.scope,
                "action_id": action["id"],
                "run_id": state.run_id,
                "release_digest": state.release_digest,
                "execution_epoch": state.epoch,
                "request_digest": digest(envelope),
                "invocation_id": f"{index:032x}",
            }
            assert state.admit_tool_dispatch(proof)["allowed"]
            state.tool_execution_ended({k: v for k, v in proof.items() if k != "run_id"})
        accept(state, wave, [{"ok": True, "result": 1}, {"ok": True, "result": 2}])
        assert [m["tool_call_id"] for m in state.messages if m["role"] == "tool"] == ["one", "two"]
        assert state.budget["reserved"] == 0 and state.budget["spent"] == 3
        action, _ = state.next_operation()
        assert action["call_id"] == "three"

    asyncio.run(run())


def test_sequence_batches_stay_in_one_node_and_require_the_workflow_patch():
    from relf_agent.temporal_parallel_reads import accept, expand

    async def run():
        old = await make_state(keys=("one", "two"), sequence=True)
        first, request = old.next_operation()
        assert expand(old, first, request) == ()
        assert old.budget["reserved"] == 1

        current = await make_state(keys=("one", "two"), sequence=True)
        current.parallel_read_sequence = True
        first, request = current.next_operation()
        wave = expand(current, first, request)
        assert [(action["node"], action["call_id"]) for action, _ in wave] == [
            (0, "one"),
            (0, "two"),
        ]
        accept(current, wave, [{"ok": True, "result": 1}, {"ok": True, "result": 2}])
        assert current.budget["reserved"] == 0
        assert [m["tool_call_id"] for m in current.messages if m["role"] == "tool"] == [
            "one",
            "two",
        ]
        assert current.node == 0

    asyncio.run(run())


def test_batch_does_not_overtake_unknown_receipt():
    from relf_agent.temporal_parallel_reads import accept, adopt, expand

    async def run():
        state = await make_state(keys=("one", "two"))
        first, request = state.next_operation()
        wave = expand(state, first, request)
        assert state.admit_tool_dispatch(admission(request))["allowed"]
        accept(state, wave, [None, {"ok": True, "result": 2}])
        second = wave[1][0]
        assert state.state == "waiting_reconciliation"
        assert second["status"] == "receipt_received"
        assert not any(message["role"] == "tool" for message in state.messages)
        state.accept_tool(first["id"], {"ok": True, "result": 1}, reconciled=True)
        adopt(state)
        assert [m["tool_call_id"] for m in state.messages if m["role"] == "tool"] == ["one", "two"]
        assert state.budget["reserved"] == state.budget["unknown"] == 0

    asyncio.run(run())


def test_capacity_wait_preserves_later_receipt_and_uses_new_transport_for_same_attempt():
    from relf_agent.temporal_node_capacity import begin_window, delay, refusal, resume, transport_id
    from relf_agent.temporal_parallel_reads import accept, adopt, expand

    async def run():
        state = await make_state(keys=("one", "two"))
        first, request = state.next_operation()
        wave = expand(state, first, request)
        second, later = wave[1]
        for action, _ in wave:
            begin_window(state, action, now=10.0, total_seconds=3.0)
        assert state.admit_tool_dispatch(admission(later))["allowed"]
        accept(state, wave, [refusal(request), {"ok": True, "result": "known"}])
        assert first["node_capacity"]["phase"] == "waiting"
        assert second["status"] == "receipt_received"
        assert not any(message["role"] == "tool" for message in state.messages)
        assert state.budget["reserved"] == 2 and state.budget["unknown"] == 0
        assert delay(state, now=10.0) > 0
        assert resume(state, now=10.2)
        original_attempt = first["attempts"][0]["id"]
        retried, envelope = state.next_operation()
        assert retried is first
        assert transport_id(first) == original_attempt + ":capacity:1"
        assert state.budget["reserved"] == 2
        with pytest.raises(DefinitionMismatch):
            state.admit_tool_dispatch(admission(request, "b" * 32))
        assert state.admit_tool_dispatch(admission(envelope, "b" * 32))["allowed"]
        state.tool_execution_ended(proof(envelope, "b" * 32))
        state.accept_tool(first["id"], {"ok": True, "result": "first"})
        adopt(state)
        assert [m["tool_call_id"] for m in state.messages if m["role"] == "tool"] == ["one", "two"]
        assert state.budget["reserved"] == state.budget["unknown"] == 0
        assert len(first["attempts"]) == len(second["attempts"]) == 1
        assert state.next_operation() is None
        state.tool_execution_ended(proof(later))
        assert state.next_operation()[0]["kind"] == "model"

    asyncio.run(run())


def test_expired_capacity_wave_retires_every_fenced_reservation():
    from relf_agent.temporal_node_capacity import begin_window, refusal, resume, waiting
    from relf_agent.temporal_parallel_reads import accept, expand

    async def run():
        state = await make_state(keys=("one", "two"))
        first, request = state.next_operation()
        wave = expand(state, first, request)
        second = wave[1][0]
        for action, _ in wave:
            begin_window(state, action, now=10.0, total_seconds=1.0)
        accept(state, wave, [refusal(envelope) for _, envelope in wave])
        assert waiting(state) is first and state.budget["reserved"] == 2
        resume(state, now=11.0)
        assert state.state == "failed" and state.error == {"code": "node_capacity_timeout"}
        assert waiting(state) is second
        resume(state, now=11.0)
        assert waiting(state) is None and state.quiescent
        assert state.budget["reserved"] == state.budget["unknown"] == 0
        assert state.budget["spent"] == 1  # Only the producing model ran.

    asyncio.run(run())


def test_temporal_read_parallelism_keeps_old_identity_and_requires_original_ownership():
    with pytest.raises(ValidationError):
        TemporalExecutionPolicy(max_parallel_read_tools=True)
    assert "max_parallel_read_tools" not in TemporalExecutionPolicy().identity
    state = asyncio.run(make_state())
    manifest = {**state.manifest, "parallel_read_tools": ["unregistered"]}
    with pytest.raises(DefinitionMismatch):
        validate_manifest(manifest)
    legacy = asyncio.run(make_state(legacy=True))
    assert "parallel_read_capacity_protocol" not in legacy.manifest
    assert legacy.manifest["parallel_read_tools"] == ["lookup"]
    assert "node_capacity_ordinal" not in legacy.next_operation()[1]
    with pytest.raises(DefinitionMismatch):
        validate_manifest({**legacy.manifest, "parallel_read_capacity_protocol": 1})


def test_parallel_reads_accept_known_postgres_journal_and_keep_custom_journal_serial():
    class Connection:
        autocommit = True

        def cursor(self):
            raise AssertionError("release assembly does not read PostgreSQL")

        def transaction(self):
            raise AssertionError("release assembly does not open a transaction")

        async def close(self):
            pass

    class CustomJournal(PostgresEffectJournal):
        pass

    async def read(args, context):
        return args["key"]

    tools = ToolRegistry()
    tools.register(ToolSpec("lookup", "Lookup.", SCHEMA, config={"relf_parallel_safe": True}), read)
    options = {"providers": {"default": LookupModel(("one", "two"))}, "tools": tools}
    known = PostgresEffectJournal(Connection())
    policy = TemporalExecutionPolicy(max_parallel_read_tools=2)
    runtime = TemporalRuntime(**options, journal=known, execution_policy=policy)
    manifest = runtime.manifest
    assert manifest["effect_journal"] == known.identity
    assert manifest["parallel_read_tools"] == ["lookup"]
    assert manifest["parallel_read_capacity_protocol"] == 1
    assert manifest["tool_execution_protocol"]["owner"]["max_calls"] == 2
    assert validate_manifest(manifest) == manifest
    with pytest.raises(DefinitionMismatch):
        validate_manifest({**manifest, "effect_journal": {"kind": "unknown", "version": "1"}})

    custom = TemporalRuntime(
        **options, journal=CustomJournal(Connection()), execution_policy=policy
    )
    assert "parallel_read_tools" not in custom.manifest
    assert "tool_execution_protocol" not in custom.manifest
    default = TemporalRuntime(**options, journal=known)
    assert "parallel_read_tools" not in default.manifest
    assert "tool_execution_protocol" not in default.manifest
