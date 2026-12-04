"""Graph and orchestration entry inputs are validated before accepting a Run."""

import asyncio
import json
import os

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError
from relf_agent.types import submission_request

SCHEMA = {
    "type": "object",
    "required": ["amount"],
    "properties": {"amount": {"$ref": "#/$defs/amount"}},
    "additionalProperties": False,
    "$defs": {"amount": {"type": "integer"}},
}


class Provider:
    identity = {"kind": "workflow-input-fixture", "version": "1"}

    def __init__(self):
        self.calls = 0

    async def complete(self, messages, tools):
        self.calls += 1
        return r.ModelResponse("done")


def definition(kind, schema=SCHEMA):
    if kind in {"agent", "sequence"}:
        worker = r.AgentSpec("worker", "Complete the task", input_schema=schema)
        return worker if kind == "agent" else r.WorkflowSpec("typed", (worker,))
    worker = r.AgentSpec("worker", "Complete the task")
    if kind == "graph":
        return r.GraphWorkflowSpec(
            "typed", [r.GraphNode("worker", agent=worker)], input_schema=schema
        )
    if kind == "team":
        return r.TeamSpec("typed", {"worker": worker}, input_schema=schema)
    return r.DynamicWorkflowSpec("typed", {"worker": worker}, plan_mode="dag", input_schema=schema)


@pytest.mark.parametrize("kind", ["graph", "team", "dynamic"])
def test_schema_is_detached_and_opt_in(kind):
    schema = {"type": "integer"}
    spec = definition(kind, schema)
    schema["type"] = "string"
    assert spec.to_dict()["input_schema"] == {"type": "integer"}
    assert type(spec).from_dict(spec.to_dict()).to_dict() == spec.to_dict()
    assert "input_schema" not in definition(kind, None).to_dict()
    assert definition(kind, False).to_dict()["input_schema"] is False
    with pytest.raises(ValidationError, match="input Schema"):
        definition(kind, {"type": "invalid"})


def test_static_plan_retains_the_schema_in_its_identity():
    compiler = r.StaticWorkflowCompiler()
    typed = compiler.compile(definition("graph"))
    untyped = compiler.compile(definition("graph", None))
    assert typed.identity != untyped.identity
    spec = r.GraphWorkflowSpec.from_plan(typed)
    assert spec.to_dict() == definition("graph").to_dict()
    assert compiler.compile(spec).identity == typed.identity


def test_agent_schema_is_detached_and_only_encoded_when_declared(tmp_path):
    from relf_agent.runtime_config import load_spec
    from relf_agent.spec_codec import decode_spec, encode_spec

    schema = {"type": "integer"}
    spec = definition("agent", schema)
    schema["type"] = "string"
    assert encode_spec(spec)["input_schema"] == {"type": "integer"}
    assert decode_spec(encode_spec(spec)) == spec
    assert "input_schema" not in encode_spec(definition("agent", None))
    assert encode_spec(definition("agent", False))["input_schema"] is False
    with pytest.raises(ValidationError, match="input Schema"):
        definition("agent", {"type": "invalid"})
    bound = r.AgentDefinition(spec)
    path = tmp_path / "agent.json"
    path.write_text(json.dumps(bound.to_dict()), encoding="utf-8")
    assert load_spec(path).spec == spec


@pytest.mark.parametrize("kind", ["graph", "team", "dynamic"])
def test_config_loader_retains_the_input_schema(tmp_path, kind):
    from relf_agent.runtime_config import load_spec

    path = tmp_path / "workflow.json"
    spec = definition(kind)
    path.write_text(json.dumps(spec.to_dict()), encoding="utf-8")
    assert load_spec(path).to_dict() == spec.to_dict()


@pytest.mark.parametrize("kind", ["agent", "graph"])
def test_no_external_schema_retrieval(tmp_path, kind):
    spec = definition(kind, {"$ref": "https://example.invalid/amount"})
    with (
        r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"), providers={}, tools=r.ToolRegistry()
        ) as host,
        pytest.raises(ValidationError, match="fixed resources"),
    ):
        host.submit(spec, 1, command_id="no-network")


@pytest.mark.parametrize("kind", ["agent", "sequence", "graph"])
def test_temporal_nested_workflow_checks_bound_input_before_child_escrow(kind):
    from .test_temporal_composites import state

    parent = state(r.TeamSpec("outer", {"worker": definition(kind)}))
    with pytest.raises(ValidationError, match="(?:Agent|Workflow) input"):
        parent.accept_selection(
            r.TeamSelection([r.ChildCall("work", "worker", {"amount": "bad"})]).to_dict()
        )
        parent.next_calls()
    assert not parent.children
    assert parent.budget["reserved"] == 0


def test_local_invalid_member_input_does_not_leave_child_escrow(tmp_path):
    provider = Provider()
    spec = r.TeamSpec("outer", {"worker": definition("agent")})
    with r.LocalEngine(
        r.SQLiteStore(tmp_path / "runs.sqlite"),
        providers={"default": provider},
        tools=r.ToolRegistry(),
    ) as host:
        accepted = host.submit(spec, {"amount": "bad"}, command_id="run")
        done = asyncio.run(host.drive(accepted.run_id))
        assert done.state == "failed" and done.error["code"] == "validation_error", done
        assert host.diagnostics(accepted.run_id).budget["held"] == 0
    assert provider.calls == 0


def test_local_agent_session_invalid_turn_keeps_command_available_after_reopen(tmp_path):
    provider = Provider()

    def open_runtime():
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "session.sqlite"),
            providers={"default": provider},
            tools=r.ToolRegistry(),
        )
        return r.Runtime(engine, owned=True)

    async def exercise():
        async with open_runtime() as runtime:
            session = await runtime.create_agent(definition("agent")).open_session(
                "typed-input", command_id="open"
            )
            with pytest.raises(ValidationError, match="Agent input"):
                await session.submit({"amount": "invalid"}, command_id="turn")
            assert not (await session.status()).busy
            assert await session.turns() == []
            assert provider.calls == 0
            ref = session.ref

        async with open_runtime() as runtime:
            session = runtime.attach_session(ref)
            value = {"amount": 3}
            handle = await session.submit(value, command_id="turn")
            same = await session.submit(value, command_id="turn")
            assert (same.ref, same.receipt) == (handle.ref, handle.receipt)
            done = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert (done.state, done.result) == ("succeeded", "done"), done
            assert [turn.turn_seq for turn in await session.turns()] == [1]
            assert provider.calls == 1

    asyncio.run(exercise())


@pytest.mark.parametrize("kind", ["agent", "sequence", "graph", "team", "dynamic"])
def test_local_rejects_before_acceptance_and_preserves_recovery(tmp_path, kind):
    provider = Provider()
    path = tmp_path / "runs.sqlite"

    def engine():
        return r.LocalEngine(
            r.SQLiteStore(path), providers={"default": provider}, tools=r.ToolRegistry()
        )

    spec = definition(kind)
    for invalid in ({"amount": True}, {"amount": 1, "extra": 0}, None):
        with engine() as host, pytest.raises(ValidationError, match="(?:Agent|Workflow) input"):
            host.submit(spec, invalid, command_id="run")
    assert provider.calls == 0
    with engine() as host:
        accepted = host.submit(spec, {"amount": 1}, command_id="run")
        with pytest.raises(IdempotencyConflict):
            host.submit(spec, {"amount": 2}, command_id="run")
    with engine() as host:
        assert host.submit(spec, {"amount": 1}, command_id="run") == accepted
        done = asyncio.run(host.drive(accepted.run_id))
        assert done.state == "succeeded", done
    assert provider.calls == 1


@pytest.mark.parametrize("kind", ["agent", "sequence", "graph", "team", "dynamic"])
def test_temporal_state_rejects_malformed_admission_input(kind):
    from relf_agent.temporal_state import validate_request

    manifest = r.TemporalRuntime(
        providers={"default": Provider()}, tools=r.ToolRegistry()
    ).orchestration_release
    spec = definition(kind)
    with pytest.raises(ValidationError, match="(?:Agent|Workflow) input"):
        validate_request(submission_request(spec, {"amount": "1"}), manifest)
    validate_request(submission_request(spec, {"amount": 1}), manifest)


@pytest.mark.parametrize("compiled", [False, True], ids=["sequence", "compiled-graph"])
def test_local_invalid_step_input_never_dispatches_the_next_agent(tmp_path, compiled):
    provider = Provider()
    spec = r.WorkflowSpec(
        "handoff", (r.AgentSpec("first", "Complete the task"), definition("agent"))
    )
    if compiled:
        spec = r.GraphWorkflowSpec.from_plan(r.StaticWorkflowCompiler().compile(spec))
    with r.LocalEngine(
        r.SQLiteStore(tmp_path / "runs.sqlite"),
        providers={"default": provider},
        tools=r.ToolRegistry(),
    ) as host:
        accepted = host.submit(spec, "start", command_id="run")
        done = asyncio.run(host.drive(accepted.run_id))
        assert done.state == "failed" and done.error["code"] == "validation_error", done
    assert provider.calls == 1


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("backend", ["ordinary", "deployment"])
@pytest.mark.parametrize("kind", ["graph", "agent"])
def test_temporal_resumes_typed_session_without_admitting_invalid_turn(tmp_path, backend, kind):
    from .test_temporal_deployment_dispatch_service import _eventually
    from .test_temporal_deployment_public_service import SQLiteEffectEvidence
    from .test_temporal_workflow_node_sessions import host

    spec, nodes = executor_graph() if kind == "graph" else (definition(kind), None)
    options = {
        "providers": {"default": Provider()} if kind == "agent" else {},
        "tools": r.ToolRegistry(),
        "enable_sessions": True,
        "workflow_executors": nodes,
        "enable_workflow_node_sessions": kind == "graph",
        **(
            {"journal": SQLiteEffectEvidence(tmp_path / "evidence.sqlite")}
            if backend == "deployment"
            else {}
        ),
    }

    async def exercise():
        async with host(tmp_path, backend, options) as (client, engine, worker, system):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.open_session(spec, "typed", command_id="open")
                if system:
                    from relf_agent.temporal_session_state import workflow_id

                    system.targets.add(workflow_id(session.ref.key))
                with pytest.raises(ValidationError):
                    await session.submit({"amount": True}, command_id="invalid-turn")
                assert not (await session.status()).busy
                assert await session.turns() == []
                ref = session.ref
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.aattach_session(ref)
                turn = await session.submit({"amount": 2}, command_id="turn")
                if system:
                    system.targets.add(turn.ref.run_id)
                done = await turn.wait(wait_timeout=35, terminal_only=True)
                assert done.snapshot.state == "succeeded"
                await _eventually(session.status, lambda value: not value.busy, seconds=35)
                assert [entry.turn_seq for entry in await session.turns()] == [1]
                same = await session.submit({"amount": 2}, command_id="turn")
                assert (same.ref, same.receipt) == (turn.ref, turn.receipt)
                history = await client.get_workflow_handle(turn.ref.run_id).fetch_history()
                (tmp_path / "typed-turn.json").write_text(history.to_json(), encoding="utf-8")
                await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(exercise(), 150))


def executor_graph():
    from relf_agent.workflow_executors import IdentityNodeExecutor

    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec("echo", "Echo accepted input", effect="read_only"),
        IdentityNodeExecutor(),
    )
    spec = r.GraphWorkflowSpec("typed", [r.GraphNode("echo", executor="echo")], input_schema=SCHEMA)
    return spec, nodes


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("backend", ["ordinary", "deployment"])
@pytest.mark.parametrize("kind", ["agent", "sequence", "graph"])
def test_temporal_standalone_rejection_leaves_command_available(tmp_path, backend, kind):
    from contextlib import asynccontextmanager

    from .test_temporal_deployment_public_service import SQLiteEffectEvidence, public_system
    from .test_temporal_workflow_node_sessions import host

    spec, nodes = executor_graph() if kind == "graph" else (definition(kind), None)
    provider = Provider()
    if kind == "sequence":
        spec = r.WorkflowSpec("handoff", (definition("agent"), definition("agent")))
    options = {
        "providers": {} if kind == "graph" else {"default": provider},
        "tools": r.ToolRegistry(),
        "workflow_executors": nodes,
    }

    @asynccontextmanager
    async def running():
        if backend == "ordinary":
            async with host(tmp_path, backend, options) as (client, engine, worker, _), worker():
                yield client, engine, None
        else:
            settings = {
                **options,
                "enable_deployment_workflow_nodes": kind == "graph",
                "journal": SQLiteEffectEvidence(tmp_path / "evidence.sqlite"),
            }
            async with public_system(tmp_path, options=settings) as system, system.worker():
                yield system.client, system.facade(timeout=10), system

    async def exercise():
        async with (
            running() as (client, engine, system),
            r.Runtime.from_temporal(engine) as runtime,
        ):
            with pytest.raises(ValidationError, match="(?:Agent|Workflow) input"):
                await runtime.submit(spec, {"amount": True}, command_id="run")
            value = {"amount": 1}
            handle = await runtime.submit(spec, value, command_id="run")
            if system:
                system.targets.add(handle.ref.run_id)
            done = (await handle.wait(wait_timeout=35, terminal_only=True)).snapshot
            if kind == "sequence":
                assert done.state == "failed" and done.error["code"] == "validation_error", done
                assert provider.calls == 1
            else:
                expected = {"echo": value} if kind == "graph" else "done"
                assert (done.state, done.result) == ("succeeded", expected), done
            same = await runtime.submit(spec, value, command_id="run")
            assert (same.ref, same.receipt) == (handle.ref, handle.receipt)
            history = await client.get_workflow_handle(handle.ref.run_id).fetch_history()
            (tmp_path / "typed-root.json").write_text(history.to_json(), encoding="utf-8")
            await r.replay_temporal_history(history, namespace=client.namespace)
            if system:
                await system.count(0)

    asyncio.run(asyncio.wait_for(exercise(), 120))
