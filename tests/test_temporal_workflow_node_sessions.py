"""Model-free executor graphs can publish the original History Session Turn."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager
from functools import partial

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError
from relf_agent.temporal_node_protocol import validate_node_request
from relf_agent.temporal_session_state import workflow_id
from relf_agent.temporal_state import validate_request
from relf_agent.types import canonical, submission_request
from relf_agent.workflow_executors import IdentityNodeExecutor

from .test_graph_shared_state import pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import SQLiteEffectEvidence, public_system
from .test_temporal_deployment_workflow_nodes import WriteNode, definition, registry
from .test_temporal_workflow_nodes_state import node_manifest
from .test_temporal_workflow_nodes_state import request as node_request


def test_executor_turn_requires_its_enabled_release():
    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec("apply", "Echo graph input", effect="read_only"), IdentityNodeExecutor()
    )
    options = {"providers": {}, "tools": r.ToolRegistry(), "workflow_executors": nodes}
    old = r.TemporalRuntime(**options, enable_sessions=True)
    candidate = r.TemporalRuntime(
        **options, enable_sessions=True, enable_workflow_node_sessions=True
    )
    request = {
        **submission_request(definition(), {"change": 1}),
        "session_history": [
            {"role": "user", "content": "earlier"},
            {"role": "assistant", "content": "accepted"},
        ],
    }
    with pytest.raises(ValidationError, match="stateless composition"):
        validate_request(request, old.orchestration_release)
    validate_request(request, candidate.orchestration_release)
    with pytest.raises(ValidationError, match="plain History Sessions"):
        r.TemporalRuntime(**options, enable_workflow_node_sessions=True)


def test_node_observer_envelope_excludes_conversation_and_turn_identity():
    _, _, body = node_request("input")
    manifest = {**node_manifest(), "session_protocol": 1}
    observer = {"coordinator_id": "ralf-temporal-session-" + "0" * 64}
    node = {**body, "session_observer": observer, "session_history": []}
    with pytest.raises(ValidationError, match="Malformed original node child request"):
        validate_node_request(node, manifest)
    selected = {**manifest, "workflow_node_session_protocol": 1}
    validate_node_request(node, selected)
    with pytest.raises(ValidationError, match="Malformed original node child request"):
        validate_node_request(
            {
                **node,
                "session_history": [
                    {"role": "user", "content": "prior input"},
                    {"role": "assistant", "content": "prior result"},
                ],
            },
            selected,
        )
    with pytest.raises(ValidationError):
        validate_node_request({**node, "session_turn": {}}, selected)


@asynccontextmanager
async def _worker_with_session_drain(execution, worker):
    async with worker() as running:
        try:
            yield running
        finally:
            # Session end acknowledgements still need Workflow Task pollers.
            # The host's close below reports any remaining owned work.
            await execution.wait_session_executions(wait_timeout=10)


@asynccontextmanager
async def host(tmp_path, backend, options):
    if backend == "deployment":
        system = None
        try:
            async with public_system(
                tmp_path, options={**options, "deployment_sessions": True}
            ) as system:
                worker = partial(_worker_with_session_drain, system.runtime, system.worker)
                yield system.client, system.facade(timeout=10), worker, system
        except BaseException as original:
            if system is not None:
                try:
                    await system.runtime.close_session_execution(wait_timeout=10)
                except BaseException as closing:
                    raise BaseExceptionGroup(
                        "Session test and Session owner close failed", [original, closing]
                    ) from None
            raise
        else:
            # Public deployment close still validates the opened Runtime.
            await system.runtime.close_session_execution(wait_timeout=10)
        return

    from temporalio.client import Client

    client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
    queue = "node-session-" + uuid.uuid4().hex
    execution = r.TemporalRuntime(**options)
    engine = r.TemporalEngine(
        client,
        task_queue=queue,
        scope=r.Scope("node-sessions", queue),
        release=execution.orchestration_release,
        activity_timeout=10,
    )

    def worker():
        return r.build_temporal_worker(client, task_queue=queue, runtime=execution)

    try:
        yield client, engine, partial(_worker_with_session_drain, execution, worker), None
    finally:
        await execution.close_session_execution(wait_timeout=10)
        if execution.tool_execution is not None:
            await execution.tool_execution.aclose(wait_timeout=10)
        await engine.aclose()


def test_deployment_fixture_drains_session_before_stopping_worker(tmp_path, monkeypatch):
    events = []

    class System:
        client = object()

        def __init__(self):
            self.runtime = self

        def facade(self, *, timeout):
            assert timeout == 10
            return object()

        @asynccontextmanager
        async def worker(self):
            events.append("worker-start")
            try:
                yield
            finally:
                events.append("worker-stop")

        async def wait_session_executions(self, *, wait_timeout):
            assert wait_timeout == 10
            events.append("session-drain")
            return True

        async def close_session_execution(self, *, wait_timeout):
            assert wait_timeout == 10
            events.append("session-close")

    @asynccontextmanager
    async def fake_system(directory, *, options):
        assert directory == tmp_path and options["deployment_sessions"] is True
        try:
            yield System()
        finally:
            events.append("service-cleanup")

    monkeypatch.setattr("tests.test_temporal_workflow_node_sessions.public_system", fake_system)
    original = TimeoutError("original acceptance deadline")

    async def run():
        async with host(tmp_path, "deployment", {}) as (_, _, worker, _), worker():
            raise original

    with pytest.raises(TimeoutError) as caught:
        asyncio.run(run())
    assert caught.value is original
    assert events == [
        "worker-start",
        "session-drain",
        "worker-stop",
        "service-cleanup",
        "session-close",
    ]


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("backend", ["ordinary", "deployment"])
@pytest.mark.parametrize("shape", ["graph", "team", "dynamic"])
def test_executor_session_resumes_original_turn_and_publishes_only_results(
    tmp_path, backend, shape
):
    node = WriteNode(tmp_path / "business.sqlite")
    journal = SQLiteEffectEvidence(tmp_path / "journal.sqlite")
    options = {
        "providers": {},
        "tools": r.ToolRegistry(),
        "workflow_executors": registry(node),
        "journal": journal,
        "enable_sessions": True,
        "enable_workflow_node_sessions": True,
    }

    async def run():
        graph, prompt = definition(), {"change": 1}
        expected = prompt
        if shape == "team":
            graph = r.TeamSpec("team", {"change": graph}, child_budget=8)
            expected = {"task": prompt, "results": {}}
        elif shape == "dynamic":
            graph = r.DynamicWorkflowSpec("plan", {"change": graph}, child_budget=8)
            expected = {"task": prompt, "prior": []}
        async with host(tmp_path, backend, options) as (client, engine, worker, system):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.open_session(graph, "changes", command_id="open")
                ref = session.ref
                if system:
                    system.targets.add(workflow_id(ref.key))
                original = await session.submit(prompt, command_id="change")
                if system:
                    system.targets.add(original.ref.run_id)
                pending = await pause(original, 35)
                if system:
                    await system.count(1)
                assert not node.writes()
                with pytest.raises(r.SessionBusy):
                    await session.submit({"change": 2}, command_id="too-early")
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                session = await runtime.aattach_session(ref)
                resumed = await session.submit(prompt, command_id="change")
                assert (resumed.ref, resumed.turn, resumed.receipt) == (
                    original.ref,
                    original.turn,
                    original.receipt,
                )
                assert await resumed.pending() == [pending]
                with pytest.raises(IdempotencyConflict):
                    await session.submit({"change": 3}, command_id="change")
                owner = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
                args = pending["action_id"], pending["digest"]
                approved = await owner.approve(*args, command_id="approve")
                assert approved == await owner.approve(*args, command_id="approve")
                done = (await resumed.wait(wait_timeout=45, terminal_only=True)).snapshot
                assert (done.state, done.result) == ("succeeded", expected), done
                await _eventually(session.status, lambda s: not s.busy, seconds=45)
                if system:
                    await system.count(0)
                followup = await session.submit({"change": 2}, command_id="cancel")
                if system:
                    system.targets.add(followup.ref.run_id)
                await pause(followup, 35)
                await followup.cancel(command_id="cancel-root")
                await _eventually(session.status, lambda s: not s.busy, seconds=45)
                assert len(node.writes()) == 1
                assert [item.turn_seq for item in await session.turns()] == [1, 2]
                proof = await engine._view(followup.ref.run_id, "session_proof")
                assert proof["request"]["session_history"] == [
                    {"role": "user", "content": canonical(prompt)},
                    {"role": "assistant", "content": canonical(expected)},
                ]
                child = await engine._view(owner.ref.run_id, "session_proof")
                assert child["request"]["session_history"] == []
                assert child["request"]["session_observer"] == {
                    "coordinator_id": workflow_id(ref.key)
                }
                if system:
                    await system.count(0)
                if shape in {"graph", "team"}:
                    for name, identity in {
                        "session": workflow_id(ref.key),
                        "root": original.ref.run_id,
                        "node": owner.ref.run_id,
                        "cancelled": followup.ref.run_id,
                    }.items():
                        history = await client.get_workflow_handle(identity).fetch_history()
                        (tmp_path / (name + ".json")).write_text(
                            history.to_json(), encoding="utf-8"
                        )

    asyncio.run(asyncio.wait_for(run(), 180))
