"""Discover and handle a suspended Workflow through its original A2A Task."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager
from dataclasses import asdict

import httpx
import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied
from relf_agent.handoff import SQLiteInbox

from .test_a2a_run_controls import Provider, raw


class ParallelControls:
    identity = {"kind": "parallel-interactions", "version": "1"}

    def select(self, request):
        if request.results:
            return r.TeamSelection(done=True, result=request.results)
        return r.TeamSelection([r.ChildCall(name, name, request.task) for name in request.members])


def components(effects):
    tools = r.ToolRegistry()
    r.register_user_input(tools)

    def write(args, context):
        effects.append(context.effect_key)
        return {"changed": True}

    def reconcile(args, context):
        return {"changed": True} if context.effect_key in effects else None

    tools.register(
        r.ToolSpec(
            "write",
            "Write once",
            {"type": "object"},
            effect="queryable_write",
            requires_approval=True,
        ),
        write,
        reconciler=reconcile,
    )
    members = {
        "ask": r.AgentSpec("human", "Ask", ("request_input",), provider="human"),
        "write": r.AgentSpec("writer", "Write", ("write",)),
    }
    return r.TeamSpec("interaction", members, strategy="parallel", max_concurrency=2), {
        "tools": tools,
        "providers": {"default": Provider(), "human": r.UserInputProvider(prompt="Which zone?")},
        "team_strategies": {"parallel": ParallelControls()},
    }


async def auth(headers):
    if headers.get("authorization") != "Bearer owner":
        raise AuthorizationDenied("Rejected")
    return r.Scope()


@asynccontextmanager
async def local_host(tmp_path, definition, options, *, enabled=True):
    engine = r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **options)
    inbox = SQLiteInbox(tmp_path / "inbox.sqlite")
    service = r.LocalA2AService(
        engine=engine,
        inbox=inbox,
        spec=definition,
        authenticate=auth,
        url="http://test/rpc",
        enable_user_input=True,
        enable_run_controls=enabled,
    )
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=service)) as http:
            client = r.A2AClient(
                "http://test/rpc", client=http, headers={"Authorization": "Bearer owner"}
            )
            yield engine, client, http, service
    finally:
        await service.aclose()


async def observe_both(client, task_id, scope, *, parent_state=None):
    async with asyncio.timeout(8):
        while True:
            view = await client.get_interaction(task_id, scope=scope)
            if {item["kind"] for item in view["controls"]} == {"input", "approval"} and (
                parent_state is None or view["state"] == parent_state
            ):
                return view
            assert view["state"] not in {"failed", "succeeded", "cancelled"}, view
            await asyncio.sleep(0.01)


async def resolve(client, view):
    targets = {target["kind"]: target for target in view["controls"]}
    question, action = targets["input"], targets["approval"]
    assert len({question["ownerTaskId"], action["ownerTaskId"], view["taskId"]}) == 3
    request = question["request"]

    async def reply():
        return (
            await client.send_input(
                question["ownerTaskId"],
                request["pending_id"],
                request["target_digest"],
                "production",
                command_id="answer",
                expected_state_revision=question["ownerStateRevision"],
            )
        )["metadata"]["ralf"]["inputReceipt"]

    async def approve():
        return (
            await client.approve_task(
                action["ownerTaskId"],
                action["actionId"],
                action["targetDigest"],
                command_id="approve",
            )
        )["receipt"]

    answer = await reply()
    approval = await approve()
    assert answer["run_id"] == question["ownerTaskId"] and answer["apply_state"] == "applied"
    assert approval["run_id"] == action["ownerTaskId"] and approval["apply_state"] == "applied"
    assert await reply() == answer
    assert await approve() == approval


def test_a2a_interaction_recovers_original_input_and_approval_after_restart(tmp_path):
    async def run():
        effects = []
        definition, options = components(effects)
        async with local_host(tmp_path, definition, options) as (engine, client, http, service):
            card = await client.discover()
            assert "urn:ralf:a2a:run-interaction:v1" in {
                ext["uri"] for ext in card["capabilities"]["extensions"]
            }
            submitted = await client.send_message("submit", "Business request")
            task_id = submitted["id"]
            # A control is actionable before the hosted drive finishes parking.
            # This fixture exercises a cold restart of an already parked root.
            async with asyncio.timeout(8):
                while task_id in service._active:
                    await asyncio.shield(service._active[task_id])
                    await asyncio.sleep(0)
            first = await observe_both(client, task_id, engine.scope)
            for target in first["controls"]:
                assert engine.parent_run_id(target["ownerTaskId"]) == task_id
            before = engine.events(task_id)
            waiting = await client.wait_for_control(task_id, scope=engine.scope, wait_timeout=0)
            assert waiting.wait_reason == "control_available"
            assert waiting.interaction == first
            denied = await raw(http, "tasks/interaction", {"id": task_id}, authenticated=False)
            assert denied.status_code == 401
            assert engine.events(task_id) == before and effects == []
        async with local_host(tmp_path, definition, options) as (engine, client, _, _):
            assert await client.get_interaction(task_id, scope=engine.scope) == first
            await resolve(client, first)
            stopped = await client.wait_for_control(task_id, scope=engine.scope, wait_timeout=5)
            assert stopped.wait_reason == "state_reached"
            assert stopped.interaction["state"] == "succeeded"
            assert stopped.interaction["controls"] == []
            assert len(effects) == 1

    asyncio.run(run())


def test_interaction_wait_is_read_only_and_legacy_host_stays_compatible(tmp_path):
    async def run():
        definition, options = components([])
        async with local_host(tmp_path, definition, options, enabled=False) as (_, client, http, _):
            card = await client.discover()
            assert all(
                "run-interaction" not in ext["uri"] for ext in card["capabilities"]["extensions"]
            )
            missing = await raw(http, "tasks/interaction", {"id": "missing"})
            assert missing.json()["error"]["code"] == -32601
        async with local_host(tmp_path, definition, options) as (engine, client, http, _):
            run = engine.submit(definition, "wait", command_id="queued", budget=32)
            before = engine.status(run.run_id)
            waiting = await client.wait_for_control(
                run.run_id,
                scope=engine.scope,
                wait_timeout=0.04,
                poll_interval=0.01,
            )
            assert waiting.wait_reason == "observation_timeout"
            assert waiting.interaction["state"] == "queued"
            pending = asyncio.create_task(
                client.wait_for_control(
                    run.run_id,
                    scope=engine.scope,
                    poll_interval=0.01,
                )
            )
            await asyncio.sleep(0.04)
            await cancel_wait(pending)
            with pytest.raises(AuthorizationDenied):
                await client.get_interaction(run.run_id, scope=r.Scope("foreign", "owner"))
            invalid = await raw(
                http, "tasks/interaction", {"id": run.run_id, "ownerTaskId": "other"}
            )
            assert invalid.json()["error"]["code"] == -32602
            assert engine.status(run.run_id) == before

    asyncio.run(run())


async def cancel_wait(pending):
    assert not pending.done()
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending


@pytest.mark.parametrize("corruption", ["owner", "scope", "digest", "duplicate", "closed"])
def test_client_rejects_malformed_interaction_before_use(tmp_path, corruption):
    async def run():
        definition, options = components([])
        async with local_host(tmp_path, definition, options) as (engine, client, _, _):
            task_id = (await client.send_message("submit", "Business request"))["id"]
            result = await observe_both(client, task_id, engine.scope)
            question = next(target for target in result["controls"] if target["kind"] == "input")
            action = next(target for target in result["controls"] if target["kind"] == "approval")
            if corruption == "owner":
                question["ownerTaskId"] = "unrelated"
            elif corruption == "scope":
                result["scope"]["workspace"] = "other"
            elif corruption == "digest":
                action["targetDigest"] = "invalid"
            elif corruption == "duplicate":
                result["controls"].append(action)
            else:
                result["state"] = "cancelled"

            def malformed(request):
                command = json.loads(request.content)
                return httpx.Response(
                    200, json={"jsonrpc": "2.0", "id": command["id"], "result": result}
                )

            async with httpx.AsyncClient(transport=httpx.MockTransport(malformed)) as transport:
                fake = r.A2AClient("http://test/rpc", client=transport)
                with pytest.raises(r.A2AError, match="invalid Run interaction"):
                    await fake.get_interaction(task_id, scope=engine.scope)
            await client.cancel_task(task_id, command_id="cleanup")

    asyncio.run(run())


def test_closed_root_retires_questions_and_approvals_but_retains_unknown_effect():
    from relf_agent.a2a_interaction import interaction
    from relf_agent.task_controls import TaskControlBridge
    from relf_agent.types import RunDiagnostics, RunSnapshot
    from relf_agent.user_input import make_input_record

    from .test_task_controls import Controls

    class Source(Controls):
        def diagnostics(self, run_id):
            question = make_input_record(
                run_id=run_id,
                release_digest="a" * 64,
                scope=asdict(r.Scope()),
                source={"kind": "tool", "action_id": "ask", "node": 0, "proposal_digest": "b" * 64},
                prompt="Continue?",
                policy=r.UserInputPolicy(),
                ordinal=1,
            )["request"]
            snapshot = RunSnapshot(
                run_id,
                "running",
                1,
                None,
                None,
                ({"kind": "input", **question}, {"action_id": "change", "digest": "b" * 64}),
                ({"kind": "tool", "id": "prior", "status": "outcome_unknown", "digest": "c" * 64},),
            )
            return RunDiagnostics(snapshot, {}, "a" * 64, {})

        def status(self, run_id):
            return RunSnapshot(run_id, "cancelled", 2, None, None, (), ())

    view = asyncio.run(
        interaction(TaskControlBridge(Source(), r.Scope()), {"id": "run"}, composite=False)
    )
    assert view["state"] == "cancelled"
    assert view["controls"] == [
        {
            "kind": "reconciliation",
            "ownerTaskId": "run",
            "actionId": "prior",
            "targetDigest": "c" * 64,
        }
    ]


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires Temporal Service")
def test_temporal_interaction_recovers_child_controls_after_worker_replacement(tmp_path):
    from temporalio.client import Client

    from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history

    from .test_temporal_deployment_public_service import SQLiteEffectEvidence

    async def run():
        temporal_client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "interaction-" + uuid.uuid4().hex
        effects = []
        definition, options = components(effects)
        journal = SQLiteEffectEvidence(tmp_path / "effects.sqlite")
        execution = r.TemporalRuntime(**options, journal=journal)
        engine = TemporalEngine(
            temporal_client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("a2a-interaction", queue),
            activity_timeout=10,
        )
        inbox = SQLiteInbox(tmp_path / "inbox.sqlite")

        async def authenticate(headers):
            await auth(headers)
            return engine.scope

        def http():
            app = r.A2AApplication(
                engine_for_scope=lambda _: engine,
                authenticate=authenticate,
                inbox=inbox,
                spec=definition,
                url="http://test/rpc",
                enable_user_input=True,
                enable_run_controls=True,
            )
            return httpx.AsyncClient(transport=httpx.ASGITransport(app=app))

        try:
            async with build_temporal_worker(temporal_client, task_queue=queue, runtime=execution):
                async with http() as client_transport:
                    remote = r.A2AClient(
                        "http://test/rpc",
                        client=client_transport,
                        headers={"Authorization": "Bearer owner"},
                    )
                    task_id = (await remote.send_message("submit", "Check production"))["id"]
                    view = await observe_both(
                        remote, task_id, engine.scope, parent_state="waiting_approval"
                    )
                    assert not effects
            async with build_temporal_worker(temporal_client, task_queue=queue, runtime=execution):
                async with http() as client_transport:
                    remote = r.A2AClient(
                        "http://test/rpc",
                        client=client_transport,
                        headers={"Authorization": "Bearer owner"},
                    )
                    assert await remote.get_interaction(task_id, scope=engine.scope) == view
                    await resolve(remote, view)
                    ended = await remote.wait_for_control(
                        task_id, scope=engine.scope, wait_timeout=15
                    )
                    assert ended.wait_reason == "state_reached"
                    assert ended.interaction["state"] == "succeeded" and len(effects) == 1
                for run_id in {task_id, *(c["ownerTaskId"] for c in view["controls"])}:
                    history = await temporal_client.get_workflow_handle(run_id).fetch_history()
                    await replay_temporal_history(history, namespace=temporal_client.namespace)
        finally:
            inbox.close()
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 70))
