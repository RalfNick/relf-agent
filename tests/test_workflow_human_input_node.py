"""A declared Workflow question pauses without loading a model or invoking a Tool handler."""

import asyncio
import os

import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, DefinitionMismatch
from relf_agent.temporal_state import validate_request
from relf_agent.types import submission_request

from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_workflow_node_sessions import host

PROMPT = "Which warehouse should receive the shipment?"
SCOPE = r.Scope("warehouse", "dispatcher")


def definition(tools, *, concurrency=1, workflow_node=True):
    name = r.register_user_input(
        tools,
        name="choose_warehouse",
        policy=r.UserInputPolicy({"enum": ["east", "west"]}),
        workflow_node=workflow_node,
    )
    return r.GraphWorkflowSpec(
        "warehouse-choice",
        [
            r.GraphNode(
                "ask",
                tool=name,
                input=r.InputMap({"prompt": r.ValueRef()}),
                output_schema={"type": "string"},
            ),
            r.GraphNode(
                "route",
                tool="route_shipment",
                depends_on=("ask",),
                input=r.InputMap({"warehouse": r.ValueRef("ask")}),
            ),
        ],
        max_concurrency=concurrency,
        output=r.ValueRef("route"),
    )


def components(operations, *, concurrency=1, workflow_node=True):
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only")
    async def route_shipment(warehouse: str):
        operations.append(warehouse)
        return {"route": warehouse.upper()}

    return definition(tools, concurrency=concurrency, workflow_node=workflow_node), tools


class Deny:
    identity = {"kind": "warehouse-question-authorization", "version": "1"}

    def __call__(self, scope, spec, arguments):
        if spec.name == "choose_warehouse":
            assert arguments == {"prompt": PROMPT}
            self.denied = True
            raise AuthorizationDenied("This Workflow cannot ask for a warehouse")


async def question(run, wait_seconds=12):
    result = await run.wait_for_control(wait_timeout=wait_seconds)
    assert result.wait_reason == "control_available", result
    (pending,) = result.controls
    assert pending["kind"] == "input" and pending["prompt"] == PROMPT
    return pending


async def respond(run, pending):
    args = pending["pending_id"], pending["target_digest"]
    rejected = await run.send_input(*args, "north", command_id="invalid")
    assert rejected.apply_state == "rejected" and rejected.outcome["reason"] == "invalid_input"
    assert await run.pending() == [pending]
    receipt = await run.send_input(*args, "west", command_id="answer")
    assert receipt.apply_state == "applied"
    assert await run.send_input(*args, "west", command_id="answer") == receipt


@pytest.mark.parametrize("concurrency", [1, 2])
def test_model_free_local_question_reopens_original_pending_action(tmp_path, concurrency):
    operations = []
    spec, tools = components(operations, concurrency=concurrency)

    def runtime():
        return r.Runtime(
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"),
                providers={},
                tools=tools,
                scope=SCOPE,
            ),
            owned=True,
        )

    async def run():
        async with runtime() as opened:
            parent = await opened.submit(spec, PROMPT, command_id="submit", budget=3)
            pending = await question(parent)
            assert pending["ref"] == parent.ref.to_dict() and not operations
        async with runtime() as opened:
            attached = await opened.aattach(parent.ref)
            assert await attached.pending() == [pending]
            await respond(attached, pending)
            final = (await attached.wait(wait_timeout=12, terminal_only=True)).snapshot
            assert final.state == "succeeded" and final.result == {"route": "WEST"}
            assert operations == ["west"]
            action = next(a for a in final.actions if a["tool"] == "choose_warehouse")
            assert action["result"] == "west" and action["attempts"] == []

    asyncio.run(run())


def test_temporal_accepts_model_free_registered_question_node():
    spec, tools = components([])
    runtime = r.TemporalRuntime(providers={}, tools=tools, enable_workflow_tools=True)
    assert runtime.manifest["providers"] == {}
    release = runtime.orchestration_release
    request = submission_request(spec, PROMPT, budget=3)
    validate_request(request, release)
    from relf_agent.temporal_node_protocol import DIRECT_INPUT_PROTOCOL

    _, ordinary_tools = components([], workflow_node=False)
    ordinary = r.TemporalRuntime(providers={}, tools=ordinary_tools, enable_workflow_tools=True)
    assert DIRECT_INPUT_PROTOCOL not in ordinary.orchestration_release
    assert ordinary.orchestration_release == {
        name: value for name, value in release.items() if name != DIRECT_INPUT_PROTOCOL
    }
    with pytest.raises(DefinitionMismatch, match="enabled input Tool"):
        validate_request(request, ordinary.orchestration_release)
    r.register_user_input(tools, name="model_only")
    runtime = r.TemporalRuntime(providers={}, tools=tools, enable_workflow_tools=True)
    only = r.GraphWorkflowSpec("model-only", [r.GraphNode("ask", tool="model_only")])
    with pytest.raises(DefinitionMismatch, match="enabled input Tool"):
        validate_request(submission_request(only, PROMPT), runtime.orchestration_release)


def test_graph_input_preparation_requires_original_authorization_receipt():
    from datetime import timedelta

    from relf_agent.temporal_direct_tool import prepare
    from relf_agent.temporal_node_protocol import MARKER, child_request
    from relf_agent.temporal_parent_state import TemporalParentState
    from relf_agent.temporal_state import TemporalRunState

    spec, tools = components([])
    runtime = r.TemporalRuntime(providers={}, tools=tools, enable_workflow_tools=True)
    release = runtime.orchestration_release
    parent = TemporalParentState(
        "parent", vars(SCOPE), "submit", submission_request(spec, PROMPT, budget=3), release
    )
    body = child_request(parent, spec.nodes[0], {"prompt": PROMPT}, 0)
    original = body[MARKER]

    class Workflow:
        state = TemporalRunState(
            original["run_id"], vars(SCOPE), original["command_id"], body, release
        )

        async def _execute_activity(self, *args, **kwargs):
            return {"ok": True, "arguments": {"prompt": PROMPT}}

    workflow = Workflow()
    asyncio.run(prepare(workflow, timedelta(seconds=4)))
    assert workflow.state.state == "failed"
    assert workflow.state.error == {"code": "definition_mismatch"}
    assert workflow.state.actions == []


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("mode", ["reply", "cancel", "deny", "session", "public"])
def test_temporal_direct_question_reconnects_without_tool_dispatch(tmp_path, mode):
    operations = []
    spec, tools = components(operations)
    options = {
        "providers": {},
        "tools": tools,
        "enable_workflow_tools": True,
    }
    if mode == "deny":
        options["policy"] = Deny()
    if mode in {"session", "public"}:
        options.update(enable_sessions=True, enable_workflow_node_sessions=True)
    timeout = 55 if mode == "public" else 12

    async def run():
        backend = "deployment" if mode == "public" else "ordinary"
        async with host(tmp_path, backend, options) as (client, engine, worker, system):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                if mode in {"session", "public"}:
                    session = await runtime.open_session(spec, "shipment", command_id="open")
                    parent = await session.submit(PROMPT, command_id="submit", budget=3)
                    if system is not None:
                        from relf_agent.temporal_session_state import workflow_id

                        system.targets.update((parent.ref.run_id, workflow_id(session.ref.key)))
                else:
                    parent = await runtime.submit(spec, PROMPT, command_id="submit", budget=3)
                if mode == "deny":
                    result = (await parent.wait(wait_timeout=12, terminal_only=True)).snapshot
                    assert (
                        result.state == "failed" and not await parent.pending() and not operations
                    )
                    assert options["policy"].denied
                    pending = None
                else:
                    pending = await question(parent, timeout)
                    assert pending["ref"]["run_id"] != parent.ref.run_id and not operations
                    if system is not None:
                        system.targets.add(pending["ref"]["run_id"])

            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                attached = await runtime.aattach(parent.ref)
                if pending is not None:
                    child = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
                    assert await child.pending() == [pending]
                    if mode == "cancel":
                        await attached.cancel(command_id="cancel")
                        result = (
                            await attached.wait(wait_timeout=timeout, terminal_only=True)
                        ).snapshot
                        assert result.state == "cancelled"
                        child_state = (
                            await child.wait(wait_timeout=timeout, terminal_only=True)
                        ).snapshot
                        assert (
                            child_state.state == "cancelled"
                            and not await child.pending()
                            and not operations
                        )
                        late = await child.send_input(
                            pending["pending_id"],
                            pending["target_digest"],
                            "west",
                            command_id="too-late",
                        )
                        assert (
                            late.apply_state == "rejected"
                            and late.outcome["reason"] == "target_closed"
                        )
                    else:
                        await respond(child, pending)
                        result = (
                            await attached.wait(wait_timeout=timeout, terminal_only=True)
                        ).snapshot
                        assert result.state == "succeeded" and result.result == {"route": "WEST"}
                        assert operations == ["west"]
                        (action,) = (await child.status()).actions
                        assert action["result"] == "west" and action["attempts"] == []
                    history = await client.get_workflow_handle(child.ref.run_id).fetch_history()
                    activities = {
                        event.activity_task_scheduled_event_attributes.activity_type.name
                        for event in history.events
                        if event.HasField("activity_task_scheduled_event_attributes")
                    }
                    assert "ralf.temporal.prepare-graph-tool.v1" in activities
                    assert not activities & {
                        "ralf.temporal.model.v1",
                        "ralf.temporal.model-adoption.v1",
                        "ralf.temporal.tool.v1",
                    }
                    if mode != "public":
                        assert activities == {"ralf.temporal.prepare-graph-tool.v1"}
                    (tmp_path / "input-child.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)
                    if mode in {"session", "public"}:
                        reattached_session = await runtime.aattach_session(session.ref)
                        await _eventually(
                            reattached_session.status, lambda status: not status.busy, seconds=45
                        )
                        if system is not None:
                            await system.count(0)
                history = await client.get_workflow_handle(attached.ref.run_id).fetch_history()
                (tmp_path / "input-parent.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 230 if mode == "public" else 70))


def test_profile_enables_workflow_input_nodes_with_existing_tool_factory(tmp_path):
    from relf_agent.temporal_node_protocol import DIRECT_INPUT_PROTOCOL

    async def scenario():
        spec, tools = components([])
        registry = r.ComponentRegistry()
        route = tools.get("route_shipment")
        ordinary_tools = r.ToolRegistry()
        ordinary_tools.register(route.spec, route.handler)
        registry.register("tools", "warehouse", lambda config, context: ordinary_tools)
        profile = r.TemporalProfile(
            "warehouse",
            "1",
            {},
            {
                "tools": {"adapter": "warehouse"},
                "user_input_policies": {
                    "adapter": "configured",
                    "config": {
                        "policies": {"warehouse": {"reply_schema": {"enum": ["east", "west"]}}},
                        "tools": {
                            "choose_warehouse": {"policy": "warehouse", "workflow_node": True}
                        },
                    },
                },
            },
            execution={"enable_workflow_tools": True},
        )
        assembly = await r.TemporalRuntimeBuilder(registry, base_dir=tmp_path).abuild(profile)
        try:
            assert assembly.release[DIRECT_INPUT_PROTOCOL] == {
                "version": 1,
                "tools": ["choose_warehouse"],
            }
            validate_request(submission_request(spec, PROMPT, budget=3), assembly.release)
        finally:
            await assembly.aclose()

    asyncio.run(scenario())
