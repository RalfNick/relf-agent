"""Pinned executor observations share one fresh Session origin verification."""

import asyncio
from types import SimpleNamespace

import pytest

import relf_agent as r
from relf_agent import temporal_deployment_execution as execution
from relf_agent import temporal_deployment_execution_state as admission
from relf_agent.errors import DefinitionMismatch
from relf_agent.temporal_parent_state import CONTROL_ACTIVITY, TemporalParentState
from relf_agent.temporal_session_state import TemporalSessionState
from relf_agent.temporal_state import TemporalRunState
from relf_agent.types import submission_request
from relf_agent.workflow_executors import IdentityNodeExecutor

from .test_temporal_deployment_session_registry import POLICY
from .test_temporal_session_deployment_control import Client, Handle
from .test_temporal_session_deployment_dto import intent, origin, reservation
from .test_temporal_session_deployment_execution import admit, coordinator, initialize
from .test_temporal_session_deployment_state import submit_session
from .test_temporal_session_model_history import SignedTools
from .test_temporal_workflow_node_native_sessions import graph, native_options


def original_observation():
    nodes = r.NodeExecutorRegistry()
    nodes.register(r.NodeExecutorSpec("apply", "Echo", effect="read_only"), IdentityNodeExecutor())
    runtime = r.TemporalRuntime(
        **native_options(SignedTools(), nodes),
        admission_policy=POLICY,
        deployment_sessions=True,
        enable_workflow_node_sessions=True,
    )
    seed, release = intent(), runtime.orchestration_release
    ns, queue = seed["namespace"], seed["binding"]["task_queue"]
    session = TemporalSessionState(
        {
            "scope": seed["scope"],
            "namespace_id": ns["id"],
            "session_namespace": None,
            "session_id": "chat",
            "command_id": "open",
            "request": submission_request(graph(), None),
            "manifest": release,
            "activity_timeout": 10,
            "task_queue": queue,
        },
        deployment_context={
            "namespace": ns,
            "coordinator_execution_epoch": seed["coordinator_execution_epoch"],
        },
    )
    submit_session(session)
    accepted = session.deployment_turn().intent
    release = accepted["submission"]["manifest"]
    root = reservation(accepted)["root_admission"]
    parent = TemporalParentState(
        accepted["run_id"],
        accepted["scope"],
        accepted["run_command_id"],
        accepted["submission"]["request"],
        release,
        "business-epoch",
    )
    meta = {"version": 2, "root": root, "lineage": [], "session_origin": origin(accepted)}
    initialize(parent, meta, coordinator(accepted))
    admit(parent)
    parent.next_calls()
    (call,) = parent.children
    call.update(dispatch_started=True, deployment_execution_epoch="child-epoch")
    child = TemporalRunState(
        call["run_id"], parent.scope, call["command_id"], call["request"], release, "child-epoch"
    )
    initialize(
        child,
        call["deployment_admission"],
        {"namespace": ns["name"], "workflow_id": parent.run_id, "run_id": parent.epoch},
    )
    admit(child)
    client = Client(
        {
            "intent": accepted,
            "namespace": ns,
            "coordinator_execution_epoch": accepted["coordinator_execution_epoch"],
        }
    )

    class Port:
        def __init__(self, target):
            self.target = target

        async def describe(self):
            target = self.target
            sdk_parent = target.deployment_sdk_parent
            return SimpleNamespace(
                id=target.run_id,
                run_id=target.epoch,
                namespace=ns["name"],
                task_queue=queue,
                parent_id=sdk_parent["workflow_id"],
                parent_run_id=sdk_parent["run_id"],
            )

        async def query(self, name, request):
            target, kind = self.target, request["kind"]
            client.event(kind)
            if target is None and kind == "deployment_session_root":
                return {
                    "reservation": {"root_admission": root},
                    "submission": accepted["submission"],
                    "run_receipt": None,
                    "execution_epoch": parent.epoch,
                    "intent": accepted,
                    "session_origin": meta["session_origin"],
                }
            if target is None and kind == "deployment_admission":
                return {
                    "version": 1,
                    "registry_id": root["registry_id"],
                    "scope": parent.scope,
                    "namespace": ns,
                    "policy": POLICY.identity,
                    "held_roots": [parent.deployment_receipt["root"]],
                }
            if kind == "deployment_admission":
                return admission.view(target)
            if kind == "deployment_start":
                proof = admission.view(target)
                return {
                    **{
                        k: proof[k]
                        for k in (
                            "scope",
                            "run_id",
                            "execution_epoch",
                            "request_digest",
                            "manifest_digest",
                        )
                    },
                    "activity_timeout": 10,
                    "task_queue": queue,
                }
            assert kind == "diagnostics" and target is child
            return child.diagnostics()

        def fetch_history_events(self, **options):
            raise AssertionError("Only the Session coordinator needs History")

        async def execute_update(self, *args, **kwargs):
            raise AssertionError("Pinned observation cannot write")

    def handle(identity, *, run_id=None):
        if identity == accepted["coordinator_id"]:
            return Handle(client, run_id)
        return Port(
            {root["registry_id"]: None, parent.run_id: parent, child.run_id: child}[identity]
        )

    client.get_workflow_handle = handle
    info = SimpleNamespace(
        workflow_id=parent.run_id,
        workflow_run_id=parent.epoch,
        workflow_namespace=ns["name"],
        task_queue=queue,
        activity_type=CONTROL_ACTIVITY,
        activity_id="observe",
        attempt=1,
    )
    value = {
        "mode": "observe",
        "child": call,
        "parent_id": parent.run_id,
        "scope": parent.scope,
        "task_queue": queue,
        "runtime_manifest": release,
    }
    return runtime, client, value, info, child


def test_pinned_executor_observation_uses_one_original_session_read_set():
    async def run():
        runtime, client, value, info, child = original_observation()
        result = await execution.control(runtime, client, value, info)
        assert result == {**child.diagnostics(), "scope": value["scope"]}
        assert client.events.count("history") == 1
        assert client.events.count("deployment_session_intent") == 1
        assert client.events.count("deployment_session_command") == 1
        assert client.events.count("deployment_admission") == 4  # root, held, child, root refresh
        assert client.events.count("deployment_start") == 3
        assert client.events.index("diagnostics") < client.events.index("history")

    asyncio.run(run())


def test_executor_observation_refuses_session_identity_change_during_diagnostics():
    async def run():
        runtime, client, value, info, _ = original_observation()

        def reset(event):
            if event == "diagnostics":
                client.first_epoch = "reset-session"

        client.mutate = reset
        with pytest.raises(DefinitionMismatch):
            await execution.control(runtime, client, value, info)

    asyncio.run(run())


def test_executor_without_recorded_epoch_keeps_original_pin_update(monkeypatch):
    async def run():
        runtime, client, value, info, child = original_observation()
        call = value["child"]
        call["deployment_execution_epoch"] = None
        updates = []

        async def pin(handle, name, request, **kwargs):
            assert name == "deployment_child_epoch"
            assert handle.target.run_id == value["parent_id"]
            assert request["child_run_id"] == child.run_id
            assert request["child_execution_epoch"] == child.epoch
            updates.append(name)
            call["deployment_execution_epoch"] = child.epoch
            return {"run_id": child.run_id, "recorded": True}

        port = type(client.get_workflow_handle(child.run_id))
        monkeypatch.setattr(port, "execute_update", pin)
        assert await execution.control(runtime, client, value, info) == {
            **child.diagnostics(),
            "scope": value["scope"],
        }
        assert updates == ["deployment_child_epoch"]

    asyncio.run(run())


def test_original_node_start_binding_checks_session_once_after_reading_start():
    async def run():
        runtime, client, value, info, _ = original_observation()
        result = await execution._proof(
            runtime,
            client,
            execution._policy(runtime),
            value["scope"],
            info.workflow_id,
            info.workflow_run_id,
            required=True,
        )
        assert result["run_id"] == value["parent_id"]
        assert client.events.count("deployment_start") == 1
        assert client.events.count("history") == 1
        assert client.events.index("deployment_start") < client.events.index("history")

    asyncio.run(run())


@pytest.mark.parametrize("drift", ["original_epoch", "handle_factory"])
def test_original_node_start_binding_refuses_drift_before_final_session_check(drift):
    async def run():
        runtime, client, value, info, _ = original_observation()
        original = client.get_workflow_handle

        def change(event):
            if event == "deployment_start":
                if drift == "original_epoch":
                    client.first_epoch = "reset-session"
                else:
                    client.get_workflow_handle = lambda *args, **kwargs: original(*args, **kwargs)

        client.mutate = change
        with pytest.raises(DefinitionMismatch):
            await execution._proof(
                runtime,
                client,
                execution._policy(runtime),
                value["scope"],
                info.workflow_id,
                info.workflow_run_id,
                required=True,
            )

    asyncio.run(run())
