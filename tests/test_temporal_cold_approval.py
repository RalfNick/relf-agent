"""Observed approvals wait for their original cold History decision to be restored."""

import asyncio
from copy import deepcopy
from dataclasses import asdict
from types import SimpleNamespace

import pytest

pytest.importorskip("temporalio")

from temporalio.exceptions import ApplicationError

from relf_agent import AgentSpec, ModelResponse, Scope, TemporalRuntime, ToolRegistry, ToolSpec
from relf_agent.temporal import TemporalEngine
from relf_agent.temporal_workflow import TemporalRunWorkflow, workflow
from relf_agent.types import digest, submission_request


class Provider:
    identity = {"kind": "cold-approval-regression", "version": "1"}

    async def complete(self, messages, tools):
        return ModelResponse(output="done")


async def read(arguments, context):
    return arguments


def runs(monkeypatch, *, preceding_read=False):
    tools = ToolRegistry()
    if preceding_read:
        tools.register(ToolSpec("lookup", "Lookup", {"type": "object"}), read)
    tools.register(ToolSpec("read", "Read", {"type": "object"}, requires_approval=True), read)
    runtime = TemporalRuntime(providers={"default": Provider()}, tools=tools)
    scope = asdict(Scope("cold-approval", "owner"))
    accepted = {
        "scope": scope,
        "command_id": "submit",
        "request": submission_request(
            AgentSpec("a", "Answer", ("lookup", "read") if preceding_read else ("read",)),
            "task",
            budget=8,
        ),
        "manifest": runtime.manifest,
        "activity_timeout": 3,
    }
    monkeypatch.setattr(
        workflow, "info", lambda: SimpleNamespace(workflow_id="run", run_id="epoch")
    )
    monkeypatch.setattr(workflow, "time_ns", lambda: 1)
    cold, observed = TemporalRunWorkflow(accepted), TemporalRunWorkflow(accepted)
    model, _ = cold.state.next_operation()
    observed_model, _ = observed.state.next_operation()
    response = {
        "ok": True,
        "output": None,
        "tool_calls": (
            [{"name": "lookup", "arguments": {}, "call_id": "lookup-1"}] if preceding_read else []
        )
        + [{"name": "read", "arguments": {}, "call_id": "read-1"}],
        "usage": None,
    }
    observed.state.accept_model(observed_model["id"], response)
    if preceding_read:
        lookup, _ = observed.state.next_operation()
        observed.state.accept_tool(lookup["id"], {"ok": True, "result": "lookup-result"})
    assert observed.state.next_operation() is None
    pending = observed.state.snapshot()["pending"][0]
    payload = {
        "kind": "approve",
        "scope": scope,
        "action_id": pending["action_id"],
        "digest": pending["digest"],
        "approved": True,
    }
    return cold, observed, model, response, payload


class WaitCondition:
    def __init__(self):
        self.entered = asyncio.Event()
        self.changed = asyncio.Event()
        self.predicate = None

    async def __call__(self, predicate):
        self.predicate = predicate
        self.entered.set()
        while not predicate():
            await self.changed.wait()
            self.changed.clear()

    async def start(self, task):
        entered = asyncio.create_task(self.entered.wait())
        try:
            await asyncio.wait((task, entered), return_when=asyncio.FIRST_COMPLETED)
            assert self.entered.is_set(), "Approval bypassed the cold History barrier"
        finally:
            entered.cancel()
            await asyncio.gather(entered, return_exceptions=True)


async def forbidden_wait(predicate):
    raise AssertionError("This command must retain its original immediate behavior")


def test_facade_uses_observed_approval_without_new_queries_and_drive_cannot_release_it(monkeypatch):
    async def run():
        cold, observed, model, response, payload = runs(monkeypatch)
        wait = WaitCondition()
        monkeypatch.setattr(workflow, "wait_condition", wait)
        queries, updates, reservations = [], [], []

        class Handle:
            async def query(self, name, request):
                assert name == "view" and request["kind"] == "status"
                assert request["scope"] == payload["scope"]
                queries.append(deepcopy(request))
                return observed.state.snapshot()

            async def execute_update(self, name, request):
                assert name == "command"
                updates.append(deepcopy(request))
                return await cold.command(request)

        handle = Handle()
        client = SimpleNamespace(namespace="default", get_workflow_handle=lambda run_id: handle)
        engine = TemporalEngine(
            client,
            task_queue="cold",
            release=observed.state.manifest,
            scope=Scope(**payload["scope"]),
        )

        async def reserve(kind, command_id, run_id, value):
            reservations.append(deepcopy(value))

        monkeypatch.setattr(engine, "_guard", reserve)
        task = asyncio.create_task(
            engine.approve("run", payload["action_id"], payload["digest"], command_id="approve")
        )
        try:
            await wait.start(task)
            assert len(queries) == len(updates) == 1
            assert updates[0] == {
                "command_id": "approve",
                "payload": payload,
                "observed_pending_approval": True,
            }
            assert reservations == [payload]
            assert digest(updates[0]["payload"]) == digest(reservations[0])
            assert "approve" not in cold.state.receipts
            await cold.command(
                {
                    "command_id": "concurrent-drive",
                    "payload": {"kind": "drive", "scope": payload["scope"]},
                }
            )
            assert not wait.predicate() and not task.done()
            cold.state.accept_model(model["id"], response)
            assert cold.state.next_operation() is None
            wait.changed.set()
            first = await task
            assert first.apply_state == "applied"
            action = next(a for a in cold.state.actions if a["id"] == payload["action_id"])
            assert action["approved"] is True and action["status"] == "ready"
            monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
            repeated = await engine.approve(
                "run", payload["action_id"], payload["digest"], command_id="approve"
            )
            assert repeated == first and reservations == [payload, payload]
            assert len([e for e in cold.state.event_log if e["kind"] == "approval_applied"]) == 1
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


@pytest.mark.parametrize("change", ["missing", "action", "digest"])
def test_facade_adds_no_hint_without_the_matching_observed_pending_approval(monkeypatch, change):
    async def run():
        _, observed, _, _, payload = runs(monkeypatch)
        snapshot = observed.state.snapshot()
        if change == "missing":
            snapshot["pending"] = []
        elif change == "action":
            snapshot["pending"][0]["action_id"] = "other"
        else:
            snapshot["pending"][0]["digest"] = "other"
        envelopes = []

        class Handle:
            async def query(self, name, request):
                return snapshot

            async def execute_update(self, name, request):
                envelopes.append(deepcopy(request))
                return await observed.command(request)

        client = SimpleNamespace(namespace="default", get_workflow_handle=lambda run_id: Handle())
        engine = TemporalEngine(
            client,
            task_queue="cold",
            release=observed.state.manifest,
            scope=Scope(**payload["scope"]),
        )

        async def reserve(*args):
            return None

        monkeypatch.setattr(engine, "_guard", reserve)
        monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
        receipt = await engine.approve(
            "run", payload["action_id"], payload["digest"], command_id="approve"
        )
        assert receipt.apply_state == "applied"
        assert envelopes == [{"command_id": "approve", "payload": payload}]

    asyncio.run(run())


def test_pending_input_cannot_supply_an_observed_approval_identity(monkeypatch):
    from relf_agent.errors import ValidationError
    from tests.test_temporal_user_input import parts, question

    async def run():
        runtime, state = parts()
        pending = await question(runtime, state)
        assert pending["kind"] == "input"
        queries, envelopes = [], []

        class Handle:
            async def query(self, name, request):
                queries.append((name, request))
                return state.snapshot()

            async def execute_update(self, name, request):
                envelopes.append(request)
                return state.command(request["command_id"], request["payload"])

        client = SimpleNamespace(namespace="default", get_workflow_handle=lambda run_id: Handle())
        engine = TemporalEngine(client, task_queue="cold", release=runtime.manifest)

        async def reserve(*args):
            return None

        monkeypatch.setattr(engine, "_guard", reserve)
        with pytest.raises(ValidationError, match="Temporal operation was rejected"):
            await engine.approve(state.run_id, None, None, command_id="invalid")
        assert queries == [("view", {"scope": state.scope, "kind": "status"})]
        assert len(envelopes) == 1 and "observed_pending_approval" not in envelopes[0]
        assert state.snapshot()["pending"] == [pending]

    asyncio.run(run())


@pytest.mark.parametrize("metadata", [{}, {"observed_pending_approval": False}])
def test_missing_or_false_hint_preserves_original_immediate_rejection(monkeypatch, metadata):
    async def run():
        cold, _, _, _, payload = runs(monkeypatch)
        monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
        receipt = await cold.command({"command_id": "approve", "payload": payload, **metadata})
        assert receipt["apply_state"] == "rejected"
        assert receipt["outcome"] == {"error": "validation_error"}
        assert not any(a["kind"] == "tool" for a in cold.state.actions)

    asyncio.run(run())


@pytest.mark.parametrize("flag", [None, 1, "true", {}, []])
def test_invalid_observation_hint_is_rejected_before_any_command_fact(monkeypatch, flag):
    async def run():
        cold, _, _, _, payload = runs(monkeypatch)
        before = deepcopy(vars(cold.state))
        monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
        with pytest.raises(ApplicationError) as error:
            await cold.command(
                {
                    "command_id": "approve",
                    "payload": payload,
                    "observed_pending_approval": flag,
                }
            )
        assert error.value.type == "validation_error"
        assert vars(cold.state) == before

    asyncio.run(run())


def test_false_hint_preserves_original_cancel_semantics(monkeypatch):
    async def run():
        cold, _, _, _, payload = runs(monkeypatch)
        monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
        receipt = await cold.command(
            {
                "command_id": "cancel",
                "payload": {"kind": "cancel", "scope": payload["scope"]},
                "observed_pending_approval": False,
            }
        )
        assert receipt["apply_state"] == "applied"
        assert cold.state.state == "cancelled"

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["cancel", "drive", "reconcile"])
def test_approval_hint_cannot_change_other_control_semantics(monkeypatch, kind):
    async def run():
        cold, _, _, _, payload = runs(monkeypatch)
        before = deepcopy(vars(cold.state))
        monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
        with pytest.raises(ApplicationError) as error:
            await cold.command(
                {
                    "command_id": "control",
                    "payload": {**payload, "kind": kind},
                    "observed_pending_approval": True,
                }
            )
        assert error.value.type == "validation_error"
        assert vars(cold.state) == before

    asyncio.run(run())


@pytest.mark.parametrize("command_id", [None, ""])
def test_invalid_command_id_is_rejected_before_waiting(monkeypatch, command_id):
    async def run():
        cold, _, _, _, payload = runs(monkeypatch)
        before = deepcopy(vars(cold.state))
        monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
        with pytest.raises(ApplicationError) as error:
            await cold.command(
                {
                    "command_id": command_id,
                    "payload": payload,
                    "observed_pending_approval": True,
                }
            )
        assert error.value.type == "validation_error"
        assert vars(cold.state) == before

    asyncio.run(run())


def test_scope_is_authorized_before_waiting_even_for_an_existing_receipt(monkeypatch):
    async def run():
        cold, observed, _, _, payload = runs(monkeypatch)
        monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
        receipt = observed.state.command("approve", payload)
        cold.state.receipts["approve"] = receipt
        foreign = {**payload, "scope": {"workspace": "foreign", "principal": "owner"}}
        before = deepcopy(vars(cold.state))
        with pytest.raises(ApplicationError) as error:
            await cold.command(
                {
                    "command_id": "approve",
                    "payload": foreign,
                    "observed_pending_approval": True,
                }
            )
        assert error.value.type == "authorization_denied"
        assert vars(cold.state) == before

    asyncio.run(run())


@pytest.mark.parametrize("end", ["cancel", "model-failure"])
def test_terminal_transition_releases_the_observed_approval_wait(monkeypatch, end):
    async def run():
        cold, _, model, _, payload = runs(monkeypatch)
        wait = WaitCondition()
        monkeypatch.setattr(workflow, "wait_condition", wait)
        task = asyncio.create_task(
            cold.command(
                {
                    "command_id": "approve",
                    "payload": payload,
                    "observed_pending_approval": True,
                }
            )
        )
        try:
            await wait.start(task)
            if end == "cancel":
                await cold.command(
                    {
                        "command_id": "cancel",
                        "payload": {"kind": "cancel", "scope": payload["scope"]},
                    }
                )
            else:
                cold.state.accept_failure(model["id"], {"ok": False, "code": "model_failed"})
            wait.changed.set()
            receipt = await task
            assert receipt["outcome"] == {"rejected": True, "reason": "target_closed"}
            assert not any(e["kind"] == "approval_applied" for e in cold.state.event_log)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


@pytest.mark.parametrize("change", ["digest", "already-approved"])
def test_restored_action_still_requires_original_digest_and_pending_status(monkeypatch, change):
    async def run():
        cold, _, model, response, payload = runs(monkeypatch)
        wait = WaitCondition()
        monkeypatch.setattr(workflow, "wait_condition", wait)
        if change == "digest":
            payload["digest"] = "wrong"
        task = asyncio.create_task(
            cold.command(
                {
                    "command_id": "approve",
                    "payload": payload,
                    "observed_pending_approval": True,
                }
            )
        )
        try:
            await wait.start(task)
            cold.state.accept_model(model["id"], response)
            assert cold.state.next_operation() is None
            if change == "already-approved":
                cold.state.command("other-approval", payload)
            wait.changed.set()
            receipt = await task
            assert receipt["apply_state"] == "rejected"
            assert receipt["outcome"] == {"error": "validation_error"}
            action = next(a for a in cold.state.actions if a["id"] == payload["action_id"])
            assert action["approved"] is (change == "already-approved")
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_observed_batched_approval_waits_for_the_preceding_read_result(monkeypatch):
    async def run():
        cold, observed, model, response, payload = runs(monkeypatch, preceding_read=True)
        cold.state.accept_model(model["id"], response)
        lookup, _ = cold.state.next_operation()
        target = next(a for a in cold.state.actions if a["id"] == payload["action_id"])
        assert lookup["tool"] == "lookup" and lookup["status"] == "executing"
        assert target["status"] == "ready" and target["approved"] is False
        assert observed.state.snapshot()["pending"][0]["action_id"] == target["id"]
        wait = WaitCondition()
        monkeypatch.setattr(workflow, "wait_condition", wait)
        task = asyncio.create_task(
            cold.command(
                {
                    "command_id": "approve",
                    "payload": payload,
                    "observed_pending_approval": True,
                }
            )
        )
        try:
            await wait.start(task)
            assert not wait.predicate() and not task.done()
            assert "approve" not in cold.state.receipts
            await cold.command(
                {
                    "command_id": "drive",
                    "payload": {"kind": "drive", "scope": payload["scope"]},
                }
            )
            assert not wait.predicate() and not task.done()
            cold.state.accept_tool(lookup["id"], {"ok": True, "result": "lookup-result"})
            assert cold.state.next_operation() is None
            assert target["status"] == "waiting_approval"
            wait.changed.set()
            receipt = await task
            assert receipt["apply_state"] == "applied"
            assert target["approved"] is True and target["status"] == "ready"
            assert lookup["status"] == "completed" and lookup["result"] == "lookup-result"
            assert [a["id"] for a in cold.state.actions] == [
                a["id"] for a in observed.state.actions
            ]
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


@pytest.mark.parametrize("status", ["outcome-unknown", "completed"])
def test_previously_dispatched_target_retains_original_approval_rejection(monkeypatch, status):
    async def run():
        _, observed, _, _, payload = runs(monkeypatch)
        observed.state.command("first-approval", payload)
        target, _ = observed.state.next_operation()
        if status == "outcome-unknown":
            observed.state.operation_unknown(target["id"], "reply_lost")
        else:
            observed.state.accept_tool(target["id"], {"ok": True, "result": "original"})
        before = deepcopy(target)
        wait = WaitCondition()
        monkeypatch.setattr(workflow, "wait_condition", wait)
        receipt = await observed.command(
            {
                "command_id": "second-approval",
                "payload": payload,
                "observed_pending_approval": True,
            }
        )
        assert receipt["apply_state"] == "rejected"
        assert receipt["outcome"] == {"error": "validation_error"}
        assert target == before

    asyncio.run(run())


def test_repeated_observed_approval_uses_original_receipt_and_rejects_changed_payload(monkeypatch):
    async def run():
        _, observed, _, _, payload = runs(monkeypatch)
        wait = WaitCondition()
        monkeypatch.setattr(workflow, "wait_condition", wait)
        request = {"command_id": "approve", "payload": payload, "observed_pending_approval": True}
        first = await observed.command(request)
        before = deepcopy(vars(observed.state))
        monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
        assert await observed.command(request) == first
        assert vars(observed.state) == before
        with pytest.raises(ApplicationError) as error:
            await observed.command({**request, "payload": {**payload, "approved": False}})
        assert error.value.type == "idempotency_conflict"
        assert vars(observed.state) == before

    asyncio.run(run())


def test_composite_parent_still_requires_the_original_child_run(monkeypatch):
    from relf_agent import GraphNode, GraphWorkflowSpec
    from relf_agent.temporal_parent_state import TemporalParentState
    from relf_agent.temporal_parent_workflow import TemporalParentWorkflow

    async def run():
        _, observed, _, _, payload = runs(monkeypatch)
        runtime = TemporalRuntime(providers={"default": Provider()}, tools=ToolRegistry())
        definition = GraphWorkflowSpec("graph", [GraphNode("a", agent=AgentSpec("a", "Answer"))])
        parent = object.__new__(TemporalParentWorkflow)
        parent.state = TemporalParentState(
            "parent",
            payload["scope"],
            "submit-parent",
            submission_request(definition, "task"),
            runtime.orchestration_release,
        )
        parent.wake_revision = 0
        monkeypatch.setattr(workflow, "wait_condition", forbidden_wait)
        receipt = await parent.command(
            {
                "command_id": "approve",
                "payload": payload,
                "observed_pending_approval": True,
            }
        )
        assert receipt["apply_state"] == "rejected"
        assert receipt["outcome"] == {"error": "validation_error"}
        assert all(a["approved"] is False for a in observed.state.actions if a["kind"] == "tool")

    asyncio.run(run())
