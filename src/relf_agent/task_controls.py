"""Borrowed completed controls; the selected Engine retains execution authority."""

import copy
import inspect
from typing import Protocol, runtime_checkable

from ._dto_json import canonical_dto as _validate_json
from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .handoff import _completed
from .ports import is_async_callable, is_sync_callable
from .types import (
    CommandReceipt,
    RunDiagnostics,
    RunHandle,
    RunSnapshot,
    Scope,
    _require_text,
)


@runtime_checkable
class SyncTaskControls(Protocol):
    scope: Scope

    def submit(self, spec, input, *, command_id, budget=32, session_id=None) -> RunHandle: ...
    def status(self, run_id) -> RunSnapshot: ...
    def cancel(self, run_id, *, command_id) -> CommandReceipt: ...


@runtime_checkable
class AsyncTaskControls(Protocol):
    scope: Scope

    async def submit(self, spec, input, *, command_id, budget=32, session_id=None) -> RunHandle: ...
    async def status(self, run_id) -> RunSnapshot: ...
    async def cancel(self, run_id, *, command_id) -> CommandReceipt: ...


def _binding(method):
    # RuntimeInstance returns fresh @wraps wrappers on attribute access. Keep
    # wrapper code plus the original bound operation stable, not wrapper allocation.
    layers, seen = [], set()
    while hasattr(method, "__wrapped__"):
        if id(method) in seen:
            raise ValidationError("Task control wrapper cycle")
        seen.add(id(method))
        layers.append(getattr(method, "__code__", type(method)))
        method = method.__wrapped__
    if not callable(method):
        raise ValidationError("Task control wrapper has no callable target")
    implementation = getattr(method, "__func__", method)
    call = None
    if not inspect.isroutine(implementation):
        # Callable objects are valid ports. Pin their actual type-level entry
        # point as well as the object, including in-place function body changes.
        entry = type(implementation).__call__
        call = (entry, getattr(entry, "__code__", None))
    return (
        tuple(layers),
        getattr(method, "__self__", None),
        implementation,
        getattr(implementation, "__code__", None),
        call,
    )


class TaskControlBridge:
    """Pin one mode, Scope and control bindings on a borrowed authority.

    Sync controls finish on the coordinating thread; only native async work is
    awaited. The bridge never drives/closes/transfers Engine ownership. Refusal
    after a real call is not proof nothing happened: recover the original command.
    """

    def __init__(self, engine, scope):
        if not isinstance(scope, Scope) or getattr(engine, "scope", None) != scope:
            raise AuthorizationDenied("Trusted task control Scope mismatch")
        self._engine, self._scope = engine, scope
        self._async = is_async_callable(getattr(engine, "submit", None))
        predicate = is_async_callable if self._async else is_sync_callable
        names = ("submit", "status", "cancel")
        if not all(predicate(getattr(engine, name, None)) for name in names):
            raise ValidationError("Task controls must use one synchronous or native async mode")
        self._bindings = {name: _binding(getattr(engine, name)) for name in names}
        optional = getattr(engine, "send_input", None)
        if optional is not None:
            if not predicate(optional):
                raise ValidationError("User input control must use the registered control mode")
            self._bindings["send_input"] = _binding(optional)

    @property
    def scope(self):
        return self._scope

    def _check(self):
        if getattr(self._engine, "scope", None) != self.scope:
            raise AuthorizationDenied("Trusted task control Scope changed")
        predicate = is_async_callable if self._async else is_sync_callable
        for name, expected in self._bindings.items():
            current = getattr(self._engine, name, None)
            if not predicate(current) or _binding(current) != expected:
                raise DefinitionMismatch("Task control registration changed")

    def verify(self):
        """Revalidate before a host wakeup following other asynchronous I/O."""
        self._check()

    async def task_session(self, kind, *args, **kwargs):
        if kind not in {"open", "submit", "turn", "open_receipt", "submit_receipt"}:
            raise ValidationError("Invalid task Session operation")
        self._check()
        name = "task_session_" + kind
        operation = getattr(self._engine, name, None)
        if operation is None and kind in {"open_receipt", "submit_receipt"}:
            return None
        predicate = is_async_callable if self._async else is_sync_callable
        if not predicate(operation):
            raise ValidationError("Task Sessions require the original authority's control mode")
        binding = _binding(operation)
        if name in self._bindings and binding != self._bindings[name]:
            raise DefinitionMismatch("Task Session authority registration changed")
        self._bindings[name] = binding
        return await self._call(name, *args, **kwargs)

    def require_user_input_controls(self):
        self._check()
        if "send_input" not in self._bindings:
            raise ValidationError("Selected user input requires original send_input controls")

    def require_event_controls(self):
        """Opt in to the original reader without expanding legacy required ports."""
        self._check()
        method = getattr(self._engine, "events", None)
        predicate = is_async_callable if self._async else is_sync_callable
        if not predicate(method):
            raise ValidationError("Event reads must use the original control mode")
        binding = _binding(method)
        if "events" in self._bindings and self._bindings["events"] != binding:
            raise DefinitionMismatch("Event reader registration changed")
        self._bindings["events"] = binding
        self._check()

    async def events(self, run_id, *, after=0, limit=1000):
        if "events" not in self._bindings:
            raise ValidationError("Original event reader was not selected")
        return await self._call("events", run_id, after=after, limit=limit)

    async def page_root_runs(self, query):
        from .run_listing import RootRunListingUnsupported, RootRunPage, valid_timestamp

        self._check()
        method = getattr(self._engine, "page_root_runs", None)
        if method is None:
            raise RootRunListingUnsupported("Original authority has no scoped Run listing")
        predicate = is_async_callable if self._async else is_sync_callable
        if not predicate(method):
            raise ValidationError("Run listing must use the original control mode")
        binding = _binding(method)
        if "page_root_runs" in self._bindings and self._bindings["page_root_runs"] != binding:
            raise DefinitionMismatch("Run listing registration changed")
        self._bindings["page_root_runs"] = binding
        page = await self._call("page_root_runs", query)
        if (
            not isinstance(page, RootRunPage)
            or page.scope != self.scope
            or type(page.entries) is not tuple
            or type(page.total) is not int
            or not len(page.entries) <= page.total < 2**31
            or len(page.entries) > query.limit
        ):
            raise ValidationError("Invalid scoped Run page")
        previous = query.before
        identities = set()
        for entry in page.entries:
            if type(entry) is not tuple or len(entry) != 2 or not valid_timestamp(entry[0]):
                raise ValidationError("Invalid Run page entry")
            stamp, item = entry
            if not isinstance(item, RunSnapshot):
                raise ValidationError("Invalid Run page snapshot")
            _require_text(item.run_id, "Listed Run identity")
            self._validate_snapshot(item, item.run_id)
            key = (stamp, item.run_id)
            if (
                previous is not None
                and key >= previous
                or item.run_id in identities
                or query.run_id is not None
                and item.run_id != query.run_id
                or query.states is not None
                and item.state not in query.states
                or query.timestamp_after_ns is not None
                and (stamp == 0 or stamp < query.timestamp_after_ns)
            ):
                raise ValidationError("Run page differs from the original query")
            identities.add(item.run_id)
            previous = key
        return copy.deepcopy(page)

    async def parent_completion(self, run_id):
        from .parent_completion_inspection import ParentCompletionInspection

        self._check()
        method = getattr(self._engine, "parent_completion", None)
        predicate = is_async_callable if self._async else is_sync_callable
        if not predicate(method):
            raise ValidationError("Parent completion reads must use the original control mode")
        self._bindings["parent_completion"] = _binding(method)
        result = await self._call("parent_completion", run_id)
        if result is not None and (
            type(result) is not ParentCompletionInspection or result.run_id != run_id
        ):
            raise ValidationError("Parent completion observation differs from its original Run")
        return result

    async def workflow_progress(self, run_id):
        from .workflow_progress import WorkflowProgress, decode_workflow_progress

        self._check()
        method = getattr(self._engine, "workflow_progress", None)
        predicate = is_async_callable if self._async else is_sync_callable
        if not predicate(method):
            raise ValidationError("Workflow progress must use the original control mode")
        self._bindings["workflow_progress"] = _binding(method)
        value = await self._call("workflow_progress", run_id)
        if value is None:
            return None
        if type(value) is not WorkflowProgress or value.run_id != run_id:
            raise ValidationError("Workflow progress differs from its original Run")
        return decode_workflow_progress(value.to_dict())

    async def node_checkpoint(self, run_id, node_id, *, plan_revision):
        self.require_run_control("node_checkpoint")
        return await self._call("node_checkpoint", run_id, node_id, plan_revision=plan_revision)

    async def plan_revision(self, run_id, *, revision):
        from .workflow_plan_revision import WorkflowPlanRevision

        self.require_run_control("plan_revision")
        value = await self._call("plan_revision", run_id, revision=revision)
        if value is not None and type(value) is not WorkflowPlanRevision:
            raise ValidationError("Plan observation requires the original typed revision")
        return value

    async def patch_plan(self, run_id, proposal, *, expected_plan_revision, command_id):
        if "patch_plan" not in self._bindings:
            raise ValidationError("Original DAG patch control was not selected")
        return await self._call(
            "patch_plan",
            run_id,
            proposal,
            expected_plan_revision=expected_plan_revision,
            command_id=command_id,
        )

    def require_run_control(self, name):
        self._check()
        if name not in {
            "approve",
            "reconcile",
            "plan_revision",
            "node_checkpoint",
            "patch_plan",
            "task_messages",
            "task_submission_receipt",
            "task_submission_binding",
            "task_submission_receipt_by_binding",
        }:
            raise ValidationError("Unsupported optional Run control")
        method = getattr(self._engine, name, None)
        predicate = is_async_callable if self._async else is_sync_callable
        if not predicate(method):
            raise ValidationError("Run control must use the original control mode")
        binding = _binding(method)
        if name in self._bindings and self._bindings[name] != binding:
            raise DefinitionMismatch("Run control registration changed")
        self._bindings[name] = binding
        self._check()

    async def task_submission_receipt(self, spec, input, *, command_id, budget):
        name = "task_submission_receipt"
        if getattr(self._engine, name, None) is None:
            return None
        self.require_run_control(name)
        value = await self._call(name, spec, input, command_id=command_id, budget=budget)
        return self._applied_submission(value, command_id)

    async def task_submission_binding(self, spec, input, *, budget):
        from .submission_evidence import submission_binding

        bind, read = "task_submission_binding", "task_submission_receipt_by_binding"
        if getattr(self._engine, bind, None) is None or getattr(self._engine, read, None) is None:
            return None
        self.require_run_control(bind)
        self.require_run_control(read)
        value = await self._call(bind, spec, input, budget=budget)
        return None if value is None else submission_binding(value)

    async def task_submission_receipt_by_binding(self, command_id, binding):
        name = "task_submission_receipt_by_binding"
        if getattr(self._engine, name, None) is None:
            return None
        self.require_run_control(name)
        value = await self._call(name, command_id, binding)
        return self._applied_submission(value, command_id)

    def _applied_submission(self, value, command_id):
        if value is None:
            return None
        self._receipt(value, command_id, "submit")
        return copy.deepcopy(value) if value.apply_state == "applied" else None

    async def task_messages(self, run_id, context_id, *, limit, max_bytes):
        from .task_message_history import accept_projection

        self.require_run_control("task_messages")
        value = await self._call("task_messages", run_id, limit=limit, max_bytes=max_bytes)
        return accept_projection(value, run_id, context_id, limit=limit, max_bytes=max_bytes)

    async def approve(self, run_id, action_id, target_digest, *, command_id, approved=True):
        if "approve" not in self._bindings:
            raise ValidationError("Original approval control was not selected")
        value = await self._call(
            "approve", run_id, action_id, target_digest, command_id=command_id, approved=approved
        )
        self._receipt(value, command_id, "approve", run_id, allow_rejected=True)
        return copy.deepcopy(value)

    async def reconcile(self, run_id, action_id, result, *, command_id):
        if "reconcile" not in self._bindings:
            raise ValidationError("Original reconciliation control was not selected")
        value = await self._call("reconcile", run_id, action_id, result, command_id=command_id)
        self._receipt(value, command_id, "reconcile", run_id, allow_rejected=True)
        return copy.deepcopy(value)

    def require_input_discovery(self, *, composite=False):
        """Select optional observation ports without changing the legacy contract."""
        self._check()
        predicate = is_async_callable if self._async else is_sync_callable
        for name in ("diagnostics", "parent_run_id"):
            method = getattr(self._engine, name, None)
            if method is None:
                continue
            if not predicate(method):
                raise ValidationError("Input discovery must use the original control mode")
            binding = _binding(method)
            if name in self._bindings and self._bindings[name] != binding:
                raise DefinitionMismatch("Input discovery registration changed")
            self._bindings[name] = binding
        if composite and (
            "diagnostics" not in self._bindings
            or not self._async
            and "parent_run_id" not in self._bindings
        ):
            raise ValidationError("Composite user input requires verifiable original discovery")
        self._check()

    async def input_diagnostics(self, run_id):
        _require_text(run_id, "Run ID")
        info = await self._call("diagnostics", run_id)
        if (
            not isinstance(info, RunDiagnostics)
            or info.snapshot.run_id != run_id
            or info.snapshot.consistency != "authoritative"
            or len(info.release_digest) != 64
            or any(char not in "0123456789abcdef" for char in info.release_digest)
        ):
            raise ValidationError("Input discovery requires original RunDiagnostics")
        _validate_json(info)
        return copy.deepcopy(info)

    async def input_parent(self, run_id):
        _require_text(run_id, "Run ID")
        parent = await self._call("parent_run_id", run_id)
        if parent is not None:
            _require_text(parent, "Original parent Run ID")
        return parent

    async def pending_inputs(self, run_id):
        from .control_discovery import pending_inputs

        _require_text(run_id, "Run ID")
        return await pending_inputs(self, run_id)

    async def _call(self, name, *args, **kwargs):
        self._check()
        operation = getattr(self._engine, name)
        value = await operation(*args, **kwargs) if self._async else operation(*args, **kwargs)
        value = await _completed(value, "Task control " + name)
        self._check()
        return value

    @staticmethod
    def _receipt(value, command_id, kind, run_id=None, *, allow_rejected=False):
        if not isinstance(value, CommandReceipt):
            raise ValidationError("Task control must return a CommandReceipt")
        if (
            value.command_id != command_id
            or value.kind != kind
            or run_id is not None
            and value.run_id != run_id
            or value.record_state != "durably_recorded"
            or not isinstance(value.apply_state, str)
            or value.apply_state
            not in (
                {"applied", "pending", "rejected"} if allow_rejected else {"applied", "pending"}
            )
            or not isinstance(value.outcome, dict)
        ):
            raise ValidationError("Task control receipt does not match the request")
        _require_text(value.run_id, "Receipt Run ID")
        _validate_json(value)

    async def submit(self, spec, input, *, command_id, budget=32, session_id=None):
        _require_text(command_id, "Command ID")
        value = await self._call(
            "submit", spec, input, command_id=command_id, budget=budget, session_id=session_id
        )
        if not isinstance(value, RunHandle):
            raise ValidationError("Task submit must return a RunHandle")
        _require_text(value.run_id, "Run ID")
        self._receipt(value.receipt, command_id, "submit", value.run_id)
        return copy.deepcopy(value)

    async def status(self, run_id):
        _require_text(run_id, "Run ID")
        value = await self._call("status", run_id)
        self._validate_snapshot(value, run_id)
        return copy.deepcopy(value)

    @staticmethod
    def _validate_snapshot(value, run_id):
        if (
            not isinstance(value, RunSnapshot)
            or value.run_id != run_id
            or not isinstance(value.state, str)
            or value.state
            not in {
                "queued",
                "running",
                "waiting_approval",
                "waiting_reconciliation",
                "waiting_input",
                "outcome_unknown",
                "cancelling",
                "succeeded",
                "failed",
                "cancelled",
            }
            or type(value.state_revision) is not int
            or value.state_revision < 0
            or value.error is not None
            and not isinstance(value.error, dict)
            or not isinstance(value.pending, tuple)
            or not isinstance(value.actions, tuple)
            or any(not isinstance(item, dict) for item in (*value.pending, *value.actions))
        ):
            raise ValidationError("Task status returned an invalid snapshot")
        _validate_json(value)

    async def cancel(self, run_id, *, command_id):
        _require_text(run_id, "Run ID")
        _require_text(command_id, "Command ID")
        value = await self._call("cancel", run_id, command_id=command_id)
        self._receipt(value, command_id, "cancel", run_id, allow_rejected=True)
        return copy.deepcopy(value)

    async def send_input(
        self,
        run_id,
        pending_id,
        target_digest,
        value,
        *,
        command_id,
        expected_state_revision=None,
    ):
        from .user_input import input_reply_payload

        _require_text(command_id, "Command ID")
        if "send_input" not in self._bindings:
            raise ValidationError("Original task authority does not support user input")
        payload = input_reply_payload(
            run_id,
            pending_id,
            target_digest,
            value,
            expected_state_revision=expected_state_revision,
        )
        receipt = await self._call(
            "send_input",
            payload["run_id"],
            payload["pending_id"],
            payload["digest"],
            payload["value"],
            command_id=command_id,
            expected_state_revision=expected_state_revision,
        )
        self._receipt(receipt, command_id, "send_input", run_id, allow_rejected=True)
        return copy.deepcopy(receipt)
