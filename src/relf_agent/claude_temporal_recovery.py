"""Recover only physical stop and immutable receipts for an original Claude Action."""

import asyncio
import json
from dataclasses import asdict
from datetime import timedelta

from .claude_readonly_worker import validate_result
from .component_fingerprint import executable_digest
from .docker_sandbox_transport import NativeSandboxLease
from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .executors import EffectObservation, PythonToolExecutor
from .postgres_effect_retention import binding
from .sandbox import native_identity
from .temporal_journal import _binding as journal_key
from .types import canonical, digest

_NATIVE_STOP = "claude-native-stop-v1"
_RECOVERY_RESULT = "claude-temporal-stop"


def _implementation():
    return digest(
        [
            executable_digest(function)
            for function in (
                reconcile,
                _history_owner,
                _retire_original,
                _stop,
                _remove,
                _evidence,
                _cancelled_result,
            )
        ]
    )


class ClaudeRecovery:
    def __init__(self, journal):
        self.journal = journal
        self._dataset = binding(journal)
        self.identity = {
            "version": "1",
            "journal": journal.identity,
            "implementation": _implementation(),
        }

    def check(self, journal, expected):
        current = binding(journal)
        if (
            journal is not self.journal
            or current[0] is not self._dataset[0]
            or current[1:] != self._dataset[1:]
            or journal.identity != self.identity["journal"]
            or expected != self.identity
            or _implementation() != self.identity["implementation"]
        ):
            raise DefinitionMismatch("Original Claude recovery registration changed")


async def _history_owner(adapter, request, envelope, info):
    context = envelope.context
    client = adapter._client
    if (
        info.workflow_id != context.run_id
        or info.workflow_run_id != context.execution_epoch
        or info.workflow_namespace != client.namespace
    ):
        raise AuthorizationDenied("Claude recovery requires its original History epoch")
    handle = client.get_workflow_handle(context.run_id, run_id=context.execution_epoch)
    snapshot, action, _ = await adapter._read(handle, context, envelope.arguments)
    details = await handle.query(
        "view",
        {"kind": "diagnostics", "scope": asdict(context.scope)},
        rpc_timeout=timedelta(seconds=3),
    )
    adapter._check()
    owner = next(
        (
            item
            for item in details["workflow"]["tool_executions"]
            if item["action_id"] == context.action_id
        ),
        {},
    )
    proof = {
        "scope": request["scope"],
        "action_id": context.action_id,
        "release_digest": request["release_digest"],
        "execution_epoch": context.execution_epoch,
        "request_digest": digest(request),
        "invocation_id": owner.get("invocation_id"),
    }
    if (
        action["status"] != "outcome_unknown"
        or action["digest"] != envelope.operation_digest
        or not details["workflow"]["reconciliation_pending"]
        or owner.get("grant_allowed") is not True
        or owner.get("execution_epoch") != proof["execution_epoch"]
        or owner.get("request_digest") != proof["request_digest"]
        or not proof["invocation_id"]
    ):
        raise AuthorizationDenied("Claude recovery requires one admitted unknown original Action")
    return snapshot["state"], proof


async def _evidence(journal, envelope, claim, *, stopped_id=None):
    """Record a native stop before deleting it, without publishing a Tool result."""
    prefix, target = journal_key(envelope)
    async with journal._transaction(("temporal-effects", *prefix[:2], target)):
        record = await journal._record(prefix)
        if record is None:
            raise DefinitionMismatch(
                "Claude recovery requires original PostgreSQL dispatch evidence"
            )
        journal._validate_record(record, envelope, target)
        if record["attempt_id"] != envelope.context.attempt_id:
            raise DefinitionMismatch("Claude recovery differs from the original attempt")
        rows = await journal._execute(
            "SELECT result,evidence_digest FROM ralf_temporal_effect_evidence "
            "WHERE workspace=%s AND principal=%s "
            "AND effect_key=%s AND source=%s LIMIT 2",
            (*prefix, _NATIVE_STOP),
            fetch="all",
        )
        if rows:
            proof = json.loads(rows[0][0])
            if (
                len(rows) != 1
                or proof != {**claim, "native_id": proof["native_id"]}
                or rows[0][1] != digest([_NATIVE_STOP, proof])
                or (stopped_id is not None and proof["native_id"] != stopped_id)
            ):
                raise DefinitionMismatch("Original Claude stop evidence changed")
            return native_identity(proof["native_id"])
        if stopped_id is not None:
            proof = {**claim, "native_id": native_identity(stopped_id)}
            await journal._execute(
                "INSERT INTO ralf_temporal_effect_evidence "
                "(workspace,principal,effect_key,evidence_digest,result,source) "
                "VALUES (%s,%s,%s,%s,%s,%s)",
                (*prefix, digest([_NATIVE_STOP, proof]), canonical(proof), _NATIVE_STOP),
            )
        return stopped_id


def _stop(sandbox, scope, locator, expected):
    key = locator["invocation_id"]
    existing = sandbox._inspect(scope, key)
    if existing is None:
        return None
    native = existing["Id"]
    if existing["Config"]["Labels"].get("ralf.sandbox.request") != locator["request_digest"] or (
        expected is not None and native != expected
    ):
        raise DefinitionMismatch("Original Claude container or request changed")
    stopped = sandbox._stop(scope, key, native)
    # Absence without previously saved stop evidence does not prove who retired it.
    return native if stopped.state in {"created", "stopped"} else None


def _remove(sandbox, scope, locator, native):
    key = locator["invocation_id"]
    existing = sandbox._inspect(scope, key)
    if existing is not None:
        if (
            existing["Id"] != native
            or existing["Config"]["Labels"].get("ralf.sandbox.request") != locator["request_digest"]
        ):
            raise DefinitionMismatch("Original Claude container changed before retirement")
        sandbox._control.request("DELETE", "containers/" + native, accepted=(204, 404))
    return sandbox._inspect(scope, key) is None and sandbox._inspect(scope, key, native) is None


async def _retire_original(sandbox, journal, envelope, locator, proof):
    scope = envelope.context.scope
    key = locator["invocation_id"]
    claim = {"locator": locator, "history": proof}
    sandbox._scope(scope)
    sandbox._check()
    lease = NativeSandboxLease(sandbox._pin["leases"], sandbox._name(scope, key))
    try:
        saved = await _evidence(journal, envelope, claim)
        stopped = await sandbox._tracked(_stop, sandbox, scope, locator, saved)
        if stopped is not None:
            saved = await _evidence(journal, envelope, claim, stopped_id=stopped)
        if saved is not None and await sandbox._tracked(_remove, sandbox, scope, locator, saved):
            return saved
        return None
    finally:
        lease.close()


def _cancelled_result(locator, native):
    return {
        "state": "stopped",
        "reason": "cancelled",
        "invocation_id": locator["invocation_id"],
        "native_id": native_identity(native),
    }


async def reconcile(runtime, request, envelope, tool):
    from temporalio import activity

    from .claude_temporal import _TemporalClaudeTool
    from .temporal_state import RECONCILE_ACTIVITY
    from .temporal_tool_execution_activities import callbacks

    adapter = tool.handler
    recovery = getattr(adapter, "_recovery", None)
    if (
        type(adapter) is not _TemporalClaudeTool
        or type(recovery) is not ClaudeRecovery
        or type(runtime.executor) is not PythonToolExecutor
        or runtime.executor.registry is not runtime.tools
        or not activity.in_activity()
        or activity.info().activity_type != RECONCILE_ACTIVITY
    ):
        raise ValidationError("Claude recovery requires the fixed original Reconcile Activity")
    info = activity.info()
    journal = runtime.journal
    expected = tool.spec.config["recovery"]
    recovery.check(journal, expected)
    state, proof = await _history_owner(adapter, request, envelope, info)
    locator = adapter._runner._locator(envelope, adapter._runner._request(envelope))
    observation = await journal.observation(envelope)
    if observation is not None and observation.source == "tool-handler":
        # Only this original Python handler publishes a successful receipt
        # after its Sandbox result and actual retirement have been verified.
        result = observation.result
        if state in {"cancelling", "cancelled"} and type(result) is dict and "native_id" in result:
            if result != _cancelled_result(locator, result["native_id"]):
                raise DefinitionMismatch("Original Claude live stop receipt changed")
        else:
            validate_result(result)
    elif state in {"cancelling", "cancelled"}:
        operation = asyncio.create_task(
            _retire_original(adapter._runner._sandbox, journal, envelope, locator, proof)
        )
        try:
            native = await asyncio.shield(operation)
        except asyncio.CancelledError:
            # Native commands may be in a thread. Keep the lease until they
            # finish even if this Activity is being drained by the Worker.
            while not operation.done():
                try:
                    await asyncio.shield(operation)
                except asyncio.CancelledError:
                    pass
            operation.result()
            raise
        if native is None:
            return {"ok": False, "code": "claude_native_stop_unverified", "dispatched": False}
        stopped = _cancelled_result(locator, native)
        if observation is not None and (
            observation.source != _RECOVERY_RESULT or observation.result != stopped
        ):
            raise DefinitionMismatch("Original Claude recovery conflicts with recorded receipt")
        observation = EffectObservation(stopped, source=_RECOVERY_RESULT)
        await journal.received(envelope, observation)
        if await journal.observation(envelope) != observation:
            raise DefinitionMismatch("Original Claude recovery did not retain the first receipt")
    else:
        return {"ok": False, "code": "claude_cancel_required", "dispatched": False}
    recovery.check(runtime.journal, expected)
    adapter._check()
    _, publish = callbacks(adapter._client, request, info)
    await publish(proof)
    return {"ok": True, "result": observation.result, "source": observation.source}
