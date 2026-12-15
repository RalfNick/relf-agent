"""Opt-in Claude snapshot tool on Temporal's existing managed Action lane."""

import asyncio
import json
from dataclasses import asdict
from datetime import timedelta

from . import claude_readonly_worker as worker
from .claude_readonly_runner import ClaudeReadOnlyRunner, _retire
from .component_fingerprint import executable_digest
from .delegated_coding import CODING_INPUT_SCHEMA
from .errors import (
    AuthorizationDenied,
    CoordinatorBusy,
    DefinitionMismatch,
    ExecutionHostFailed,
    ValidationError,
)
from .executors import DispatchEnvelope
from .sandbox import validate_sandbox_result
from .task_controls import _binding
from .tools import ToolRegistry, ToolSpec
from .types import digest

_PROFILE = "claude-snapshot-temporal-v1"


def _implementation():
    return digest(
        {
            name: executable_digest(getattr(_TemporalClaudeTool, name))
            for name in ("__call__", "_check", "_read", "_settle", "_stop_cancelled")
        }
    )


class _TemporalClaudeTool:
    def __init__(self, runner, client, name):
        self._runner, self._client, self._name = runner, client, name
        self._identity = runner.identity
        self._namespace = client.namespace
        self._handle_binding = _binding(client.get_workflow_handle)
        self._implementation_pin = _implementation()
        self._registration = {
            "profile": _PROFILE,
            "runner": self._identity,
            "namespace": self._namespace,
            "implementation": self._implementation_pin,
        }
        self._active_invocation = None

    @property
    def active_invocation(self):
        return self._active_invocation

    def _check(self):
        if (
            self._runner.identity != self._identity
            or self._client.namespace != self._namespace
            or _binding(self._client.get_workflow_handle) != self._handle_binding
            or _implementation() != self._implementation_pin
        ):
            raise DefinitionMismatch("Original Claude Worker registration changed")

    async def _read(self, handle, context, arguments):
        self._check()
        details = await handle.query(
            "view",
            {"kind": "diagnostics", "scope": asdict(context.scope)},
            rpc_timeout=timedelta(seconds=3),
        )
        self._check()
        snapshot = details["snapshot"]
        manifest = details["manifest"]
        tool = manifest["tools"][self._name]
        action = next((a for a in snapshot["actions"] if a["id"] == context.action_id), {})
        if (
            snapshot["run_id"] != context.run_id
            or "tool_execution_protocol" not in manifest
            or (manifest.get("effect_journal") or {}).get("kind") != "postgres-effect-journal"
            or tool["config"] != self._registration
            or tool["effect"] != "queryable_write"
            or tool["requires_approval"] is not True
            or action.get("tool") != self._name
            or action.get("arguments") != arguments
            or action.get("approved") is not True
            or action.get("effect_key") != context.effect_key
            or not any(item.get("id") == context.attempt_id for item in action.get("attempts", ()))
        ):
            raise AuthorizationDenied("Claude requires the approved original History Action")
        return snapshot, action, tool

    async def _settle(self, sandbox, task, context, locator):
        """Return only after the exact Sandbox execution has physically settled."""
        key = locator["invocation_id"]
        try:
            result = validate_sandbox_result(task.result(), key)
        except (Exception, asyncio.CancelledError):
            result = None
        while True:
            try:
                if sandbox.identity != self._identity["sandbox"]:
                    raise DefinitionMismatch("Original Claude Sandbox changed during stop")
                if result is not None:
                    absent = await sandbox.observe(context.scope, key)
                    if absent.state == "not_found":
                        return result
                stopped = await sandbox._tracked(_retire, sandbox, context.scope, locator)
            except Exception:
                stopped = None
            if stopped is not None:
                if result is None:
                    raise ExecutionHostFailed("Original Claude Worker outcome is unknown") from None
                return result
            # Without positive evidence we must retain the Activity. In
            # particular, a missing container after an ambiguous CREATE
            # cannot be sent to History as actual Tool execution end.
            await asyncio.sleep(0.25)

    async def __call__(self, arguments, context):
        from temporalio import activity

        if not activity.in_activity():
            raise AuthorizationDenied("Claude Temporal tool requires an original Worker Activity")
        info = activity.info()
        if (
            info.workflow_id != context.run_id
            or info.workflow_run_id != context.execution_epoch
            or info.workflow_namespace != self._namespace
        ):
            raise AuthorizationDenied("Claude Temporal tool lost its original History epoch")
        handle = self._client.get_workflow_handle(context.run_id, run_id=context.execution_epoch)
        snapshot, action, tool = await self._read(handle, context, arguments)
        if snapshot["state"] != "running" or action["status"] != "executing":
            raise AuthorizationDenied("Original Claude History Action cannot start")
        if self._active_invocation is not None:
            raise CoordinatorBusy("Original Claude Temporal Runner already owns an invocation")
        envelope = DispatchEnvelope(context, tool, arguments, action["digest"])
        request = self._runner._request(envelope)
        locator = self._runner._locator(envelope, request)
        scope, key = context.scope, locator["invocation_id"]
        sandbox = self._runner._sandbox
        self._active_invocation = key
        task = asyncio.create_task(sandbox.run(scope, request, invocation_id=key))
        cancelled = False
        try:
            while not task.done():
                await asyncio.wait((task,), timeout=0.1)
                if task.done():
                    break
                if not cancelled:
                    try:
                        current, original, _ = await self._read(handle, context, arguments)
                        cancelled = (
                            current["state"] != "running" or original["status"] != "executing"
                        )
                    except Exception:
                        cancelled = True
                if cancelled:
                    try:
                        await sandbox.stop(scope, key)
                    except Exception:
                        pass  # The native owner and History end remain outstanding.
            result = await self._settle(sandbox, task, context, locator)
            current, original, _ = await self._read(handle, context, arguments)
            if current["state"] in {"cancelling", "cancelled"}:
                # The offline read-only Tool has no external writes to verify.
                # Settle with verified stop evidence so ordinary parent budgets
                # can drain. History will not feed this into another model turn.
                return {
                    "state": "stopped",
                    "reason": "cancelled",
                    "invocation_id": key,
                    "native_id": result.native_id,
                }
            if cancelled or current["state"] != "running" or original["status"] != "executing":
                raise ExecutionHostFailed("Original Claude History Action stopped")
            if result.exit_code != 0 or result.timed_out or result.truncated:
                raise ExecutionHostFailed("Original Claude Worker outcome is unknown")
            return worker.validate_result(json.loads(result.stdout))
        except asyncio.CancelledError:
            # Retain the owned native call if the observer for the Activity
            # is cancelled. Do not cancel the task that carries stop proof.
            cleanup = asyncio.create_task(self._stop_cancelled(sandbox, task, context, locator))
            while not cleanup.done():
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    pass
            cleanup.result()
            raise
        finally:
            self._active_invocation = None

    async def _stop_cancelled(self, sandbox, task, context, locator):
        while not task.done():
            try:
                await sandbox.stop(context.scope, locator["invocation_id"])
                await asyncio.wait((task,), timeout=0.25)
            except (Exception, asyncio.CancelledError):
                await asyncio.sleep(0.25)
        await self._settle(sandbox, task, context, locator)


def register_temporal_claude_tool(
    registry, runner, *, client, name="inspect_snapshot", cost=1, recovery_journal=None
):
    """Register fixed Claude I/O for an approved managed History Tool Action."""
    from temporalio.client import Client

    if (
        type(runner) is not ClaudeReadOnlyRunner
        or runner.identity["sdk_version"] != "0.2.189"
        or runner.identity["cli_version"] != "2.1.332"
        or type(client) is not Client
        or not isinstance(registry, ToolRegistry)
    ):
        raise ValidationError("Claude Temporal requires its verified SDK/CLI and explicit owner")
    adapter = _TemporalClaudeTool(runner, client, name)
    if recovery_journal is not None:
        from .claude_temporal_recovery import ClaudeRecovery

        adapter._recovery = ClaudeRecovery(recovery_journal)
        adapter._registration["recovery"] = adapter._recovery.identity
    registry.register(
        ToolSpec(
            name,
            "Inspect the approved text snapshot in a fixed Claude sandbox.",
            CODING_INPUT_SCHEMA,
            effect="queryable_write",
            requires_approval=True,
            cost=cost,
            config=adapter._registration,
        ),
        adapter,
    )
    return adapter
