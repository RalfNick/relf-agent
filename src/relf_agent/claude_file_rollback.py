"""Compensate confirmed Claude publications through original managed Workspace writes."""

import json
from dataclasses import asdict

from . import claude_multi_file_worker as batch
from .binding_manifests import step_manifest
from .claude_file_edit import (
    _PUBLISH,
    _approval_digest,
    _json,
    _proposal,
    _register_workspace_write,
    _snapshot,
    _target,
)
from .claude_multi_file_edit import (
    _DRAFT,
    _arguments,
    _draft_files,
    _phase_name,
    _receipt,
    _selected_paths,
)
from .component_fingerprint import executable_digest
from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .tools import ToolRegistry
from .types import (
    AgentSpec,
    ModelResponse,
    RunDiagnostics,
    RunSnapshot,
    Scope,
    ToolCall,
    WorkflowSpec,
    canonical,
    digest,
)
from .workspace_write_tools import WritableWorkspaceToolSource
from .workspace_writes import WritableWorkspacePort, _version, validate_write_receipt, write_request

_CLOSED = frozenset({"succeeded", "failed", "cancelled"})


def _publication_plan(workspace, baseline, original, paths):
    if (
        type(original) is not RunDiagnostics
        or original.snapshot.consistency != "authoritative"
        or original.snapshot.state not in _CLOSED
    ):
        raise ValidationError("Claude rollback requires the authoritative closed publication Run")
    workflow = original.workflow or {}
    if (
        workflow.get("active_action") is not None
        or workflow.get("reconciliation_pending")
        or any(
            item.get("execution_stopped") is not True
            for item in workflow.get("tool_executions", ())
        )
    ):
        raise ValidationError("Original publication still requires execution or recovery")
    if (
        type(baseline) is not dict
        or set(baseline) != {"scope", "workspace", "snapshots"}
        or type(baseline["snapshots"]) is not list
        or any(type(item) is not dict for item in baseline["snapshots"])
    ):
        raise ValidationError("Claude rollback requires the original file baseline")
    try:
        scope = Scope(**baseline["scope"])
    except (TypeError, ValueError):
        raise ValidationError("Claude rollback requires the original Workspace Scope") from None
    dataset = digest(workspace.identity)
    if baseline["workspace"] != dataset:
        raise DefinitionMismatch("Claude rollback belongs to another Workspace")
    snapshots = [
        _snapshot(path, item)
        for path, item in zip(
            _selected_paths([item.get("path") for item in baseline["snapshots"]]),
            baseline["snapshots"],
            strict=True,
        )
    ]
    for snapshot in snapshots:
        batch.file_bytes(snapshot["text"])
    baseline = {**baseline, "snapshots": snapshots}
    origin = original.snapshot
    draft_provider = step_manifest(original.manifest, 0).get("providers", {}).get(_DRAFT, {})
    if (
        draft_provider.get("kind") != "claude-multi-file-edit-control"
        or draft_provider.get("version") != "1"
        or draft_provider.get("phase") != _DRAFT
        or draft_provider.get("baseline") != digest(baseline)
    ):
        raise DefinitionMismatch("Claude rollback baseline differs from the original draft release")
    drafts = [
        a
        for a in origin.actions
        if a.get("tool") == _DRAFT
        and a.get("node") == 0
        and a.get("status") == "completed"
        and a.get("approved") is True
    ]
    if len(drafts) != 1:
        raise ValidationError("Claude rollback requires one confirmed original draft")
    candidates = _draft_files(baseline, drafts[0]["result"])
    actions = [a for a in origin.actions if a.get("tool") == _PUBLISH]
    if len(actions) > len(snapshots):
        raise DefinitionMismatch("Claude rollback found unexpected publication Actions")
    entries = []
    for index, action in enumerate(actions):
        snapshot, item = snapshots[index], candidates[index]
        tool = step_manifest(original.manifest, index + 1).get("tools", {}).get(_PUBLISH, {})
        config = tool.get("config", {})
        if (
            tool.get("version") != "claude-multi-file-publish-1"
            or tool.get("effect") != "idempotent_write"
            or tool.get("requires_approval") is not True
            or digest(config.get("source", {}).get("workspace")) != dataset
            or action.get("node") != index + 1
            or action.get("call_id") != _phase_name(index)
            or action.get("arguments") != _arguments(snapshot, item)
            or action.get("digest")
            != _approval_digest(
                origin.run_id, action["id"], asdict(scope), tool, action["arguments"]
            )
            or len(entries) != index
        ):
            raise DefinitionMismatch(
                "Claude rollback found a different original publication Action"
            )
        if action["status"] != "completed":
            if action["status"] in {"executing", "receipt_received"} or (
                action.get("attempts")
                and workspace.query_write(scope, action["effect_key"]) is not None
            ):
                raise ValidationError(
                    "Reconcile the original publication Action before planning rollback"
                )
            continue
        if action.get("approved") is not True:
            raise DefinitionMismatch("Claude rollback requires the original publication approval")
        preserved = _receipt(
            scope, snapshot, item, action["result"], effect_key=action["effect_key"]
        )
        if workspace.query_write(scope, action["effect_key"]) != preserved:
            raise DefinitionMismatch(
                "Original publication receipt differs from durable Workspace evidence"
            )
        entries.append(
            {
                "path": snapshot["path"],
                "published_action_id": action["id"],
                "published_action_digest": action["digest"],
                "publication_receipt": preserved,
                "published_text": item["text"],
                "restore_text": snapshot["text"],
            }
        )
    if digest(workspace.identity) != dataset:
        raise DefinitionMismatch("Original Workspace changed while planning rollback")
    if paths is not None:
        if type(paths) not in (list, tuple) or not paths or len(paths) > batch.MAX_FILES:
            raise ValidationError("Select the confirmed published files to roll back")
        selection = {_target(path) for path in paths}
        if len(selection) != len(paths) or not selection <= {item["path"] for item in entries}:
            raise ValidationError("Rollback selection requires distinct confirmed published files")
        entries = [item for item in entries if item["path"] in selection]
    if not entries:
        raise ValidationError("Claude rollback requires a confirmed published file")
    return {
        "workspace": dataset,
        "scope": asdict(scope),
        "source_run_id": origin.run_id,
        "source_release_digest": _version(original.release_digest),
        "source_proposal_digest": digest([digest(baseline), candidates]),
        "files": list(reversed(entries)),
    }


def _phase(index):
    return f"claude_file_rollback_{index + 1}"


def _rollback_arguments(item):
    return {
        "path": item["path"],
        "expected_version": item["publication_receipt"]["file_version"],
        "text": item["restore_text"],
    }


def _rollback_receipt(scope, item, value, *, effect_key=None):
    if type(value) is not dict:
        raise ValidationError("Rollback requires its original Workspace effect receipt")
    if effect_key is None:
        effect_key = value.get("effect_key")
    if effect_key == item["publication_receipt"]["effect_key"]:
        raise DefinitionMismatch("Rollback requires a distinct original Action effect key")
    request, _ = write_request(
        scope, effect_key=effect_key, max_bytes=batch.MAX_FILE_BYTES, **_rollback_arguments(item)
    )
    return validate_write_receipt(value, scope, effect_key, request)


class _RollbackProvider:
    def __init__(self, plan, index):
        self._plan = plan
        self._index = index

    @property
    def identity(self):
        return {
            "kind": "claude-file-rollback-control",
            "version": "1",
            "phase": _phase(self._index),
            "plan_digest": digest(json.loads(self._plan)),
            "implementation": [
                executable_digest(fn)
                for fn in (
                    type(self).complete,
                    _json,
                    _phase,
                    _rollback_arguments,
                    _rollback_receipt,
                )
            ],
        }

    async def complete(self, messages, tools):
        if [item["function"]["name"] for item in tools] != [_PUBLISH]:
            raise ValidationError("Rollback phase requires its exact Workspace write grant")
        if len(messages) < 2 or [item["role"] for item in messages[:2]] != ["system", "user"]:
            raise ValidationError("Rollback requires its original turn input")
        plan = json.loads(self._plan)
        carry = _json(messages[1]["content"])
        index = self._index
        if (
            set(carry) != {"plan_digest", "receipts"}
            or carry["plan_digest"] != digest(plan)
            or type(carry["receipts"]) is not list
            or len(carry["receipts"]) != index
        ):
            raise ValidationError("Rollback requires its fixed plan and previous receipts")
        scope = Scope(**plan["scope"])
        for entry, receipt in zip(plan["files"][:index], carry["receipts"], strict=True):
            _rollback_receipt(scope, entry, receipt)
        turn = messages[2:]
        receipts = [item for item in turn if item["role"] == "tool"]
        phase = _phase(index)
        entry = plan["files"][index]
        if not receipts:
            if any(item["role"] == "assistant" for item in turn):
                raise ValidationError("Rollback cannot replace a previous Tool Action")
            return ModelResponse(
                tool_calls=(ToolCall(_PUBLISH, _rollback_arguments(entry), phase),)
            )
        if len(receipts) != 1 or receipts[0].get("tool_call_id") != phase:
            raise ValidationError("Rollback requires its original Tool Action receipt")
        receipt = _rollback_receipt(scope, entry, _json(receipts[0]["content"]))
        output = {**carry, "receipts": [*carry["receipts"], receipt]}
        if len(output["receipts"]) == len(plan["files"]):
            output.update(
                kind="claude-file-rollback-completed-v1", source_run_id=plan["source_run_id"]
            )
        return ModelResponse(output=output)


class _RollbackWorkspaceSource(WritableWorkspaceToolSource):
    def __init__(self, workspace, scope):
        self._scope = scope
        super().__init__(
            workspace, version="claude-file-rollback-1", max_bytes=batch.MAX_FILE_BYTES
        )

    @property
    def identity(self):
        return {
            **super().identity,
            "execution_scope": asdict(self._scope),
            "scope_guard": executable_digest(type(self)._execute),
        }

    def _execute(self, token, name, arguments, scope):
        if scope != self._scope:
            raise AuthorizationDenied("Rollback requires the original Workspace Scope")
        return super()._execute(token, name, arguments, scope)


class ClaudeFileRollback:
    """Restore confirmed batch files in reverse order, with fresh scoped approvals."""

    def __init__(
        self,
        workspace: WritableWorkspacePort,
        baseline: dict,
        original: RunDiagnostics,
        *,
        paths: list[str] | tuple[str, ...] | None = None,
    ):
        plan = _publication_plan(workspace, baseline, original, paths)
        self._plan = canonical(plan)
        self._plan_digest = digest(plan)
        self._count = len(plan["files"])
        self._source = _RollbackWorkspaceSource(workspace, Scope(**plan["scope"]))
        self._manifest = None

    @property
    def definition(self):
        return WorkflowSpec(
            "claude-file-rollback",
            tuple(
                AgentSpec(
                    _phase(i),
                    "Restore the approved original file bytes.",
                    (_PUBLISH,),
                    provider=_phase(i),
                    max_decisions=2,
                    max_context_chars=65536,
                )
                for i in range(self._count)
            ),
        )

    @property
    def providers(self):
        return {_phase(i): _RollbackProvider(self._plan, i) for i in range(self._count)}

    @property
    def input(self):
        return {"plan_digest": self._plan_digest, "receipts": []}

    async def tool_registry(self):
        registry = ToolRegistry()
        await _register_workspace_write(
            registry, self._source, "claude-file-rollback-1:" + self._plan_digest
        )
        self._manifest = canonical(registry.get(_PUBLISH).manifest)
        return registry

    def preview(self, status: RunSnapshot | None = None) -> dict:
        """Render the inverse diff, prior publication proof and current rollback approval."""
        plan = json.loads(self._plan)
        actions, pending, manifest = [], [], None
        if status is not None:
            if (
                type(status) is not RunSnapshot
                or status.consistency != "authoritative"
                or self._manifest is None
            ):
                raise ValidationError("Rollback review requires an authoritative rollback Run")
            actions = [a for a in status.actions if a.get("tool") == _PUBLISH]
            pending = [a for a in status.pending if a.get("tool") == _PUBLISH]
            if len(actions) > self._count or len(pending) > 1:
                raise ValidationError("Rollback review has unexpected Workspace Actions")
            manifest = json.loads(self._manifest)
        scope = Scope(**plan["scope"])
        files, approval = [], None
        open_for_approval = status is not None and status.state not in _CLOSED | {"cancelling"}
        for index, item in enumerate(plan["files"]):
            arguments = _rollback_arguments(item)
            published = item["publication_receipt"]
            change = _proposal(
                {
                    "scope": plan["scope"],
                    "workspace": plan["workspace"],
                    "snapshot": {"path": item["path"], "text": item["published_text"]},
                },
                item["restore_text"],
            )
            state, receipt = "not_started", None
            if index < len(actions):
                action = actions[index]
                seal = _approval_digest(
                    status.run_id,
                    action["id"],
                    plan["scope"],
                    manifest,
                    arguments,
                )
                if (
                    action.get("node") != index
                    or action.get("call_id") != _phase(index)
                    or action.get("digest") != seal
                    or action.get("arguments") != arguments
                    or (index and files[-1]["receipt"] is None)
                ):
                    raise DefinitionMismatch(
                        "Rollback review differs from the original ordered Action"
                    )
                state = action["status"]
                if state == "completed":
                    receipt = _rollback_receipt(
                        scope, item, action["result"], effect_key=action["effect_key"]
                    )
                if state == "waiting_approval" and open_for_approval:
                    if pending != [
                        {
                            "action_id": action["id"],
                            "digest": seal,
                            "tool": _PUBLISH,
                            "arguments": arguments,
                        }
                    ]:
                        raise DefinitionMismatch(
                            "Rollback pending approval differs from its original Action"
                        )
                    approval = {
                        "run_id": status.run_id,
                        "action_id": action["id"],
                        "digest": seal,
                        "path": item["path"],
                    }
            files.append(
                {
                    "path": item["path"],
                    "expected_version": arguments["expected_version"],
                    "published_action_id": item["published_action_id"],
                    "publication_receipt": published,
                    "diff": change["diff"],
                    "sha256": change["sha256"],
                    "state": state,
                    "receipt": receipt,
                }
            )
        if approval is None and pending and open_for_approval:
            raise DefinitionMismatch("Rollback pending approval has no original Action")
        return {
            "source_run_id": plan["source_run_id"],
            "source_proposal_digest": plan["source_proposal_digest"],
            "plan_digest": self._plan_digest,
            "run_id": None if status is None else status.run_id,
            "state": "not_submitted" if status is None else status.state,
            "files": files,
            "approval": approval,
        }

    async def aclose(self):
        await self._source.aclose()
