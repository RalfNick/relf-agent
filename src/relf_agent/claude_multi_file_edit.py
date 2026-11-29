"""Review a fixed Claude batch and publish each file through the original Workspace Action."""

import hashlib
import json
from dataclasses import asdict

from . import claude_multi_file_worker as batch
from .claude_file_edit import (
    _PUBLISH,
    _approval_digest,
    _file_tools,
    _json,
    _proposal,
    _snapshot,
    _target,
)
from .claude_model_sandbox import ClaudeMultiFileSandbox
from .claude_readonly_runner import ClaudeReadOnlyRunner
from .claude_readonly_worker import validate_result
from .component_fingerprint import executable_digest
from .errors import DefinitionMismatch, ValidationError
from .types import (
    AgentSpec,
    ModelResponse,
    RunSnapshot,
    Scope,
    ToolCall,
    WorkflowSpec,
    canonical,
    digest,
)
from .workspace import _utf8
from .workspace_write_tools import WritableWorkspaceToolSource
from .workspace_writes import validate_write_receipt, write_request

_DRAFT = "claude_files_draft"
_KIND = "claude-multi-file-edit-v1"
_INSTRUCTIONS = (
    "Read each selected file with the snapshot tool. Return one JSON object with a single "
    '"files" field that maps each supplied logical name to its complete replacement text. '
    "Use precisely the supplied logical names. "
    "Preserve unrelated content, including final newlines. Do not include explanations. "
    "Requested changes follow:\n"
)


def _selected_paths(paths):
    if type(paths) not in (tuple, list) or not batch.MIN_FILES <= len(paths) <= batch.MAX_FILES:
        raise ValidationError("Claude batch requires two or three selected files")
    paths = tuple(_target(path) for path in paths)
    if len({path.casefold() for path in paths}) != len(paths):
        raise ValidationError("Claude batch does not permit duplicate paths or case aliases")
    return paths


def capture_claude_files_baseline(workspace, scope, paths):
    """Read the original versions in the host's requested publication order."""
    if type(scope) is not Scope:
        raise ValidationError("Claude batch requires an explicit Workspace Scope")
    paths = _selected_paths(paths)
    dataset = digest(workspace.identity)
    snapshots = [
        _snapshot(path, workspace.read_text(scope, path, max_bytes=batch.MAX_FILE_BYTES))
        for path in paths
    ]
    if digest(workspace.identity) != dataset:
        raise DefinitionMismatch("Original Workspace changed while capturing the batch")
    return {"scope": asdict(scope), "workspace": dataset, "snapshots": snapshots}


def _phase_name(index):
    return _DRAFT if index is None else f"claude_files_publish_{index + 1}"


def _candidates(baseline, items):
    snapshots = baseline["snapshots"]
    if type(items) is not list or len(items) != len(snapshots):
        raise ValidationError("Claude batch lost its ordered staged files")
    for snapshot, item in zip(snapshots, items, strict=True):
        if type(item) is not dict or set(item) != {"base_sha256", "sha256", "text"}:
            raise ValidationError("Claude batch requires exact staged file evidence")
        body = batch.file_bytes(item["text"])
        if (
            item["text"] == snapshot["text"]
            or item["base_sha256"] != snapshot["sha256"]
            or item["sha256"] != hashlib.sha256(body).hexdigest()
        ):
            raise ValidationError("Claude batch candidate differs from its selected file evidence")
    return items


def _draft_files(baseline, value):
    result = validate_result(value)
    decoded = _json(result["text"])
    if (
        set(decoded) != {"files"}
        or result["reads"] < len(baseline["snapshots"])
        or result["denials"]
    ):
        raise ValidationError("Claude batch lacks the original isolated staging evidence")
    return _candidates(baseline, decoded["files"])


def _arguments(snapshot, item):
    return {"path": snapshot["path"], "expected_version": snapshot["version"], "text": item["text"]}


def _receipt(scope, snapshot, item, value, *, effect_key=None):
    if type(value) is not dict:
        raise ValidationError("Claude batch requires the original Workspace effect receipt")
    if effect_key is None:
        effect_key = value.get("effect_key")
    request, _ = write_request(
        scope,
        snapshot["path"],
        item["text"],
        snapshot["version"],
        effect_key,
        max_bytes=batch.MAX_FILE_BYTES,
    )
    return validate_write_receipt(value, scope, effect_key, request)


def _carry(baseline, value, index):
    if (
        set(value) != {"kind", "baseline", "files", "receipts"}
        or value["kind"] != _KIND
        or value["baseline"] != digest(baseline)
        or type(value["receipts"]) is not list
        or len(value["receipts"]) != index
    ):
        raise ValidationError(
            "Claude batch publish requires the original ordered proposal and receipts"
        )
    files = _candidates(baseline, value["files"])
    scope = Scope(**baseline["scope"])
    for ordinal, receipt in enumerate(value["receipts"]):
        _receipt(scope, baseline["snapshots"][ordinal], files[ordinal], receipt)
    return value


class _BatchProvider:
    def __init__(self, baseline, index):
        self._baseline = canonical(baseline)
        self._index = index

    @property
    def identity(self):
        return {
            "kind": "claude-multi-file-edit-control",
            "version": "1",
            "phase": _phase_name(self._index),
            "baseline": digest(json.loads(self._baseline)),
            "instructions": digest(_INSTRUCTIONS),
            "implementation": [
                executable_digest(fn)
                for fn in (
                    type(self).complete,
                    _phase_name,
                    _draft_files,
                    _arguments,
                    _candidates,
                    _receipt,
                    _carry,
                    _json,
                    batch.file_bytes,
                )
            ],
        }

    async def complete(self, messages, tools):
        baseline = json.loads(self._baseline)
        index = self._index
        call_id = _phase_name(index)
        tool = _DRAFT if index is None else _PUBLISH
        if [item["function"]["name"] for item in tools] != [tool]:
            raise ValidationError("Claude batch phase requires its exact tool grant")
        if len(messages) < 2 or [item["role"] for item in messages[:2]] != ["system", "user"]:
            raise ValidationError("Claude batch phase requires its original turn input")
        user = messages[1]["content"]
        receipts = [item for item in messages[2:] if item["role"] == "tool"]
        if not receipts and any(item["role"] == "assistant" for item in messages[2:]):
            raise ValidationError("Claude batch cannot replace a previous Tool Action")
        if receipts and (len(receipts) != 1 or receipts[0].get("tool_call_id") != call_id):
            raise ValidationError("Claude batch requires its original Tool Action receipt")
        if index is None:
            if not receipts:
                _utf8(user, "Claude file batch request", max_bytes=4096)
                if not user.strip() or "\0" in user:
                    raise ValidationError("Claude file batch requires a nonempty request")
                return ModelResponse(
                    tool_calls=(ToolCall(tool, {"task": _INSTRUCTIONS + user}, call_id),)
                )
            return ModelResponse(
                output={
                    "kind": _KIND,
                    "baseline": digest(baseline),
                    "files": _draft_files(baseline, _json(receipts[0]["content"])),
                    "receipts": [],
                }
            )
        carry = _carry(baseline, _json(user), index)
        snapshot, item = baseline["snapshots"][index], carry["files"][index]
        if not receipts:
            return ModelResponse(tool_calls=(ToolCall(tool, _arguments(snapshot, item), call_id),))
        receipt = _receipt(
            Scope(**baseline["scope"]), snapshot, item, _json(receipts[0]["content"])
        )
        confirmed = [*carry["receipts"], receipt]
        if len(confirmed) == len(baseline["snapshots"]):
            return ModelResponse(
                output={
                    "kind": "claude-multi-file-published-v1",
                    "proposal_digest": digest([carry["baseline"], carry["files"]]),
                    "receipts": confirmed,
                }
            )
        return ModelResponse(output={**carry, "receipts": confirmed})


class ClaudeMultiFileEdit:
    """An ordered batch. Each original Workspace Action requires its own approval."""

    def __init__(self, sandbox, workspace, baseline, *, timeout=90):
        if (
            type(sandbox) is not ClaudeMultiFileSandbox
            or type(baseline) is not dict
            or set(baseline) != {"scope", "workspace", "snapshots"}
            or type(baseline["snapshots"]) is not list
            or any(type(item) is not dict for item in baseline["snapshots"])
        ):
            raise ValidationError("Claude batch requires its fixed sandbox and baseline")
        sandbox_identity = sandbox.identity
        if baseline["workspace"] != digest(workspace.identity) or sandbox_identity["scopes"] != [
            baseline["scope"]
        ]:
            raise DefinitionMismatch(
                "Claude batch baseline differs from the selected Workspace or Scope"
            )
        paths = _selected_paths([item.get("path") for item in baseline["snapshots"]])
        snapshots = [
            _snapshot(path, item) for path, item in zip(paths, baseline["snapshots"], strict=True)
        ]
        for snapshot in snapshots:
            batch.file_bytes(snapshot["text"])
        self._baseline = canonical({**baseline, "snapshots": snapshots})
        self._count = len(paths)
        self.runner = ClaudeReadOnlyRunner(
            sandbox,
            documents={batch.slot_name(i): item["text"] for i, item in enumerate(snapshots)},
            model=sandbox_identity["claude_model_egress"]["policy"]["model"],
            cli_version="2.1.332",
            timeout=timeout,
        )
        self._source = WritableWorkspaceToolSource(
            workspace, version="claude-multi-file-edit-1", max_bytes=batch.MAX_FILE_BYTES
        )
        self._publish_manifest = None

    @property
    def definition(self):
        draft = AgentSpec(
            _DRAFT,
            "Stage the selected isolated files.",
            (_DRAFT,),
            provider=_DRAFT,
            max_decisions=2,
        )
        steps = [
            AgentSpec(
                _phase_name(i),
                "Publish one reviewed Workspace file.",
                (_PUBLISH,),
                provider=_phase_name(i),
                max_decisions=2,
                max_context_chars=65536,
            )
            for i in range(self._count)
        ]
        return WorkflowSpec("claude-multi-file-edit", (draft, *steps))

    @property
    def providers(self):
        baseline = json.loads(self._baseline)
        return {_phase_name(i): _BatchProvider(baseline, i) for i in (None, *range(self._count))}

    async def tool_registry(self, *, temporal_client=None, recovery_journal=None):
        registry = await _file_tools(
            self.runner,
            self._source,
            temporal_client,
            recovery_journal,
            draft=_DRAFT,
            publish_version="claude-multi-file-publish-1",
        )
        self._publish_manifest = canonical(registry.get(_PUBLISH).manifest)
        return registry

    def preview(self, status):
        """Return every original diff and receipt, and only the current actionable approval."""
        if (
            type(status) is not RunSnapshot
            or status.consistency != "authoritative"
            or self._publish_manifest is None
        ):
            raise ValidationError("Claude batch review requires an authoritative original Run")
        drafts = [
            a for a in status.actions if a.get("tool") == _DRAFT and a["status"] == "completed"
        ]
        if len(drafts) != 1:
            raise ValidationError("Claude batch has no single completed draft")
        baseline = json.loads(self._baseline)
        scope = Scope(**baseline["scope"])
        items = _draft_files(baseline, drafts[0]["result"])
        manifest = json.loads(self._publish_manifest)
        actions = [a for a in status.actions if a.get("tool") == _PUBLISH]
        pending = [a for a in status.pending if a.get("tool") == _PUBLISH]
        if len(actions) > self._count or len(pending) > 1:
            raise ValidationError("Claude batch review has unexpected publication Actions")
        changes, approval = [], None
        for i, (snapshot, item) in enumerate(zip(baseline["snapshots"], items, strict=True)):
            change = _proposal(
                {
                    "scope": baseline["scope"],
                    "workspace": baseline["workspace"],
                    "snapshot": snapshot,
                },
                item["text"],
            )
            state, receipt = "not_started", None
            if i < len(actions):
                action = actions[i]
                arguments = _arguments(snapshot, item)
                target = _approval_digest(
                    status.run_id, action["id"], baseline["scope"], manifest, arguments
                )
                if (
                    action["node"] != i + 1
                    or action["call_id"] != _phase_name(i)
                    or action["arguments"] != arguments
                    or action["digest"] != target
                    or (i and changes[-1]["receipt"] is None)
                ):
                    raise ValidationError(
                        "Claude batch review differs from the original publication order"
                    )
                state = action["status"]
                if state == "completed":
                    receipt = _receipt(
                        scope, snapshot, item, action["result"], effect_key=action["effect_key"]
                    )
                if state == "waiting_approval" and status.state not in {
                    "failed",
                    "cancelled",
                    "cancelling",
                    "succeeded",
                }:
                    if pending != [
                        {
                            "action_id": action["id"],
                            "digest": target,
                            "tool": _PUBLISH,
                            "arguments": arguments,
                        }
                    ]:
                        raise ValidationError(
                            "Claude batch pending approval differs from the original Action"
                        )
                    approval = {
                        "run_id": status.run_id,
                        "action_id": action["id"],
                        "digest": target,
                        "path": snapshot["path"],
                    }
            changes.append(
                {
                    "path": snapshot["path"],
                    "expected_version": snapshot["version"],
                    "base_sha256": snapshot["sha256"],
                    "sha256": item["sha256"],
                    "diff": change["diff"],
                    "state": state,
                    "receipt": receipt,
                }
            )
        if (
            approval is None
            and pending
            and status.state not in {"failed", "cancelled", "cancelling", "succeeded"}
        ):
            raise ValidationError("Claude batch pending approval lost its original Action")
        return {
            "run_id": status.run_id,
            "state": status.state,
            "proposal_digest": digest([digest(baseline), items]),
            "files": changes,
            "approval": approval,
        }

    async def aclose(self):
        await self.runner.aclose()
        await self._source.aclose()
