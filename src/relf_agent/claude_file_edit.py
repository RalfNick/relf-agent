"""Single-file Claude draft and reviewed Workspace publish on one ordinary Run."""

import difflib
import hashlib
import json
import re
from dataclasses import asdict

from . import claude_file_worker as file
from .claude_model_sandbox import ClaudeFileSandbox
from .claude_readonly_runner import ClaudeReadOnlyRunner
from .claude_readonly_worker import validate_result
from .component_fingerprint import executable_digest
from .delegated_coding import register_coding_tool
from .errors import DefinitionMismatch, ValidationError
from .tool_sources import ToolPolicy, register_tool_source
from .tools import ToolRegistry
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
from .workspace import _path, _utf8
from .workspace_tools import _adopt
from .workspace_write_tools import WritableWorkspaceToolSource
from .workspace_writes import _version, validate_write_receipt, write_request

_DRAFT = "claude_file_draft"
_PUBLISH = "workspace_write_text"
_FILE_PART = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,95}")
_INSTRUCTIONS = (
    "Read target.txt with the snapshot tool. Produce the complete replacement as a JSON "
    'object with exactly one key "text". Keep all unrelated content. Do not put a path, '
    "diff or explanation in the response. Requested change follows:\n"
)


def _target(path):
    parts = _path(path)
    if len(path) > 256 or any(_FILE_PART.fullmatch(part) is None for part in parts):
        raise ValidationError("Claude file edit requires a reviewable relative path")
    return path


def _snapshot(path, value):
    snapshot = _adopt("workspace_read_text", {"path": path}, value, file.MAX_FILE_BYTES, 1)
    _version(snapshot["version"])
    file.file_text(snapshot["text"])
    return snapshot


def capture_claude_file_baseline(workspace, scope, path):
    """Read one selected Workspace version. Keep this JSON with the assembly for restarts."""
    if type(scope) is not Scope:
        raise ValidationError("Claude file edit requires an explicit Workspace Scope")
    _target(path)
    dataset = digest(workspace.identity)
    snapshot = workspace.read_text(scope, path, max_bytes=file.MAX_FILE_BYTES)
    if digest(workspace.identity) != dataset:
        raise DefinitionMismatch("Original Workspace changed while capturing the baseline")
    return {
        "scope": asdict(scope),
        "workspace": dataset,
        "snapshot": _snapshot(path, snapshot),
    }


def _proposal(baseline, text):
    before = baseline["snapshot"]
    body = file.file_text(text)
    if text == before["text"]:
        raise ValidationError("Claude produced no file change")
    path = before["path"]
    lines = difflib.unified_diff(
        before["text"].splitlines(keepends=True),
        text.splitlines(keepends=True),
        fromfile="a/" + path,
        tofile="b/" + path,
    )
    diff = "".join(
        line if line.endswith("\n") else line + "\n\\ No newline at end of file\n" for line in lines
    )
    _utf8(diff, "Claude file review diff", max_bytes=12288)
    return {
        "kind": "claude-file-edit-v1",
        "baseline": digest(baseline),
        "sha256": hashlib.sha256(body).hexdigest(),
        "text": text,
        "diff": diff,
    }


def _json(value):
    try:
        result = json.loads(value, object_pairs_hook=file._object)
    except (TypeError, ValueError, RecursionError):
        raise ValidationError("Claude file workflow requires original JSON evidence") from None
    if type(result) is not dict:
        raise ValidationError("Claude file workflow requires original JSON evidence")
    return result


def _reviewed(baseline, value):
    change = _json(value)
    if "text" not in change or change != _proposal(baseline, change["text"]):
        raise ValidationError("Claude file proposal differs from its original baseline")
    return {
        "path": baseline["snapshot"]["path"],
        "expected_version": baseline["snapshot"]["version"],
        "text": change["text"],
    }


async def _file_tools(runner, source, temporal_client, recovery_journal, *, draft, publish_version):
    if (temporal_client is None) != (recovery_journal is None):
        raise ValidationError(
            "Temporal Claude file editing requires its client and recovery journal"
        )
    registry = ToolRegistry()
    if temporal_client is None:
        register_coding_tool(registry, runner, name=draft)
    else:
        from .claude_temporal import register_temporal_claude_tool

        register_temporal_claude_tool(
            registry, runner, client=temporal_client, name=draft, recovery_journal=recovery_journal
        )
    await _register_workspace_write(registry, source, publish_version)
    return registry


async def _register_workspace_write(registry, source, publish_version):
    await register_tool_source(
        registry,
        source,
        policies={
            _PUBLISH: ToolPolicy(
                publish_version,
                effect="idempotent_write",
                requires_approval=True,
                effect_key_argument="effect_key",
                reconciler=source.reconcile,
            ),
        },
    )


def _approval_digest(run_id, action_id, scope, manifest, arguments):
    return digest(
        {
            "run_id": run_id,
            "action_id": action_id,
            "scope": scope,
            "tool": manifest,
            "arguments": arguments,
        }
    )


class _FileEditProvider:
    """Deterministic outer decisions. Only the isolated Runner calls the real model."""

    def __init__(self, baseline, stage):
        self._baseline = canonical(baseline)
        self._stage = stage

    @property
    def identity(self):
        return {
            "kind": "claude-file-edit-control",
            "version": "1",
            "stage": self._stage,
            "baseline": digest(json.loads(self._baseline)),
            "instructions": digest(_INSTRUCTIONS),
            "implementation": [
                executable_digest(function)
                for function in (type(self).complete, _proposal, _reviewed, _json)
            ],
        }

    async def complete(self, messages, tools):
        baseline = json.loads(self._baseline)
        if [tool["function"]["name"] for tool in tools] != [self._stage]:
            raise ValidationError("Claude file stage requires its exact separate tool grant")
        if len(messages) < 2 or [item["role"] for item in messages[:2]] != ["system", "user"]:
            raise ValidationError("Claude file stage requires its original turn input")
        # Native Context keeps the system and current task prefix. Reference
        # memory can follow the authoritative conversation.
        user = messages[1]["content"]
        receipts = [item for item in messages[2:] if item["role"] == "tool"]
        if not receipts:
            if any(item["role"] == "assistant" for item in messages[2:]):
                raise ValidationError("Claude file stage cannot replace a prior Tool Action")
            if self._stage == _DRAFT:
                _utf8(user, "Claude file change request", max_bytes=4096)
                if not user.strip() or "\0" in user:
                    raise ValidationError("Claude file change requires a nonempty request")
                arguments = {"task": _INSTRUCTIONS + user}
            else:
                arguments = _reviewed(baseline, user)
            return ModelResponse(tool_calls=(ToolCall(self._stage, arguments, self._stage),))
        if len(receipts) != 1 or receipts[0].get("tool_call_id") != self._stage:
            raise ValidationError("Claude file stage requires its original Tool Action receipt")
        value = _json(receipts[0]["content"])
        if self._stage == _DRAFT:
            result = validate_result(value)
            candidate = _json(result["text"])
            if not result["reads"] or result["denials"] or "text" not in candidate:
                raise ValidationError("Claude file change lacks original isolated staging evidence")
            change = _proposal(baseline, candidate["text"])
            if candidate != {
                "base_sha256": baseline["snapshot"]["sha256"],
                "sha256": change["sha256"],
                "text": change["text"],
            }:
                raise ValidationError(
                    "Claude isolated file differs from its original staging evidence"
                )
            return ModelResponse(output=change)
        published = _reviewed(baseline, user)
        scope = Scope(**baseline["scope"])
        key = value.get("effect_key")
        request, _ = write_request(
            scope,
            published["path"],
            published["text"],
            published["expected_version"],
            key,
            max_bytes=file.MAX_FILE_BYTES,
        )
        return ModelResponse(output=validate_write_receipt(value, scope, key, request))


class ClaudeFileEdit:
    """Assemble one draft and one reviewed publish with the original Workspace tool."""

    def __init__(self, sandbox, workspace, baseline, *, timeout=90):
        if (
            type(sandbox) is not ClaudeFileSandbox
            or type(baseline) is not dict
            or set(baseline) != {"scope", "workspace", "snapshot"}
            or type(baseline["snapshot"]) is not dict
        ):
            raise ValidationError("Claude file edit requires its fixed sandbox and baseline")
        if baseline["workspace"] != digest(workspace.identity) or sandbox.identity["scopes"] != [
            baseline["scope"]
        ]:
            raise DefinitionMismatch(
                "Claude file edit baseline differs from the selected Workspace or Scope"
            )
        snapshot = _snapshot(_target(baseline["snapshot"].get("path")), baseline["snapshot"])
        self._baseline = canonical({**baseline, "snapshot": snapshot})
        self.runner = ClaudeReadOnlyRunner(
            sandbox,
            documents={file.FILE: snapshot["text"]},
            model=sandbox.identity["claude_model_egress"]["policy"]["model"],
            cli_version="2.1.332",
            timeout=timeout,
        )
        self._source = WritableWorkspaceToolSource(
            workspace, version="claude-file-edit-1", max_bytes=file.MAX_FILE_BYTES
        )
        self._publish_manifest = None

    @property
    def definition(self):
        return WorkflowSpec(
            "claude-file-edit",
            (
                AgentSpec(
                    "claude-file-draft",
                    "Stage one isolated file.",
                    (_DRAFT,),
                    provider=_DRAFT,
                    max_decisions=2,
                ),
                AgentSpec(
                    "claude-file-publish",
                    "Publish the reviewed change.",
                    (_PUBLISH,),
                    provider=_PUBLISH,
                    max_decisions=2,
                    max_context_chars=65536,
                ),
            ),
        )

    @property
    def providers(self):
        baseline = json.loads(self._baseline)
        return {name: _FileEditProvider(baseline, name) for name in (_DRAFT, _PUBLISH)}

    async def tool_registry(self, *, temporal_client=None, recovery_journal=None):
        registry = await _file_tools(
            self.runner,
            self._source,
            temporal_client,
            recovery_journal,
            draft=_DRAFT,
            publish_version="claude-file-publish-1",
        )
        self._publish_manifest = canonical(registry.get(_PUBLISH).manifest)
        return registry

    def preview(self, status):
        """Verify and render one original pending write. Approve it on that Run."""
        baseline = json.loads(self._baseline)
        snapshot = baseline["snapshot"]
        if type(status) is not RunSnapshot or status.consistency != "authoritative":
            raise ValidationError(
                "Claude file review requires an authoritative original Run status"
            )
        approvals = [item for item in status.pending if item.get("tool") == _PUBLISH]
        if len(approvals) != 1 or self._publish_manifest is None:
            raise ValidationError("Select the original Claude Workspace publish approval")
        (pending,) = approvals
        arguments = pending.get("arguments")
        if (
            type(arguments) is not dict
            or set(arguments) != {"path", "expected_version", "text"}
            or arguments["path"] != snapshot["path"]
            or arguments["expected_version"] != snapshot["version"]
        ):
            raise ValidationError("Claude file approval does not match the original target version")
        target = _approval_digest(
            status.run_id,
            pending["action_id"],
            baseline["scope"],
            json.loads(self._publish_manifest),
            arguments,
        )
        if pending["digest"] != target:
            raise ValidationError("Claude file review differs from the original approval digest")
        change = _proposal(baseline, arguments["text"])
        return {
            "run_id": status.run_id,
            "action_id": pending["action_id"],
            "digest": target,
            "path": snapshot["path"],
            "expected_version": snapshot["version"],
            "base_sha256": snapshot["sha256"],
            "sha256": change["sha256"],
            "diff": change["diff"],
        }

    async def aclose(self):
        await self.runner.aclose()
        await self._source.aclose()
