"""Serializable public domain values; runtime secrets never belong here."""

import copy
import hashlib
import json
import re
from dataclasses import asdict, dataclass, field, fields
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from .errors import ValidationError

RUN_TERMINAL_STATES = frozenset({"succeeded", "failed", "cancelled"})
RUN_INTERACTION_CLOSED_STATES = RUN_TERMINAL_STATES | {"cancelling"}


def canonical(value: Any) -> str:
    try:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        )
    except (TypeError, ValueError) as exc:
        raise ValidationError("Values must be finite JSON data") from exc


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def credits(value: int) -> None:
    if type(value) is not int or value < 0:
        raise ValidationError("Credits must be a non-negative integer")


def _require_text(value, label):
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{label} must be a non-empty string")


@dataclass(frozen=True)
class Scope:
    workspace: str = "default"
    principal: str = "local-owner"

    def __post_init__(self):
        _require_text(self.workspace, "Workspace")
        _require_text(self.principal, "Principal")


def trusted_scope(value: Scope | None) -> Scope:
    """Resolve host defaults and preserve the exact two-field storage address."""
    if value is None:
        return Scope()
    if type(value) is Scope:
        return value
    if not isinstance(value, Scope) or {f.name for f in fields(value)} != {
        "workspace",
        "principal",
    }:
        raise ValidationError("A trusted Scope requires workspace and principal")
    # Store and transport boundaries require the concrete immutable value.
    return Scope(value.workspace, value.principal)


@dataclass(frozen=True)
class AgentSpec:
    name: str
    instructions: str
    tools: tuple[str, ...] = ()
    provider: str = "default"
    version: str = "1"
    max_decisions: int = 8
    max_context_chars: int = 32000
    model_credits: int = 1
    output_schema: dict | bool | None = None
    input_schema: dict | bool | None = None
    max_argument_corrections: int = 0

    def __post_init__(self):
        for label in ("name", "instructions", "provider", "version"):
            _require_text(getattr(self, label), f"Agent {label}")
        if type(self.max_decisions) is not int or self.max_decisions < 1:
            raise ValidationError("Agent decision limit must be a positive integer")
        if type(self.max_context_chars) is not int or self.max_context_chars < 256:
            raise ValidationError("Context limit must be an integer of at least 256 characters")
        if (
            type(self.max_argument_corrections) is not int
            or not 0 <= self.max_argument_corrections <= 3
        ):
            raise ValidationError("Agent argument correction limit must be an integer from 0 to 3")
        if not isinstance(self.tools, (tuple, list)):
            raise ValidationError("Agent tools must be a list or tuple of tool names")
        for name in self.tools:
            _require_text(name, "Agent tool name")
        if len(set(self.tools)) != len(self.tools):
            raise ValidationError("Agent tool names must be unique")
        object.__setattr__(self, "tools", tuple(self.tools))
        credits(self.model_credits)
        if self.output_schema is not None:
            canonical(self.output_schema)
            try:
                Draft202012Validator.check_schema(self.output_schema)
            except SchemaError as exc:
                raise ValidationError("Invalid Agent output Schema") from exc
            object.__setattr__(self, "output_schema", copy.deepcopy(self.output_schema))
        if self.input_schema is not None:
            from .schema_validation import copy_input_schema

            object.__setattr__(
                self, "input_schema", copy_input_schema(self.input_schema, label="Agent input")
            )

    def to_dict(self):
        value = asdict(self)
        if self.input_schema is None:
            del value["input_schema"]
        if self.max_argument_corrections == 0:
            del value["max_argument_corrections"]
        return value


@dataclass(frozen=True)
class WorkflowSpec:
    name: str
    steps: tuple[AgentSpec, ...]
    version: str = "1"

    def __post_init__(self):
        _require_text(self.name, "Workflow name")
        _require_text(self.version, "Workflow version")
        if (
            not isinstance(self.steps, (tuple, list))
            or not self.steps
            or not all(isinstance(s, AgentSpec) for s in self.steps)
        ):
            raise ValidationError("Workflow steps must be a non-empty list or tuple of AgentSpec")
        object.__setattr__(self, "steps", tuple(self.steps))


def submission_request(spec, input, *, budget=32, session_id=None):
    """Caller-controlled identity shared by native acceptance and read-only replay."""
    from .orchestration_types import DynamicWorkflowSpec, TeamSpec
    from .vision import VisionInput, validate_image_definition
    from .workflow import GraphWorkflowSpec

    if session_id is not None:
        _require_text(session_id, "Session ID")
    from .binding_definitions import AgentDefinition, BoundDefinition

    if isinstance(spec, (AgentDefinition, BoundDefinition)):
        definition = spec.to_dict()
    elif isinstance(spec, (GraphWorkflowSpec, TeamSpec, DynamicWorkflowSpec)):
        definition = spec.to_dict()
    elif isinstance(spec, AgentSpec):
        definition = {
            "kind": "agent",
            "name": spec.name,
            "version": spec.version,
            "steps": [spec.to_dict()],
        }
    elif isinstance(spec, WorkflowSpec):
        definition = {
            "kind": "sequence",
            "name": spec.name,
            "version": spec.version,
            "steps": [step.to_dict() for step in spec.steps],
        }
    else:
        raise ValidationError(
            "Submit an Agent, Workflow, Graph, Team or DynamicWorkflow specification"
        )
    vision_images = None
    if type(input) is VisionInput:
        if session_id is not None:
            raise ValidationError("Image submission requires a root Run without a Session")
        validate_image_definition(definition)
        vision_images = [image.to_dict() for image in input.images]
        input = input.text
    payload = {
        "definition": definition,
        "input": copy.deepcopy(input),
        "budget": budget,
        "session_id": session_id,
    }
    if vision_images is not None:
        payload["vision_images"] = vision_images
    canonical(payload)
    return payload


@dataclass(frozen=True)
class ToolCall:
    name: str
    arguments: dict
    call_id: str | None = None


@dataclass(frozen=True)
class ModelResponse:
    output: Any = None
    tool_calls: tuple[ToolCall, ...] = ()
    usage: dict | None = None


@dataclass(frozen=True)
class InvocationContext:
    scope: Scope
    run_id: str
    action_id: str
    attempt_id: str
    effect_key: str
    execution_epoch: str


@dataclass(frozen=True)
class CommandReceipt:
    command_id: str
    run_id: str
    kind: str
    record_state: str = "durably_recorded"
    apply_state: str = "applied"
    outcome: dict = field(default_factory=dict)


@dataclass(frozen=True)
class RunEvent:
    run_id: str
    seq: int
    kind: str
    data: dict

    @property
    def event_id(self):
        return f"{self.run_id}:{self.seq}"


@dataclass(frozen=True)
class RunSnapshot:
    run_id: str
    state: str
    state_revision: int
    result: Any
    error: dict | None
    pending: tuple[dict, ...]
    actions: tuple[dict, ...]
    consistency: str = "authoritative"

    @classmethod
    def from_record(cls, run):
        accepts_interaction = run["state"] not in RUN_INTERACTION_CLOSED_STATES
        pending = tuple(
            {
                "action_id": action["id"],
                "digest": action["digest"],
                "tool": action["tool"],
                "arguments": action["arguments"],
            }
            for action in run["actions"]
            if accepts_interaction and action["status"] == "waiting_approval"
        )
        for action in run["actions"]:
            if "file_approval" not in action.get("delegated_execution", {}):
                continue
            from .local_coding_approval import CONTROL, projection

            approval = projection(action, run["state"])
            if approval["state"] == "pending":
                pending += ({"kind": CONTROL, "action_id": action["id"], **approval},)
        journals = [run["input_requests"]] if "input_requests" in run else []
        journals.extend(
            frame["execution"]["input_requests"]
            for frame in run.get("workflow", {}).get("nodes", {}).values()
            if type(frame.get("execution")) is dict and "input_requests" in frame["execution"]
        )
        if journals:
            from .user_input import validate_input_record

            inputs = []
            seen = set()
            for journal in journals:
                if type(journal) is not dict:
                    raise ValidationError("Input journal requires original pending identities")
                records = [(key, validate_input_record(value)) for key, value in journal.items()]
                for key, record in sorted(records, key=lambda item: item[1]["request"]["ordinal"]):
                    request = record["request"]
                    if (
                        key != request["pending_id"]
                        or key in seen
                        or request["owner"]
                        != {
                            "run_id": run["id"],
                            "release_digest": run["release_digest"],
                            "scope": run["scope"],
                        }
                    ):
                        raise ValidationError("Input request differs from its original Run owner")
                    seen.add(key)
                    if accepts_interaction and record["state"] == "pending":
                        inputs.append({"kind": "input", **request})
            pending += tuple(inputs)
        return cls(
            run["id"],
            run["state"],
            run["revision"],
            run["result"],
            run["error"],
            pending,
            tuple(run["actions"]),
        )


def runtime_profile_identity(value):
    """Validate a non-secret reference to an immutable runtime profile."""
    if (
        not isinstance(value, dict)
        or set(value) != {"kind", "name", "version", "digest"}
        or value["kind"] != "runtime-profile"
    ):
        raise ValidationError("Invalid runtime profile identity")
    _require_text(value["name"], "Profile name")
    _require_text(value["version"], "Profile version")
    if (
        not isinstance(value["digest"], str)
        or re.fullmatch(r"[0-9a-f]{64}", value["digest"]) is None
    ):
        raise ValidationError("Profile digest must be a SHA-256 identity")
    return copy.deepcopy(value)


@dataclass(frozen=True)
class RunDiagnostics:
    snapshot: RunSnapshot
    manifest: dict
    release_digest: str
    budget: dict
    workflow: dict | None = None

    def __post_init__(self):
        if not isinstance(self.snapshot, RunSnapshot):
            raise ValidationError("Diagnostics require a RunSnapshot")
        if not isinstance(self.manifest, dict) or not isinstance(self.budget, dict):
            raise ValidationError("Diagnostics require JSON manifest and budget objects")
        _require_text(self.release_digest, "Release digest")
        if self.workflow is not None and not isinstance(self.workflow, dict):
            raise ValidationError("Workflow diagnostics must be a JSON object")
        canonical(asdict(self))
        object.__setattr__(self, "snapshot", copy.deepcopy(self.snapshot))
        object.__setattr__(self, "manifest", copy.deepcopy(self.manifest))
        object.__setattr__(self, "budget", copy.deepcopy(self.budget))
        object.__setattr__(self, "workflow", copy.deepcopy(self.workflow))


@dataclass(frozen=True)
class RunHandle:
    run_id: str
    receipt: CommandReceipt

    def status(self, engine):
        return engine.status(self.run_id)

    def events(self, engine, after: int = 0):
        return engine.events(self.run_id, after=after)

    def to_dict(self):
        return asdict(self)
