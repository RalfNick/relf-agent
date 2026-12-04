"""Read-only metadata projected from an original parent completion journal."""

import re
from dataclasses import asdict, dataclass

from .errors import DefinitionMismatch, ValidationError
from .types import _require_text

PHASES = {"prepared", "child_pending", "proposal_received", "adopted", "failed", "closed"}
DECISIONS = {"accept", "reject", "replan"}


def _digest(value):
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None


@dataclass(frozen=True)
class ParentCompletionRevision:
    revision: int
    phase: str
    source_digest: str
    gate_decision: str | None
    decision: str | None
    verifier_kind: str
    verifier_run_id: str | None
    verifier_release_digest: str | None
    evidence_ids: tuple[str, ...]

    def __post_init__(self):
        if (
            type(self.revision) is not int
            or not 0 <= self.revision < 32
            or type(self.phase) is not str
            or self.phase not in PHASES
            or not _digest(self.source_digest)
        ):
            raise ValidationError("Invalid parent completion revision")
        for decision in (self.gate_decision, self.decision):
            if decision is not None and (type(decision) is not str or decision not in DECISIONS):
                raise ValidationError("Invalid parent completion decision")
        if self.phase != "failed" and (self.decision is not None) != (self.phase == "adopted"):
            raise ValidationError("Parent completion decision requires original adoption")
        if type(self.verifier_kind) is not str or self.verifier_kind not in {
            "gate",
            "executor",
            "model",
        }:
            raise ValidationError("Invalid parent completion verifier kind")
        if self.verifier_run_id is None:
            if self.verifier_release_digest is not None:
                raise ValidationError("Verifier release requires the original Run ID")
        else:
            _require_text(self.verifier_run_id, "Original verifier Run ID")
            if self.verifier_kind == "gate" or not _digest(self.verifier_release_digest):
                raise ValidationError("Invalid original verifier Run identity")
        values = self.evidence_ids
        if (
            type(values) not in (list, tuple)
            or len(values) > 256
            or (values and self.decision is None)
            or any(
                type(value) is not str or re.fullmatch(r"(child|tool):[0-9a-f]{64}", value) is None
                for value in values
            )
            or len(set(values)) != len(values)
        ):
            raise ValidationError("Invalid adopted parent completion evidence IDs")
        object.__setattr__(self, "evidence_ids", tuple(values))


@dataclass(frozen=True)
class ParentCompletionInspection:
    run_id: str
    state_revision: int
    policy: str
    revisions: tuple[ParentCompletionRevision, ...]
    schema_version: int = 1

    def __post_init__(self):
        _require_text(self.run_id, "Original parent Run ID")
        _require_text(self.policy, "Parent completion policy")
        if (
            type(self.schema_version) is not int
            or self.schema_version != 1
            or type(self.state_revision) is not int
            or self.state_revision < 0
            or type(self.revisions) is not tuple
            or any(type(item) is not ParentCompletionRevision for item in self.revisions)
        ):
            raise ValidationError("Invalid parent completion inspection")
        indexed = [item.revision for item in self.revisions]
        if indexed != sorted(set(indexed)):
            raise ValidationError("Parent completion revisions must be unique and ordered")

    def to_dict(self):
        value = asdict(self)
        value["revisions"] = [
            {**item, "evidence_ids": list(item["evidence_ids"])} for item in value["revisions"]
        ]
        return value

    @classmethod
    def from_dict(cls, value):
        if (
            type(value) is not dict
            or set(value) != {"schema_version", "run_id", "state_revision", "policy", "revisions"}
            or type(value["revisions"]) is not list
            or len(value["revisions"]) > 32
        ):
            raise ValidationError("Invalid parent completion inspection fields")
        try:
            revisions = tuple(ParentCompletionRevision(**item) for item in value["revisions"])
        except TypeError as exc:
            raise ValidationError("Invalid parent completion revision fields") from exc
        return cls(**{**value, "revisions": revisions})


def inspect_parent_completion(run_id, state_revision, definition, stages):
    policy = definition.get("completion_policy")
    if policy is None:
        if stages:
            raise DefinitionMismatch("Parent completion journal has no original policy")
        return None
    revisions = []
    try:
        for key, stage in stages.items():
            source = stage["source"]
            revision = source["revision"]
            if key != f"r{revision}" or source["parent_id"] != run_id:
                raise DefinitionMismatch("Parent completion journal has another original revision")
            registration = stage.get("policy_registration", stage.get("registration"))["identity"]
            mode = "gate"
            if "executor_stage" in registration:
                mode = "executor"
            elif registration["model_stage"] is not None:
                mode = "model"
            gate = stage["gate_verdict"]
            verdict = stage["adopted_verdict"]
            revisions.append(
                ParentCompletionRevision(
                    revision=revision,
                    phase=stage["status"],
                    source_digest=stage["source_digest"],
                    gate_decision=None if gate is None else gate["status"],
                    decision=None if verdict is None else verdict["status"],
                    verifier_kind=mode,
                    verifier_run_id=stage["child_run_id"],
                    verifier_release_digest=stage["child_release_digest"],
                    evidence_ids=() if verdict is None else verdict["evidence_ids"],
                )
            )
    except (AttributeError, KeyError, TypeError, ValidationError) as exc:
        raise DefinitionMismatch("Original parent completion metadata is invalid") from exc
    return ParentCompletionInspection(
        run_id, state_revision, policy, tuple(sorted(revisions, key=lambda item: item.revision))
    )
