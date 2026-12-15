"""Synchronous guards over prepared requests and unaccepted decisions."""

import copy
from typing import Protocol

from .errors import DefinitionMismatch, RalfError, ValidationError
from .harness import DecisionProposal, ModelRequest, NativeHarness
from .middleware import _entry
from .model_evidence import _close_lazy
from .ports import _complete_sync_none, validate_component_identity
from .types import AgentSpec, canonical


class HarnessGuard(Protocol):
    """A versioned, pure check. Return None to accept or raise GuardrailRejected."""

    identity: dict

    def validate_request(self, spec: AgentSpec, request: ModelRequest) -> None: ...

    def validate_decision(self, spec: AgentSpec, decision: DecisionProposal) -> None: ...


def _registration(component, methods, label):
    return {
        "identity": validate_component_identity(component, methods, synchronous=True, label=label),
        "entry_points": {name: _entry(getattr(component, name)) for name in methods},
    }


class GuardedHarness:
    """Compose a pure guard with a Harness. The engine owns adoption and execution."""

    def __init__(self, guard: HarnessGuard, *, harness=None):
        self._guard = guard
        self._harness = NativeHarness() if harness is None else harness
        self._pinned = canonical(self.identity)

    @property
    def identity(self):
        return {
            "kind": "guarded-harness",
            "version": "1",
            "offered_tools_protocol": 1,
            "harness": _registration(self._harness, ("prepare", "propose"), "Harness"),
            "guard": _registration(
                self._guard, ("validate_request", "validate_decision"), "Harness guard"
            ),
        }

    def _verify(self):
        try:
            current = canonical(self.identity)
        except ValidationError as exc:
            raise DefinitionMismatch("Guarded Harness has an invalid live registration") from exc
        if current != self._pinned:
            raise DefinitionMismatch("Guarded Harness registration changed")

    def _validate(self, method, spec, value):
        self._verify()
        try:
            result = getattr(self._guard, method)(copy.deepcopy(spec), copy.deepcopy(value))
            _complete_sync_none(result, f"Harness guard {method}")
        except RalfError:
            raise
        except Exception as exc:
            raise ValidationError("Harness guard failed to complete") from exc
        self._verify()

    def prepare(self, spec, messages, tools):
        self._verify()
        request = self._harness.prepare(spec, messages, tools)
        if not isinstance(request, ModelRequest):
            _close_lazy(request)
            raise ValidationError("Harness.prepare must return ModelRequest")
        prepared = ModelRequest(request.messages, request.tools)
        self._validate("validate_request", spec, prepared)
        return prepared

    def propose(self, spec, response):
        self._verify()
        proposal = self._harness.propose(spec, response)
        if not isinstance(proposal, DecisionProposal):
            _close_lazy(proposal)
            raise ValidationError("Harness.propose must return DecisionProposal")
        decision = DecisionProposal(proposal.output, proposal.tool_calls)
        self._validate("validate_decision", spec, decision)
        return decision
