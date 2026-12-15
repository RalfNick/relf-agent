"""Pure, versioned input checks for an ordinary registered tool."""

import copy
import json
from typing import TYPE_CHECKING, Protocol

from .errors import DefinitionMismatch, RalfError, ValidationError
from .middleware import _entry
from .ports import _complete_sync_none, validate_component_identity
from .types import canonical

if TYPE_CHECKING:
    from .tools import ToolSpec


class ToolInputGuard(Protocol):
    """Check effective parameters. Return None or raise GuardrailRejected."""

    identity: dict

    def validate_input(self, spec: "ToolSpec", arguments: dict) -> None: ...


class _InputGuardRegistration:
    def __init__(self, guard):
        self._guard = guard
        self._registration = canonical(self._current())

    def _current(self):
        return {
            "identity": validate_component_identity(
                self._guard, ("validate_input",), synchronous=True, label="Tool input guard"
            ),
            "entry": _entry(self._guard.validate_input),
        }

    def check(self):
        try:
            current = canonical(self._current())
        except ValidationError as exc:
            raise DefinitionMismatch("Tool input guard registration changed") from exc
        if current != self._registration:
            raise DefinitionMismatch("Tool input guard registration changed")

    def descriptor(self):
        self.check()
        return json.loads(self._registration)

    def validate(self, spec, arguments):
        self.check()
        try:
            result = self._guard.validate_input(copy.deepcopy(spec), copy.deepcopy(arguments))
            _complete_sync_none(result, "ToolInputGuard.validate_input")
        except RalfError:
            raise
        except Exception as exc:
            raise ValidationError("Tool input guard failed to complete") from exc
        self.check()
