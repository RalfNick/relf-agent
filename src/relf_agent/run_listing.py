"""Optional scoped root Run reader for task discovery."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from .errors import RalfError, ValidationError
from .run_timing import RUN_STATES
from .types import RunSnapshot, Scope, _require_text

if TYPE_CHECKING:
    from .session_types import SessionRef

STATUS_TIMESTAMP_KEY = "status_updated_at_ns"
MAX_TIMESTAMP_NS = 2**63 - 1


class RootRunListingUnsupported(RalfError):
    code = "root_run_listing_unsupported"


def valid_timestamp(value):
    return type(value) is int and 0 <= value <= MAX_TIMESTAMP_NS


@dataclass(frozen=True)
class RootRunQuery:
    limit: int
    states: tuple[str, ...] | None = None
    run_id: str | None = None
    timestamp_after_ns: int | None = None
    before: tuple[int, str] | None = None
    include_result: bool = False
    session_ref: SessionRef | None = None

    def __post_init__(self):
        if type(self.limit) is not int or not 1 <= self.limit <= 101:
            raise ValidationError("Invalid root Run page limit")
        if self.states is not None and (
            type(self.states) is not tuple
            or len(self.states) > len(RUN_STATES)
            or any(type(state) is not str or state not in RUN_STATES for state in self.states)
        ):
            raise ValidationError("Invalid root Run states")
        if self.run_id is not None:
            _require_text(self.run_id, "Root Run ID")
        if self.session_ref is not None:
            from .session_types import SessionRef

            if not isinstance(self.session_ref, SessionRef) or self.run_id is not None:
                raise ValidationError("Session pages require one original Session reference")
        if self.timestamp_after_ns is not None and not valid_timestamp(self.timestamp_after_ns):
            raise ValidationError("Invalid root Run lower timestamp")
        if self.before is not None:
            if (
                type(self.before) is not tuple
                or len(self.before) != 2
                or not valid_timestamp(self.before[0])
            ):
                raise ValidationError("Invalid root Run page boundary")
            _require_text(self.before[1], "Root Run boundary identity")
        if type(self.include_result) is not bool:
            raise ValidationError("Run result inclusion requires a boolean")


@dataclass(frozen=True)
class RootRunPage:
    scope: Scope
    entries: tuple[tuple[int, RunSnapshot], ...]
    total: int
