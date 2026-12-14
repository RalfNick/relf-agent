"""Read-only timing and root admission evidence from the execution authorities."""

from dataclasses import dataclass

from .errors import ValidationError

TERMINAL_STATES = frozenset({"succeeded", "failed", "cancelled"})
RUN_STATES = TERMINAL_STATES | {
    "queued",
    "running",
    "cancelling",
    "waiting_approval",
    "waiting_input",
    "waiting_reconciliation",
    "outcome_unknown",
}
TIMING_KEY = "run_timing_v1"


@dataclass(frozen=True)
class RunTiming:
    run_id: str
    state: str
    accepted_at_ns: int | None = None
    terminal_at_ns: int | None = None

    def __post_init__(self):
        if not isinstance(self.run_id, str) or not self.run_id:
            raise ValidationError("Run timing requires its original Run identity")
        if not isinstance(self.state, str) or self.state not in RUN_STATES:
            raise ValidationError("Invalid Run timing state")
        for value in (self.accepted_at_ns, self.terminal_at_ns):
            if value is not None and (type(value) is not int or not 0 <= value < 2**63):
                raise ValidationError("Invalid Run timing timestamp")

    @property
    def elapsed_seconds(self):
        """Return elapsed acceptance-to-terminal time when both timestamps are available."""
        start, end = self.accepted_at_ns, self.terminal_at_ns
        if self.state not in TERMINAL_STATES or start is None or end is None or end < start:
            return None
        return (end - start) / 1_000_000_000


@dataclass(frozen=True)
class RootCapacity:
    held_root_runs: int
    configured_limit: int

    def __post_init__(self):
        if (
            type(self.held_root_runs) is not int
            or type(self.configured_limit) is not int
            or not 0 <= self.held_root_runs <= self.configured_limit <= 10_000
            or self.configured_limit == 0
        ):
            raise ValidationError("Invalid scoped root admission counts")


def timing_view(run_id, state, record):
    record = record or {}
    return RunTiming(run_id, state, record.get("accepted_at_ns"), record.get("terminal_at_ns"))


def capacity_view(held, policy):
    limit = policy["max_active_root_runs_per_scope"] or policy["max_active_root_runs"]
    return RootCapacity(held, limit)
