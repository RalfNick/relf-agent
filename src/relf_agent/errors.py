"""Typed, public errors. External exception bodies never enter run records."""

import re


class RalfError(Exception):
    code = "ralf_error"


class ValidationError(RalfError, ValueError):
    code = "validation_error"


class KnowledgeCursorExpired(ValidationError):
    code = "knowledge_cursor_expired"

    def __init__(self, retained_after: int):
        self.retained_after = retained_after
        super().__init__(f"Knowledge change cursor predates retained position {retained_after}")


def node_input_details(value):
    if (
        type(value) is dict
        and set(value) == {"node_id", "stage"}
        and type(value["node_id"]) is str
        and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,63}", value["node_id"])
        and type(value["stage"]) is str
        and value["stage"] in ("binding", "schema")
    ):
        return dict(value)
    return None


class NodeInputError(ValidationError):
    def __init__(self, message, *, node_id, stage):
        super().__init__(message)
        self.node_id, self.stage = node_id, stage

    @property
    def evidence(self):
        return node_input_details({"node_id": self.node_id, "stage": self.stage})


class IdempotencyConflict(RalfError):
    code = "idempotency_conflict"


class BudgetExceeded(RalfError):
    code = "budget_exceeded"


class CapacityExceeded(RalfError):
    code = "capacity_exceeded"


class CompletionRejected(RalfError):
    code = "completion_rejected"


class AgentLimitExceeded(RalfError):
    code = "agent_limit_exceeded"


class AuthorizationDenied(RalfError):
    code = "authorization_denied"


class GuardrailRejected(RalfError):
    code = "guardrail_rejected"


class DefinitionMismatch(RalfError):
    code = "definition_mismatch"


class KnowledgeIndexBootstrapAborted(DefinitionMismatch):
    code = "knowledge_index_bootstrap_aborted"


class CoordinatorBusy(RalfError):
    code = "coordinator_busy"


class KnowledgeIndexRetired(DefinitionMismatch):
    code = "knowledge_index_retired"

    def __init__(self, position: int):
        self.position = position
        super().__init__(f"Knowledge index consumer was retired at position {position}")


class KnowledgeIndexReadersNotReady(CoordinatorBusy):
    code = "knowledge_index_readers_not_ready"

    def __init__(self, readers: tuple[str, ...]):
        self.readers = readers
        super().__init__("Knowledge index target is unavailable to one or more required readers")


class KnowledgeIndexNotCaughtUp(CoordinatorBusy):
    code = "knowledge_index_not_caught_up"

    def __init__(self, position: int, head: int):
        self.position, self.head = position, head
        super().__init__(f"Knowledge index is at {position} and must reach source position {head}")


class NotFound(RalfError):
    code = "not_found"


class ProviderError(RalfError):
    code = "provider_error"


class ProviderUnavailable(ProviderError):
    """The provider affirmatively rejected the call or it failed before sending."""

    _MESSAGES = {
        "rate_limited": "Model provider returned HTTP 429",
        "connection_unavailable": "Model connection was unavailable before the request could be sent",
        "provider_unavailable": "Model provider did not accept the request",
    }

    def __init__(self, reason):
        if not isinstance(reason, str) or reason not in self._MESSAGES:
            raise ValidationError("Unsupported pre-response provider rejection reason")
        self._reason = reason
        super().__init__(self._MESSAGES[reason])

    @property
    def reason(self):
        return self._reason


class MemoryBackendError(RalfError):
    code = "memory_backend_error"


class RuntimeClosed(RalfError):
    code = "runtime_closed"


class ExecutionHostFailed(RalfError):
    code = "execution_host_failed"


class CloseIncomplete(RalfError):
    code = "close_incomplete"

    def __init__(self, report, *, diagnostics=None):
        from .close_diagnostics import safe_close_diagnostics

        super().__init__("Runtime closing is incomplete; retain resources and retry")
        self.report = report
        self._close_diagnostics = safe_close_diagnostics(diagnostics)

    @property
    def diagnostics(self):
        from .close_diagnostics import safe_close_diagnostics

        return safe_close_diagnostics(self._close_diagnostics)


class SessionBusy(RalfError):
    code = "session_busy"

    def __init__(self, receipt, run_ref):
        super().__init__("Session belongs to an unfinished original Turn")
        self.receipt, self.run_ref = receipt, run_ref


class SessionBindingMismatch(RalfError):
    code = "session_binding_mismatch"

    def __init__(self, receipt):
        super().__init__("Session binding differs; use original revision or explicit idle rebind")
        self.receipt = receipt
