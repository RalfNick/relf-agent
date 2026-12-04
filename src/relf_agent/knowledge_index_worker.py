"""Host-owned continuous reconciliation of a single named knowledge index."""

import asyncio
import math
from dataclasses import dataclass, replace
from functools import partial
from typing import Literal

from .errors import (
    CoordinatorBusy,
    KnowledgeIndexRetired,
    MemoryBackendError,
    ProviderUnavailable,
    RalfError,
    ValidationError,
)
from .knowledge_changes import _page_selection
from .knowledge_index_checkpoint import lease_duration
from .retrieval import _check_method_bindings, _integer, _method_bindings, _text
from .vector import VectorRetriever


@dataclass(frozen=True)
class KnowledgeIndexWorkerStatus:
    """In-process observation of a worker and its last acknowledged position."""

    state: Literal[
        "idle", "running", "waiting", "contended", "retrying", "stopped", "retired", "failed"
    ]
    position: int | None = None
    consecutive_failures: int = 0
    error_code: str | None = None


def _positive_seconds(value, label):
    try:
        valid = type(value) in (int, float) and value > 0 and math.isfinite(value)
    except OverflowError:
        valid = False
    if not valid:
        raise ValidationError(f"{label} must be finite positive seconds")
    return value


async def _pause(stop, delay):
    if delay == 0:
        await asyncio.sleep(0)
        return
    try:
        await asyncio.wait_for(stop.wait(), timeout=delay)
    except TimeoutError:
        pass


class KnowledgeIndexWorker:
    """Process committed mutations in bounded pages using the retriever's lease."""

    def __init__(
        self,
        retriever: VectorRetriever,
        scope,
        namespace: str,
        *,
        consumer: str,
        limit: int = 32,
        poll_seconds: float = 1,
        operation_seconds: float = 60,
        lease_seconds: float = 30,
        max_retries: int = 3,
    ):
        if not isinstance(retriever, VectorRetriever):
            raise ValidationError("Knowledge index worker requires a VectorRetriever")
        _page_selection(scope, namespace, 0, limit)
        _text(consumer, "Knowledge index consumer")
        self._poll = _positive_seconds(poll_seconds, "Knowledge index poll interval")
        self._deadline = _positive_seconds(operation_seconds, "Knowledge index page timeout")
        _integer(max_retries, "Knowledge index retry limit")
        self._max_retries = max_retries
        self._limit = limit
        self._retriever = retriever
        self._bindings = _method_bindings(retriever, ("advance_knowledge_index",))
        self._advance = partial(
            retriever.advance_knowledge_index,
            scope,
            namespace,
            consumer=consumer,
            limit=limit,
            lease_seconds=lease_duration(lease_seconds),
        )
        self._status = KnowledgeIndexWorkerStatus("idle")
        self._running = False

    @property
    def status(self) -> KnowledgeIndexWorkerStatus:
        return self._status

    async def run(self, *, stop_event: asyncio.Event | None = None) -> KnowledgeIndexWorkerStatus:
        """Finish the current page on stop. Propagate cancellation after page cleanup."""
        if self._running:
            raise CoordinatorBusy("This knowledge index worker is already running")
        if stop_event is not None and not isinstance(stop_event, asyncio.Event):
            raise ValidationError("Knowledge index stop_event must be an asyncio.Event")
        stop = asyncio.Event() if stop_event is None else stop_event
        self._running = True
        self._status = KnowledgeIndexWorkerStatus("running", self.status.position)
        try:
            await self._run_pages(stop)
        except asyncio.CancelledError:
            self._status = replace(self.status, state="stopped")
            raise
        finally:
            self._running = False
        if self.status.state != "retired":
            self._status = replace(self.status, state="stopped")
        return self.status

    async def _run_pages(self, stop):
        backoff = min(self._poll, 30)
        while not stop.is_set():
            self._status = replace(self.status, state="running")
            try:
                _check_method_bindings(self._retriever, self._bindings)
                async with asyncio.timeout(self._deadline):
                    progress = await self._advance()
            except KnowledgeIndexRetired as exc:
                self._status = KnowledgeIndexWorkerStatus("retired", exc.position)
                return
            except CoordinatorBusy:
                self._status = replace(self.status, state="contended")
                delay = self._poll
            except (MemoryBackendError, ProviderUnavailable, TimeoutError) as exc:
                count = self.status.consecutive_failures + 1
                code = (
                    "knowledge_index_operation_timeout"
                    if isinstance(exc, TimeoutError)
                    else exc.code
                )
                exhausted = count > self._max_retries
                self._status = KnowledgeIndexWorkerStatus(
                    "failed" if exhausted else "retrying", self.status.position, count, code
                )
                if exhausted:
                    raise
                delay = backoff
                backoff = min(backoff * 2, 30)
            except Exception as exc:
                code = exc.code if isinstance(exc, RalfError) else "knowledge_index_worker_failed"
                self._status = replace(self.status, state="failed", error_code=code)
                raise
            else:
                processed = (
                    progress.published
                    + progress.already_indexed
                    + progress.superseded
                    + progress.purged
                )
                delay = 0 if processed == self._limit else self._poll
                self._status = KnowledgeIndexWorkerStatus("waiting", progress.next_sequence)
                backoff = min(self._poll, 30)
            await _pause(stop, delay)
