"""Observe one managed Run tree using its original per-Run event sequences."""

import asyncio
from collections import deque
from contextlib import aclosing
from dataclasses import asdict, dataclass, replace

from .agent_run import RunRef
from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .event_stream import _TERMINAL, RunEventSubscription, _seconds
from .run_supervisor import settled_run
from .stream_updates import AgentStreamEvent
from .types import canonical

_MAX_RUNS = 128
_MAX_DEPTH = 8
_CHILD_LINKS = {"child_submitted", "child_started"}


@dataclass(frozen=True)
class _Position:
    run_id: str
    after: int
    parent_id: str | None = None
    parent_seq: int | None = None

    def __post_init__(self):
        if (
            not isinstance(self.run_id, str)
            or not self.run_id.strip()
            or len(self.run_id) > 1024
            or type(self.after) is not int
            or not 0 <= self.after <= 2**63 - 1
            or (self.parent_id is None) != (self.parent_seq is None)
            or self.parent_id is not None
            and (type(self.parent_id) is not str or type(self.parent_seq) is not int)
        ):
            raise ValidationError("Invalid Run tree position")


@dataclass(frozen=True)
class RunTreeCursor:
    """One JSON checkpoint for the original Run and discovered descendants."""

    root: RunRef
    positions: tuple[_Position, ...]

    def __post_init__(self):
        if (
            not isinstance(self.root, RunRef)
            or type(self.positions) is not tuple
            or not 1 <= len(self.positions) <= _MAX_RUNS
            or any(type(position) is not _Position for position in self.positions)
        ):
            raise ValidationError("Invalid Run tree checkpoint")
        first, *children = self.positions
        if first.run_id != self.root.run_id or first.parent_id is not None:
            raise ValidationError("Run tree checkpoint requires its original root")
        seen = {first.run_id: (first, 0)}
        for position in children:
            parent = seen.get(position.parent_id)
            if (
                parent is None
                or not 1 <= position.parent_seq <= parent[0].after
                or position.run_id in seen
                or parent[1] >= _MAX_DEPTH
            ):
                raise ValidationError("Invalid Run tree checkpoint lineage")
            seen[position.run_id] = (position, parent[1] + 1)
        if len(canonical(self.to_dict()).encode("utf-8")) > 256 * 1024:
            raise ValidationError("Run tree checkpoint exceeds its byte allowance")

    def to_dict(self):
        return {
            "version": 1,
            "root": self.root.to_dict(),
            "positions": [asdict(position) for position in self.positions],
        }

    @classmethod
    def from_dict(cls, value):
        if (
            type(value) is not dict
            or set(value) != {"version", "root", "positions"}
            or type(value["version"]) is not int
            or value["version"] != 1
            or type(value["positions"]) is not list
            or not 1 <= len(value["positions"]) <= _MAX_RUNS
            or any(
                type(position) is not dict or set(position) != set(_Position.__dataclass_fields__)
                for position in value["positions"]
            )
        ):
            raise ValidationError("Invalid Run tree checkpoint fields")
        return cls(
            RunRef.from_dict(value["root"]),
            tuple(_Position(**position) for position in value["positions"]),
        )


@dataclass(frozen=True)
class RunTreeUpdate:
    path: tuple[str, ...]
    event: AgentStreamEvent
    cursor: RunTreeCursor

    def to_dict(self):
        return {
            "path": list(self.path),
            "event": self.event.to_dict(),
            "cursor": self.cursor.to_dict(),
        }


def _initial_cursor(ref):
    return RunTreeCursor(ref, (_Position(ref.run_id, 0),))


def _linked_child(event):
    if event.source_kind not in _CHILD_LINKS:
        return None
    child = event.data.get("run_id")
    if not isinstance(child, str) or not child.strip() or len(child) > 1024:
        raise DefinitionMismatch("Invalid child Run identity in parent event")
    return child


def _advance(cursor, event, max_runs=_MAX_RUNS):
    positions = {position.run_id: position for position in cursor.positions}
    run_id = event.cursor.run_id
    position = positions.get(run_id)
    if position is None or event.cursor.after != position.after + 1:
        raise DefinitionMismatch("Run tree update has a gap or foreign Run")
    path = [run_id]
    parent = position.parent_id
    while parent is not None:
        path.append(parent)
        parent = positions[parent].parent_id
    positions[run_id] = replace(position, after=event.cursor.after)
    child = _linked_child(event)
    if child is not None:
        if child in positions:
            raise DefinitionMismatch("Original Run tree has a duplicate child link")
        if len(positions) >= max_runs or len(path) > _MAX_DEPTH:
            raise ValidationError("Run tree observation exceeds its topology allowance")
        positions[child] = _Position(child, 0, run_id, event.cursor.after)
    return RunTreeUpdate(
        tuple(reversed(path)), event, RunTreeCursor(cursor.root, tuple(positions.values()))
    )


class RunTreeSubscription:
    def __init__(
        self,
        ref,
        *,
        read_reference,
        event_source,
        after=None,
        follow=True,
        poll_interval=0.1,
        read_timeout=30,
        max_events=None,
        max_runs=_MAX_RUNS,
        check_terminal_on_idle=False,
        observe_control=None,
    ):
        self._ref = ref
        self._read_reference, self._event_source = read_reference, event_source
        self._observe_control, self._control = observe_control, None
        if after is None:
            after = _initial_cursor(ref)
        if not isinstance(after, RunTreeCursor):
            raise ValidationError("Run tree resume requires a RunTreeCursor")
        if after.root != self._ref:
            raise AuthorizationDenied("Run tree checkpoint belongs to another root")
        if (
            type(follow) is not bool
            or type(max_runs) is not int
            or not len(after.positions) <= max_runs <= _MAX_RUNS
            or max_events is not None
            and (type(max_events) is not int or not 1 <= max_events <= 1_000_000)
        ):
            raise ValidationError("Invalid Run tree observation allowance")
        self._follow = follow
        self._interval = _seconds(poll_interval, "Run tree polling interval", 0.01, 60)
        self._timeout = _seconds(read_timeout, "Run tree read timeout", 0.001, 300)
        self._max_events, self._max_runs = max_events, max_runs
        self._cursor, self._emitted = after, 0
        self._positions = {entry.run_id: entry for entry in after.positions}
        self._order = deque(
            position.run_id for position in sorted(after.positions, key=lambda item: item.after)
        )
        self._refs = {ref.run_id: ref}
        self._check_terminal_on_idle, self._terminal_observed = check_terminal_on_idle, False
        self._ready = len(after.positions) == 1
        self._loop = self._read = None
        self._closed = False

    @property
    def cursor(self):
        return self._cursor

    def __aiter__(self):
        return self

    @property
    def terminal(self):
        """Whether all known Runs are terminal and their committed events drained."""
        return self._terminal_observed

    @property
    def control(self):
        """The original control observation after a requested pause."""
        return self._control

    async def _pull(self, run_id, after):
        async with aclosing(
            RunEventSubscription(
                self._event_source(self._refs[run_id]),
                run_id,
                after=after,
                page_size=1,
                max_events=1,
                follow=False,
                read_timeout=self._timeout,
            )
        ) as stream:
            record = await anext(stream, None)
            return None if record is None else AgentStreamEvent(record)

    async def _attach(self, position):
        async with asyncio.timeout(self._timeout):
            ref = await self._read_reference(position.run_id)
        if (
            ref.run_id != position.run_id
            or (ref.workspace, ref.principal) != (self._ref.workspace, self._ref.principal)
            or ref.authority_locator != self._ref.authority_locator
        ):
            raise AuthorizationDenied("Child Run belongs to another execution authority")
        self._refs[position.run_id] = ref

    async def _restore(self):
        for position in self._cursor.positions[1:]:
            event = await self._pull(position.parent_id, position.parent_seq - 1)
            if event is None or _linked_child(event) != position.run_id:
                raise AuthorizationDenied("Run tree checkpoint does not match its parent event")
            await self._attach(position)
        self._ready = True

    async def _prepare(self, event):
        row = _advance(self._cursor, event, self._max_runs)
        if len(row.cursor.positions) > len(self._cursor.positions):
            await self._attach(row.cursor.positions[-1])
        return row

    async def _terminal(self):
        for run_id in self._order:
            async with asyncio.timeout(self._timeout):
                details = await self._event_source(self._refs[run_id]).diagnostics(run_id)
            if details.snapshot.state not in _TERMINAL or not settled_run(details):
                return False
        return True

    async def _next(self):
        if not self._ready:
            await self._restore()
        final_scan, control = False, None
        while True:
            for _ in range(len(self._order)):
                run_id = self._order.popleft()
                self._order.append(run_id)
                event = await self._pull(run_id, self._positions[run_id].after)
                if event is not None:
                    return await self._prepare(event)
            if final_scan:
                self._terminal_observed = True
                raise StopAsyncIteration
            if control is not None:
                self._control = control
                raise StopAsyncIteration
            if self._observe_control is not None:
                async with asyncio.timeout(self._timeout):
                    observed = await self._observe_control()
                if observed.wait_reason == "control_available":
                    control = observed
                    continue  # Deliver committed events before exposing a control.
            if not self._follow and not self._check_terminal_on_idle:
                raise StopAsyncIteration
            # Re-read after settlement to catch the original final commits.
            final_scan = await self._terminal()
            if not final_scan:
                if not self._follow:
                    raise StopAsyncIteration
                await asyncio.sleep(self._interval)

    async def __anext__(self):
        if self._closed or self._max_events is not None and self._emitted >= self._max_events:
            raise StopAsyncIteration
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif loop is not self._loop:
            raise ValidationError("Run tree observer belongs to another event loop")
        if self._read is not None:
            raise ValidationError("Run tree observer allows one consumer")
        task = self._read = asyncio.create_task(self._next(), name="relf:run-tree-read")
        try:
            row = await asyncio.shield(task)
            if self._closed:
                raise StopAsyncIteration
            # The checkpoint covers only rows handed to the consumer.
            if len(row.cursor.positions) > len(self._cursor.positions):
                self._order.append(row.cursor.positions[-1].run_id)
            self._cursor = row.cursor
            self._positions = {position.run_id: position for position in row.cursor.positions}
            self._emitted += 1
            return row
        except asyncio.CancelledError:
            if self._closed and not asyncio.current_task().cancelling():
                raise StopAsyncIteration from None
            await self.aclose()
            raise
        except BaseException:
            self._closed = True
            raise
        finally:
            if task.done() and self._read is task:
                self._read = None

    async def aclose(self):
        task = self._read
        if task is not None and self._loop is not asyncio.get_running_loop():
            raise ValidationError("Active Run tree observer belongs to another event loop")
        self._closed = True
        if task is not None:
            if not task.done() and not task.cancelling():
                task.cancel()
            await asyncio.shield(asyncio.gather(task, return_exceptions=True))
            if self._read is task:
                self._read = None
