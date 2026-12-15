"""Bounded A2A observation of committed events from the original Run tree."""

import asyncio
from contextlib import aclosing
from dataclasses import dataclass

from .a2a_events import next_event
from .a2a_interaction import A2AInteractionWait
from .agent_run import RunRef
from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .event_records import EventCursor
from .event_stream import _seconds
from .messaging import _integer, _text
from .run_tree_stream import (
    RunTreeCursor,
    RunTreeSubscription,
    RunTreeUpdate,
    _advance,
    _initial_cursor,
)
from .stream_updates import AgentStreamEvent
from .types import Scope, canonical

EXTENSION = "urn:ralf:a2a:run-tree-events:v1"
METHOD = "tasks/treeEvents"
_KIND = "ralf.run-tree-event-page"
DEFAULT_PAGE_SIZE = 32


@dataclass(frozen=True)
class RunTreeEventPage:
    events: tuple[RunTreeUpdate, ...]
    cursor: RunTreeCursor
    terminal: bool


class RemoteRunTreeSubscription:
    """Observe committed pages and retain the last delivered resume position."""

    def __init__(
        self, client, task_id, *, scope, after, page_size, follow, poll_interval, stop_on_control
    ):
        self._cursor, self._control, self._terminal = after, None, False
        self._updates = self._follow(
            client,
            task_id,
            scope=scope,
            page_size=page_size,
            follow=follow,
            poll_interval=poll_interval,
            stop_on_control=stop_on_control,
        )

    @property
    def cursor(self):
        return self._cursor

    @property
    def control(self):
        return self._control

    @property
    def terminal(self):
        return self._terminal

    def __aiter__(self):
        return self

    async def __anext__(self):
        return await anext(self._updates)

    async def aclose(self):
        await self._updates.aclose()

    async def _follow(
        self, client, task_id, *, scope, page_size, follow, poll_interval, stop_on_control
    ):
        if type(follow) is not bool or type(stop_on_control) is not bool:
            raise ValidationError("Run tree follow and stop_on_control must be boolean")
        interval = _seconds(poll_interval, "Run tree polling interval", 0.01, 60)
        pending = None
        while True:
            page = await client.get_tree_events(
                task_id, scope=scope, after=self._cursor, limit=page_size
            )
            for row in page.events:
                self._cursor = row.cursor
                yield row
            self._cursor = page.cursor
            if page.terminal:
                self._terminal = True
                return
            if page.events:
                pending = None
                continue
            if pending is not None:
                self._control = A2AInteractionWait(pending, "control_available")
                return
            if stop_on_control:
                observed = await client.get_interaction(task_id, scope=scope)
                if observed["controls"]:
                    pending = observed
                    continue  # Recheck event pages before stopping the observation.
            if not follow:
                return
            await asyncio.sleep(interval)


def tree_request(task_id, after=None, limit=DEFAULT_PAGE_SIZE):
    _text(task_id, "Run tree Task identity")
    _integer(limit, "Run tree page limit", 1, 128)
    params = {"id": task_id, "limit": limit}
    if after is not None:
        if not isinstance(after, RunTreeCursor):
            raise ValidationError("Run tree resume requires a RunTreeCursor")
        if after.root.run_id != task_id:
            raise AuthorizationDenied("Run tree checkpoint belongs to another Task")
        params["after"] = after.to_dict()
    return params


def _decode_request(params):
    if type(params) is not dict or set(params) - {"id", "after", "limit"}:
        raise ValidationError("Invalid Run tree page parameters")
    after = RunTreeCursor.from_dict(params["after"]) if "after" in params else None
    request = tree_request(params.get("id"), after, params.get("limit", DEFAULT_PAGE_SIZE))
    return request["id"], after, request["limit"]


class _BoundRunReader:
    """Borrow one scoped authority; pin the original release at each observation."""

    def __init__(self, controls, ref):
        self.controls, self.ref = controls, ref

    @property
    def scope(self):
        return self.controls.scope

    async def diagnostics(self, run_id):
        if run_id != self.ref.run_id:
            raise AuthorizationDenied("Tree read belongs to another Run")
        current = await self.controls.input_diagnostics(run_id)
        if current.release_digest != self.ref.release_digest:
            raise DefinitionMismatch("Run tree reader release changed")
        return current

    async def events(self, run_id, *, after=0, limit=1000):
        await self.diagnostics(run_id)
        return await self.controls.events(run_id, after=after, limit=limit)

    async def status(self, run_id):
        await self.diagnostics(run_id)
        return await self.controls.status(run_id)


async def open_tree_subscription(
    controls, task_id, *, locator, after=None, limit=DEFAULT_PAGE_SIZE
):
    """Open an authorized page of the original tree with a pinned release and locator."""
    scope = controls.scope
    if after is not None and (
        after.root.authority_locator != locator
        or (after.root.workspace, after.root.principal) != (scope.workspace, scope.principal)
    ):
        raise AuthorizationDenied("Run tree checkpoint belongs to another scoped authority")
    controls.require_event_controls()
    controls.require_input_discovery()

    async def reference(run_id):
        info = await controls.input_diagnostics(run_id)
        return RunRef(locator, scope.workspace, scope.principal, run_id, info.release_digest)

    root = await reference(task_id)
    return RunTreeSubscription(
        root,
        read_reference=reference,
        event_source=lambda ref: _BoundRunReader(controls, ref),
        after=after,
        follow=False,
        check_terminal_on_idle=True,
        max_events=limit,
    )


async def tree_page(controls, params, *, locator, max_bytes, request_id):
    task_id, after, limit = _decode_request(params)
    stream = await open_tree_subscription(
        controls, task_id, locator=locator, after=after, limit=limit
    )
    result = {
        "kind": _KIND,
        "taskId": task_id,
        "cursor": stream.cursor.to_dict(),
        "events": [],
        "terminal": False,
    }

    def fits(value):
        return (
            len(canonical({"jsonrpc": "2.0", "id": request_id, "result": value}).encode())
            <= max_bytes
        )

    if not fits(result):
        raise ValidationError("Run tree checkpoint exceeds the response allowance")
    async with aclosing(stream):
        async for row in stream:
            candidate = {
                **result,
                "events": [*result["events"], row.event.envelope.to_dict()],
                "cursor": row.cursor.to_dict(),
            }
            if not fits(candidate):
                if not result["events"]:
                    raise ValidationError(
                        "One original Run tree update exceeds the response allowance"
                    )
                break
            result = candidate
    result["terminal"] = stream.terminal
    controls.verify()
    return result


def decode_page(value, params):
    task_id, after, limit = _decode_request(params)
    if (
        type(value) is not dict
        or set(value) != {"kind", "taskId", "cursor", "events", "terminal"}
        or value["kind"] != _KIND
        or value["taskId"] != task_id
        or type(value["terminal"]) is not bool
        or type(value["events"]) is not list
        or len(value["events"]) > limit
    ):
        raise ValidationError("Invalid Run tree event page")
    end = RunTreeCursor.from_dict(value["cursor"])
    if end.root.run_id != task_id or after is not None and after.root != end.root:
        raise ValidationError("Run tree event page belongs to another root")
    current = after if after is not None else _initial_cursor(end.root)
    scope = Scope(end.root.workspace, end.root.principal)
    rows = []
    for item in value["events"]:
        event = item.get("event") if type(item) is dict else None
        run_id = event.get("run_id") if type(event) is dict else None
        position = next((entry for entry in current.positions if entry.run_id == run_id), None)
        if position is None:
            raise ValidationError("Run tree page has a foreign source")
        record = next_event(item, EventCursor(scope, run_id, position.after))
        row = _advance(current, AgentStreamEvent(record))
        rows.append(row)
        current = row.cursor
    if current != end:
        raise ValidationError("Run tree page cursor differs from its events")
    return RunTreeEventPage(tuple(rows), end, value["terminal"])
