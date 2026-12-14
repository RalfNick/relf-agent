"""MCP change subscriptions and transport-independent ownership."""

import asyncio
import copy
import threading
from concurrent.futures import Future
from contextlib import asynccontextmanager

from .errors import ValidationError
from .mcp_content import validate_content_request
from .mcp_protocol import require_complete_result
from .tool_sources import ToolSourceError

LISTEN = "subscriptions/listen"
_SUBSCRIPTION_ID = "io.modelcontextprotocol/subscriptionId"
_ACKNOWLEDGED = "notifications/subscriptions/acknowledged"
_EVENTS = {
    "notifications/tools/list_changed": ("toolsListChanged", "tools_list_changed"),
    "notifications/prompts/list_changed": ("promptsListChanged", "prompts_list_changed"),
    "notifications/resources/list_changed": ("resourcesListChanged", "resources_list_changed"),
    "notifications/resources/updated": ("resourceSubscriptions", "resource_updated"),
}


def change_filters(tools, prompts, resources, resource_uris):
    flags = {
        "toolsListChanged": tools,
        "promptsListChanged": prompts,
        "resourcesListChanged": resources,
    }
    if any(type(enabled) is not bool for enabled in flags.values()):
        raise ValidationError("MCP change notification flags must be boolean")
    if not isinstance(resource_uris, (list, tuple)) or len(resource_uris) > 256:
        raise ValidationError("MCP subscriptions allow up to 256 resource URIs")
    for uri in resource_uris:
        validate_content_request("resources/read", {"uri": uri})
    if len(set(resource_uris)) != len(resource_uris):
        raise ValidationError("MCP subscription resource URIs must be unique")
    filters = {key: enabled for key, enabled in flags.items() if enabled}
    if resource_uris:
        filters["resourceSubscriptions"] = list(resource_uris)
    if not filters:
        raise ValidationError("Select at least one MCP change notification")
    return filters


def _matches_id(value, identifier):
    return type(value) is int and value == identifier


def _acknowledged_filters(requested, response):
    if not isinstance(response, dict):
        raise ToolSourceError("MCP subscription acknowledgment requires a notification filter")
    accepted = {}
    for key, value in response.items():
        if key == "resourceSubscriptions":
            if (
                not isinstance(value, list)
                or any(not isinstance(uri, str) for uri in value)
                or len(set(value)) != len(value)
                or not set(value).issubset(requested.get(key, ()))
            ):
                raise ToolSourceError("MCP subscription acknowledged unrequested resource URIs")
            if value:
                accepted[key] = value
        elif key in {"toolsListChanged", "promptsListChanged", "resourcesListChanged"}:
            if type(value) is not bool or value and key not in requested:
                raise ToolSourceError("MCP subscription acknowledged an unrequested change type")
            if value:
                accepted[key] = True
        else:
            raise ToolSourceError("MCP subscription acknowledged an unknown change type")
    return accepted


class ChangeSubscription:
    """An acknowledged, bounded stream of change notifications."""

    def __init__(self, filters, *, interruptible):
        self.filters = filters
        self.stopped = threading.Event()
        self._interruptible = interruptible
        self._loop = asyncio.get_running_loop()
        self._queue = asyncio.Queue(maxsize=16)
        self._available = asyncio.Event()
        self.ready = asyncio.Event()
        self.finished = Future()
        self._accepted = None
        self._error = None
        self.task = None

    @property
    def acknowledged(self):
        return self._accepted is not None

    @property
    def accepted(self):
        return copy.deepcopy(self._accepted)

    def stop(self):
        self.stopped.set()
        if self._interruptible:
            self._loop.call_soon_threadsafe(self._interrupt)

    def _interrupt(self):
        if not self.task.done() and not self.task.cancelling():
            self.task.cancel()

    async def wait_closed(self):
        await asyncio.shield(asyncio.wrap_future(self.finished))

    def finish(self, task):
        if not task.cancelled():
            self._error = task.exception()
        elif not self.stopped.is_set():
            self._error = ToolSourceError("MCP subscription task was interrupted")
        self.finished.set_result(None)
        self._available.set()
        self.ready.set()

    def _raise_if_failed(self):
        if self._error is not None:
            raise self._error

    async def wait_ready(self):
        await self.ready.wait()
        if not self.acknowledged:
            self._raise_if_failed()
            raise ToolSourceError("MCP subscription ended before acknowledgment")

    def __aiter__(self):
        return self

    async def __anext__(self):
        while True:
            if self.stopped.is_set():
                raise StopAsyncIteration
            if not self._queue.empty():
                return self._queue.get_nowait()
            if self.finished.done():
                self._raise_if_failed()
                raise StopAsyncIteration
            self._available.clear()
            await self._available.wait()

    @staticmethod
    def _require_correlated(params, identifier):
        meta = params.get("_meta") if isinstance(params, dict) else None
        if not isinstance(meta, dict) or not _matches_id(meta.get(_SUBSCRIPTION_ID), identifier):
            raise ToolSourceError("MCP notification does not match the original subscription")

    async def receive(self, message, identifier):
        """Apply a single validated message. False signals the end of the stream."""
        if self.stopped.is_set():
            return False
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
            raise ToolSourceError("MCP subscription returned an invalid JSON-RPC message")
        if "id" in message:
            result = message.get("result")
            if (
                "method" in message
                or "error" in message
                or not self.acknowledged
                or not _matches_id(message["id"], identifier)
                or not isinstance(result, dict)
            ):
                raise ToolSourceError("MCP subscription completion is invalid")
            self._require_correlated(result, identifier)
            require_complete_result(result)
            return False
        params = message.get("params")
        self._require_correlated(params, identifier)
        method = message.get("method")
        if not self.acknowledged:
            if method != _ACKNOWLEDGED:
                raise ToolSourceError("MCP subscription received a change before acknowledgment")
            self._accepted = _acknowledged_filters(self.filters, params.get("notifications"))
            self.ready.set()
            return True
        if method == "notifications/cancelled" and _matches_id(params.get("requestId"), identifier):
            return False
        if not isinstance(method, str) or method not in _EVENTS:
            raise ToolSourceError("MCP subscription returned an unexpected notification")
        field, kind = _EVENTS[method]
        if field not in self._accepted:
            raise ToolSourceError(
                "MCP subscription returned a change outside its acknowledged filter"
            )
        event = {"kind": kind}
        if field == "resourceSubscriptions":
            uri = params.get("uri")
            if uri not in self._accepted[field]:
                raise ToolSourceError("MCP subscription returned an unrequested resource URI")
            event["uri"] = uri
        await self._queue.put(event)
        self._available.set()
        return True

    def receive_from_thread(self, message, identifier):
        pending = asyncio.run_coroutine_threadsafe(self.receive(message, identifier), self._loop)
        try:
            while not self.stopped.is_set():
                try:
                    return pending.result(timeout=0.02)
                except TimeoutError:
                    pass
            return False
        finally:
            if not pending.done():
                pending.cancel()


class ChangeSubscriptions:
    """Own stream tasks separately from managed tool attempts."""

    def __init__(self):
        self._lock = threading.Lock()
        self._active = set()
        self._closed = False

    @asynccontextmanager
    async def open(self, listener, filters, ack_timeout, *, interruptible):
        stream = ChangeSubscription(filters, interruptible=interruptible)
        with self._lock:
            if self._closed:
                raise ToolSourceError("MCP subscription transport is closing or closed")
            stream.task = asyncio.create_task(listener(stream))
            self._active.add(stream)
            stream.task.add_done_callback(lambda task: self._finished(stream, task))
        try:
            try:
                async with asyncio.timeout(ack_timeout):
                    await stream.wait_ready()
            except TimeoutError:
                raise ToolSourceError("MCP subscription acknowledgment timed out") from None
            yield stream
        finally:
            stream.stop()
            await stream.wait_closed()

    def _finished(self, stream, task):
        with self._lock:
            self._active.discard(stream)
        stream.finish(task)

    async def aclose(self):
        with self._lock:
            self._closed = True
            active = tuple(self._active)
        for stream in active:
            stream.stop()
        await asyncio.gather(*(stream.wait_closed() for stream in active))
