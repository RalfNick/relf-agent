"""Best-effort MCP progress delivery on the original tool event loop."""

import asyncio
import math
from uuid import uuid4

from .stream_reporting import emit_tool_delta, tool_deltas_enabled

_PROGRESS_METHODS = frozenset({"tools/call", "resources/read", "prompts/get"})


def _number(value):
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


class MCPProgress:
    def __init__(self):
        self.token = uuid4().hex
        self._loop = asyncio.get_running_loop()
        self._queue = asyncio.Queue(maxsize=1)
        self._last = None
        self._closed = False
        self._task = self._loop.create_task(self._publish())

    @classmethod
    def start(cls, enabled, method):
        if enabled and method in _PROGRESS_METHODS and tool_deltas_enabled():
            return cls()
        return None

    def params(self, params):
        return {**params, "_meta": {"progressToken": self.token}}

    def receive(self, message):
        """Match the original RPC token in its transport thread."""
        if self._closed or message["method"] != "notifications/progress" or "id" in message:
            return
        params = message.get("params")
        if type(params) is not dict or params.get("progressToken") != self.token:
            return
        value = params.get("progress")
        if not _number(value) or (self._last is not None and value <= self._last):
            return
        self._last = value
        result = {"progress": value}
        total = params.get("total")
        if _number(total):
            result["total"] = total
        try:
            self._loop.call_soon_threadsafe(self._offer, result)
        except RuntimeError:
            self._closed = True

    def _offer(self, value):
        if self._closed:
            return
        if self._queue.full():
            self._queue.get_nowait()
        self._queue.put_nowait(value)

    async def _publish(self):
        try:
            while await emit_tool_delta(await self._queue.get()):
                pass
        finally:
            self._closed = True

    async def close(self):
        self._closed = True
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
