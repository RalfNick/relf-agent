"""Bounded SSE framing independent of RPC/execution state."""

from .tool_sources import ToolSourceError


def iter_sse_messages(chunks, *, limit):
    for payload, _, _ in iter_sse_events(chunks, limit=limit):
        if payload is not None:
            yield payload


def iter_sse_events(chunks, *, limit):
    """Yield message/priming frames and a separate signal for complete retry lines."""
    decoder = SSEDecoder(limit)
    for chunk in chunks:
        yield from decoder.feed(chunk)
    yield from decoder.finish()


def _decoded(value):
    try:
        return value.decode("utf-8")
    except UnicodeError:
        raise ToolSourceError("MCP SSE requires valid UTF-8") from None


class SSEDecoder:
    def __init__(self, limit):
        self.limit = limit
        self.line = bytearray()
        self.after_cr = False
        self.first_line = True
        self._reset_event()

    def _reset_event(self):
        self.data = []
        self.kind = ""
        self.size = 0
        self.pending = False
        self.frame = None
        self.event_id = None

    def _charge(self):
        self.size += 1
        if self.size > self.limit:
            raise ToolSourceError("MCP SSE event exceeds its byte limit")

    def _finish_event(self):
        frame = self.frame
        self._reset_event()
        if frame is not None:
            yield frame

    def feed(self, chunk):
        for byte in chunk:
            if self.after_cr:
                self.after_cr = False
                if byte == 10:
                    self._charge()
                    if self.pending:
                        yield from self._finish_event()
                    continue
                if self.pending:
                    yield from self._finish_event()
            self._charge()
            if byte not in (10, 13):
                self.line.append(byte)
                continue
            self.after_cr = byte == 13
            text = _decoded(bytes(self.line))
            self.line.clear()
            if self.first_line:
                text = text.removeprefix("\ufeff")
                self.first_line = False
            if not text:
                message = "\n".join(self.data)
                if self.kind in {"", "message"} and (message or self.event_id is not None):
                    self.frame = (message.encode("utf-8") if message else None, self.event_id, None)
                if self.after_cr:
                    # A following LF still belongs to this event.
                    self.pending = True
                else:
                    yield from self._finish_event()
            elif not text.startswith(":"):
                field, _, value = text.partition(":")
                value = value.removeprefix(" ")
                if field == "data":
                    self.data.append(value)
                elif field == "event":
                    self.kind = value
                elif field == "id":
                    self.event_id = value
                elif field == "retry" and value and value.isascii() and value.isdecimal():
                    digits = value.lstrip("0")
                    # Values this large exceed every supported operation deadline.
                    millis = int(digits or "0") if len(digits) <= 6 else 1000000
                    yield None, None, millis

    def finish(self):
        _decoded(bytes(self.line))
        if self.pending:
            yield from self._finish_event()


async def iter_async_sse_messages(chunks, *, limit):
    decoder = SSEDecoder(limit)
    async for chunk in chunks:
        for payload, _, _ in decoder.feed(chunk):
            if payload is not None:
                yield payload
    for payload, _, _ in decoder.finish():
        if payload is not None:
            yield payload
