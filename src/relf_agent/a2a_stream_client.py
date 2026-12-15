"""Typed, bounded observation of one authenticated RELF SSE connection."""

import asyncio
from contextlib import aclosing

import httpx

from .a2a import A2AError
from .a2a_events import next_event
from .errors import AuthorizationDenied, ValidationError
from .event_records import EventCursor
from .messaging import _text
from .model_protocol import json_object
from .types import Scope


def _record(lines, cursor):
    if len(lines) == 2 and lines[0] == b"event: ralf.error" and lines[1].startswith(b"data: "):
        error = json_object(lines[1][6:].decode("utf-8"))
        if error == {"code": "event_too_large"}:
            raise A2AError("A durable event exceeds the server response byte limit")
        raise A2AError("A2A event stream reported a read failure")
    if (
        len(lines) != 3
        or not lines[0].startswith(b"id: ")
        or lines[1] != b"event: ralf.run"
        or not lines[2].startswith(b"data: ")
    ):
        raise ValidationError("Malformed RELF event frame")
    record = next_event(json_object(lines[2][6:].decode("utf-8")), cursor)
    if lines[0][4:] != record.cursor.token.encode("ascii"):
        raise ValidationError("SSE id does not match the durable cursor")
    return record


async def _frames(chunks, available, *, max_fields=3):
    line, fields = bytearray(), []
    first_line, pending_cr = True, False
    async for chunk in chunks:
        if not chunk:
            continue
        received = len(chunk)
        bounded = chunk[:available]
        if pending_cr:
            bounded = bounded.removeprefix(b"\n")
        pending_cr = bounded.endswith(b"\r")
        for part in bounded.splitlines(keepends=True):
            if not part.endswith((b"\n", b"\r")):
                line.extend(part)
                continue
            line.extend(part.rstrip(b"\r\n"))
            field = bytes(line)
            line.clear()
            if first_line:
                field = field.removeprefix(b"\xef\xbb\xbf")
                first_line = False
            if field:
                fields.append(field)
                if len(fields) > max_fields:
                    raise ValidationError("A2A event frame has too many fields")
            else:
                yield fields
                fields = []
        if received > available:
            raise A2AError("A2A event stream exceeds its response byte limit")
        available -= received
    if line or fields:
        raise ValidationError("A2A event stream ended with a partial frame")


class RemoteSubscription:
    def __init__(self, owner):
        self._owner = owner
        self._loop = self._reading = self._response = self._close_task = None
        self._closed = self._closing = False
        self._response_close_failed = False
        self._records = self._iterate()

    def __aiter__(self):
        return self

    def _bind_loop(self):
        loop = asyncio.get_running_loop()
        if self._loop is not None and self._loop is not loop:
            raise ValidationError("Remote event subscription belongs to another event loop")
        self._loop = loop

    async def _open(self, request, *, accept_json=False, rest_errors=False):
        response = self._response = await self._owner._client.send(
            request, stream=True, follow_redirects=False
        )
        content_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        media_types = (
            {"text/event-stream", "application/json"} if accept_json else {"text/event-stream"}
        )
        if rest_errors and response.status_code != 200:
            from .a2a_rest_client import read_json

            await read_json(response, self._owner._max_response)
        if (
            response.status_code != 200
            or content_type not in media_types
            or response.headers.get("content-encoding", "identity").strip().lower() != "identity"
        ):
            raise A2AError("A2A HTTP event stream was refused")
        # Keep close under the subscription's tracked task. HTTPX aiter_bytes()
        # closes an unconsumed response at EOF inside the cancellable read.
        chunks = response.aiter_bytes() if response.is_stream_consumed else response.stream
        return content_type, chunks

    def _adopt(self, record):
        return record

    async def __anext__(self):
        if self._closed or self._closing:
            raise StopAsyncIteration
        self._bind_loop()
        if self._reading is not None:
            raise ValidationError("Remote event subscription allows one consumer")
        if self._owner._closed or self._owner._closing:
            raise A2AError("A2A client is closed or closing")
        self._owner._event_streams.add(self)
        self._reading = asyncio.create_task(anext(self._records))
        try:
            async with asyncio.timeout(self._owner._timeout):
                record = await self._reading
            if self._closing:
                raise StopAsyncIteration
            return self._adopt(record)
        except (StopAsyncIteration, A2AError):
            await self.aclose()
            raise
        except asyncio.CancelledError:
            closing = self._closing
            await self.aclose()
            if closing and not asyncio.current_task().cancelling():
                raise StopAsyncIteration from None
            raise
        except Exception:
            await self.aclose()
            raise A2AError("A2A event stream transport or frame failed") from None
        finally:
            self._reading = None

    async def _cleanup(self):
        if self._reading is not None and not self._reading.done():
            self._reading.cancel()
            await asyncio.gather(self._reading, return_exceptions=True)
        await self._records.aclose()
        if self._response is not None:
            try:
                async with asyncio.timeout(self._owner._timeout):
                    if self._response_close_failed:
                        # HTTPX sets Response.is_closed before awaiting the
                        # underlying stream. A following Response.aclose() is
                        # therefore insufficient evidence of actual cleanup.
                        await self._response.stream.aclose()
                    else:
                        await self._response.aclose()
            except asyncio.CancelledError:
                self._response_close_failed = True
                raise
            except Exception:
                self._response_close_failed = True
                raise A2AError("A2A event response close failed") from None
            self._response = None
        self._closed = True
        self._owner._event_streams.discard(self)

    async def aclose(self):
        if self._closed:
            return
        self._bind_loop()
        if asyncio.current_task() in (self._reading, self._close_task):
            raise ValidationError("Remote event subscription close cannot reenter itself")
        self._closing = True
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._cleanup())
            self._close_task.add_done_callback(
                lambda task: None if task.cancelled() else task.exception()
            )
        closing = self._close_task
        try:
            await asyncio.shield(closing)
        except BaseException:
            if closing.done() and self._close_task is closing:
                self._close_task = None
            raise


class RemoteEventSubscription(RemoteSubscription):
    def __init__(self, owner, task_id, *, scope, after):
        _text(task_id, "Event Task identity")
        if not isinstance(scope, Scope):
            raise ValidationError("Remote event subscription requires the expected Scope")
        if isinstance(after, str):
            after = EventCursor.from_token(after)
        cursor = after if isinstance(after, EventCursor) else EventCursor(scope, task_id, after)
        if cursor.scope != scope or cursor.run_id != task_id:
            raise AuthorizationDenied("Event cursor belongs to another Scope or Run")
        self._cursor = cursor
        super().__init__(owner)

    @property
    def cursor(self):
        return self._cursor

    def _adopt(self, record):
        self._cursor = record.cursor
        return record

    async def _iterate(self):
        owner = self._owner
        headers = httpx.Headers(owner._headers)
        headers["Accept"] = "text/event-stream"
        headers["Accept-Encoding"] = "identity"
        url = httpx.URL(owner.url + "/events", params={"id": self.cursor.run_id})
        req = owner._client.build_request("GET", url, headers=headers, timeout=owner._timeout)
        req.url = url
        if self.cursor.after:
            req.headers["Last-Event-ID"] = self.cursor.token
        else:
            req.headers.pop("Last-Event-ID", None)
        _, chunks = await self._open(req)
        async with aclosing(_frames(chunks, owner._max_response)) as frames:
            async for fields in frames:
                yield _record(fields, self.cursor)
