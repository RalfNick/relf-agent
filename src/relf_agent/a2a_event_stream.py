"""Bounded ASGI transport for original, authenticated Run events."""

import asyncio
from contextlib import aclosing
from urllib.parse import parse_qsl

from .errors import AuthorizationDenied, NotFound, ValidationError
from .event_records import EventCursor
from .event_stream import RunEventSubscription
from .messaging import _text
from .types import Scope, canonical

EXTENSION = "urn:relf:a2a:run-event-stream:v1"


class _Disconnected(Exception):
    pass


def _task_id(raw):
    if len(raw) > 4096:
        raise ValidationError("Event stream query exceeds its bound")
    try:
        [(key, value)] = parse_qsl(
            raw.decode("ascii"),
            keep_blank_values=True,
            strict_parsing=True,
            errors="strict",
            max_num_fields=1,
        )
    except ValueError as exc:
        raise ValidationError("Event stream requires one Task identity") from exc
    if key != "id":
        raise ValidationError("Event stream requires an id parameter")
    _text(value, "Event Task identity")
    return value


def _cursor(headers, scope, task_id):
    tokens = [value for key, value in headers if key.lower() == b"last-event-id"]
    if not tokens:
        return EventCursor(scope, task_id)
    if len(tokens) != 1:
        raise ValidationError("Event stream accepts one Last-Event-ID")
    cursor = EventCursor.from_token(tokens[0].decode("latin1"))
    if cursor.scope != scope or cursor.run_id != task_id:
        raise AuthorizationDenied("Event cursor belongs to another Scope or Run")
    return cursor


def _error_frame(code):
    return ("event: ralf.error\ndata: " + canonical({"code": code}) + "\n\n").encode()


async def _wait_disconnect(receive):
    while (await receive())["type"] != "http.disconnect":
        pass


async def _deliver(app, request, send, disconnected):
    trusted, task_id = None, None
    started = False
    remaining = app._max_response
    status, outcome, stream_error = 200, "rpc_ok", None

    async def write(message):
        try:
            await send(message)
        except OSError as exc:
            raise _Disconnected from exc

    try:
        try:
            async with asyncio.timeout(app._timeout):
                headers = request.get("headers", [])
                trusted = await app._authenticate(
                    {key.decode("latin1").lower(): value.decode("latin1") for key, value in headers}
                )
                if not isinstance(trusted, Scope):
                    raise AuthorizationDenied("Authentication did not bind Scope")
                task_id = _task_id(request.get("query_string", b""))
                cursor = _cursor(headers, trusted, task_id)
                controls = app._engine(trusted)
                controls.require_event_controls()
                await controls.status(task_id)
                async with aclosing(
                    RunEventSubscription(controls, task_id, after=cursor, page_size=32)
                ) as events:
                    await write(
                        {
                            "type": "http.response.start",
                            "status": 200,
                            "headers": [
                                (b"content-type", b"text/event-stream; charset=utf-8"),
                                (b"cache-control", b"no-store"),
                            ],
                        }
                    )
                    started = True
                    async for record in events:
                        frame = record.to_sse().encode("utf-8")
                        if len(frame) > app._max_response:
                            outcome, stream_error = "rpc_error", "event_too_large"
                            break
                        if len(frame) > remaining:
                            break
                        await write(
                            {"type": "http.response.body", "body": frame, "more_body": True}
                        )
                        remaining -= len(frame)
        except AuthorizationDenied:
            status, outcome, stream_error = 401, "unauthorized", "read_failed"
        except NotFound:
            status, outcome, stream_error = 404, "not_found", "read_failed"
        except ValidationError:
            status, outcome, stream_error = 400, "invalid_request", "read_failed"
        except TimeoutError:
            status, outcome = 504, "timeout"
        except _Disconnected:
            raise
        except Exception:
            status, outcome, stream_error = 500, "internal_error", "read_failed"

        async with asyncio.timeout(1):
            if started:
                body = _error_frame(stream_error) if stream_error is not None else b""
                await write(
                    {
                        "type": "http.response.body",
                        "body": body if len(body) <= remaining else b"",
                    }
                )
            else:
                await app._reply(write, status, {"error": outcome})
    except _Disconnected:
        outcome = "disconnected"
    except TimeoutError:
        outcome = "timeout"
    except asyncio.CancelledError:
        outcome = (
            "disconnected" if disconnected.done() and not disconnected.cancelled() else "cancelled"
        )
        raise
    finally:
        if app._audit is not None:
            app._audit.record(
                scope=trusted, method="tasks/streamEvents", outcome=outcome, task_id=task_id
            )


async def serve_event_stream(app, request, receive, send):
    disconnected = asyncio.create_task(_wait_disconnect(receive))
    delivery = asyncio.create_task(_deliver(app, request, send, disconnected))
    try:
        done, _ = await asyncio.wait({delivery, disconnected}, return_when=asyncio.FIRST_COMPLETED)
        if disconnected in done:
            await disconnected
        if delivery in done:
            await delivery
    finally:
        delivery.cancel()
        disconnected.cancel()
        await asyncio.gather(delivery, disconnected, return_exceptions=True)
