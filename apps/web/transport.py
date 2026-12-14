"""HTTP payloads, SSE replay and client disconnect handling."""

import asyncio
import json
from contextlib import aclosing

from relf_agent.errors import RalfError

from .continuation import ContinuationStream
from .team import PLAN_EVENTS


class HTTPError(Exception):
    def __init__(self, status, code):
        self.status, self.code = status, code


async def read_json(headers, receive, fields, *, optional=()):
    if headers.get(b"content-type", b"").split(b";", 1)[0] != b"application/json":
        raise HTTPError(415, "json_required")
    body = bytearray()
    while True:
        message = await receive()
        if message["type"] == "http.disconnect":
            raise HTTPError(400, "incomplete_request")
        body.extend(message.get("body", b""))
        if len(body) > 110_000:
            raise HTTPError(413, "body_too_large")
        if not message.get("more_body"):
            break
    try:
        value = json.loads(body)
    except (ValueError, UnicodeError, RecursionError) as error:
        raise HTTPError(400, "invalid_json") from error
    if type(value) is not dict or not fields <= value.keys() <= fields.union(optional):
        raise HTTPError(400, "invalid_fields")
    return value


async def partial_reply(run, displayed_through, prefix):
    if displayed_through == 0:
        return ""
    chunks = []
    projection = ContinuationStream(prefix)
    async with aclosing(run.stream_updates(follow=False)) as updates:
        async for update in updates:
            if update.source_kind == "cancel_applied" or (
                displayed_through is not None and update.cursor.after > displayed_through
            ):
                break
            if update.kind == "model_delta":
                chunks.append(projection.feed(update.data["text"]))
    return "".join(chunks)


def json_bytes(data):
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()


async def start_response(send, status, content_type, *extra):
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", content_type.encode()),
                (b"cache-control", b"no-store"),
                (b"x-content-type-options", b"nosniff"),
                (b"content-security-policy", b"default-src 'self'; frame-ancestors 'none'"),
                *extra,
            ],
        }
    )


async def respond(send, status, body, content_type, *extra):
    await start_response(send, status, content_type, *extra)
    await send({"type": "http.response.body", "body": body})


async def respond_json(send, status, payload):
    await respond(send, status, json_bytes(payload), "application/json; charset=utf-8")


async def emit(send, event, data, cursor=None):
    prefix = f"id: {cursor}\n" if cursor else ""
    body = f"{prefix}event: {event}\ndata: ".encode() + json_bytes(data) + b"\n\n"
    await send({"type": "http.response.body", "body": body, "more_body": True})


async def disconnected(receive):
    while (await receive())["type"] != "http.disconnect":
        pass


async def stream_response(updates, receive, send, view, *, prefix, after, workflow):
    await start_response(
        send, 200, "text/event-stream; charset=utf-8", (b"x-accel-buffering", b"no")
    )
    await send({"type": "http.response.body", "body": b": connected\n\n", "more_body": True})
    disconnect = asyncio.create_task(disconnected(receive))
    read = None
    last_plan = None
    projection = ContinuationStream(prefix)
    try:
        async with aclosing(updates):
            read = asyncio.create_task(anext(updates))
            while True:
                done, _ = await asyncio.wait(
                    (read, disconnect), timeout=10, return_when=asyncio.FIRST_COMPLETED
                )
                if disconnect in done:
                    read.cancel()
                    await asyncio.gather(read, return_exceptions=True)
                    return
                if read not in done:
                    await send(
                        {
                            "type": "http.response.body",
                            "body": b": keepalive\n\n",
                            "more_body": True,
                        }
                    )
                    continue
                try:
                    update = read.result()
                except StopAsyncIteration:
                    break
                cursor = update.cursor.token
                if update.kind == "model_delta":
                    text = projection.feed(update.data["text"])
                    if text and update.cursor.after > after:
                        await emit(send, "text", {"text": text}, cursor)
                elif update.cursor.after <= after:
                    pass
                elif update.kind == "gap":
                    await emit(send, "gap", {}, cursor)
                elif workflow and update.source_kind in PLAN_EVENTS:
                    current = await view()
                    plan = current["plan"]
                    if "approval" in current:
                        plan = {**plan, "approval": current["approval"], "state": current["state"]}
                    if plan != last_plan:
                        await emit(send, "plan", plan, cursor)
                        last_plan = plan
                elif update.source_kind in {
                    "run_submitted",
                    "model_dispatched",
                    "model_response_recorded",
                    "cancel_applied",
                }:
                    await emit(send, "progress", {"phase": update.source_kind}, cursor)
                read = asyncio.create_task(anext(updates))
        final = await view()
        if final["state"] == "succeeded" and projection.pending:
            tail = projection.finish()
            if tail and update.cursor.after > after:
                await emit(send, "text", {"text": tail}, cursor)
        await emit(send, "done", final)
    except (OSError, RalfError, TimeoutError):
        # EventSource reconnects with its last delivered cursor.
        pass
    finally:
        tasks = (disconnect,) if read is None else (disconnect, read)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    await send({"type": "http.response.body", "body": b""})
