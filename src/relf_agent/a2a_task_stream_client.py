"""Read one scoped A2A Task streaming response from the configured peer."""

from contextlib import aclosing

import httpx

from .a2a import _TASK_STATES, A2AError, A2ARemoteError, _artifact, _loads, _part, _task
from .a2a_stream_client import RemoteSubscription, _frames
from .a2a_task_stream import CYCLE_END, TERMINAL
from .messaging import _text


def _payload(raw, request_id, *, errors_only=False):
    value = _loads(raw.decode("utf-8"))
    if (
        type(value) is not dict
        or value.get("jsonrpc") != "2.0"
        or type(value.get("id")) is not int
        or value["id"] != request_id
        or set(value) not in ({"jsonrpc", "id", "result"}, {"jsonrpc", "id", "error"})
    ):
        raise A2AError("A2A streaming response differs from its request")
    if "error" in value:
        error = value["error"]
        if (
            type(error) is not dict
            or type(error.get("code")) is not int
            or type(error.get("message")) is not str
        ):
            raise A2AError("A2A returned an invalid streaming error")
        raise A2ARemoteError(error["code"])
    if errors_only or type(value["result"]) is not dict:
        raise A2AError("A2A returned an invalid streaming result")
    return value["result"]


async def _results(chunks, available, media_type, request_id, *, rest=False):
    if media_type == "application/json":
        content = bytearray()
        async for chunk in chunks:
            if len(content) + len(chunk) > available:
                raise A2AError("A2A streaming error exceeds its response byte limit")
            content.extend(chunk)
        _payload(content, request_id, errors_only=True)
        return
    async with aclosing(_frames(chunks, available, max_fields=64)) as frames:
        async for fields in frames:
            data = []
            for line in fields:
                name, _, value = line.partition(b":")
                if name == b"data":
                    data.append(value.removeprefix(b" "))
            if data:
                raw = b"\n".join(data)
                if rest:
                    event = _loads(raw.decode("utf-8"))
                    if type(event) is not dict:
                        raise A2AError("A2A returned an invalid HTTP+JSON streaming event")
                    if "error" in event:
                        from .a2a_rest_client import raise_error

                        raise_error(event)
                    yield event
                else:
                    yield _payload(raw, request_id)


def _message(message):
    _text(message.get("messageId"), "Streaming Message identity")
    parts = message.get("parts")
    if message.get("role") != "agent" or type(parts) is not list or not parts:
        raise A2AError("A2A returned an invalid streaming Message")
    for part in parts:
        _part(part)


def _update(event, identity, *, native=False):
    if (event.get("taskId"), event.get("contextId")) != identity:
        raise A2AError("A2A stream changed its Task or context identity")
    if event.get("kind") == "status-update":
        status = event.get("status")
        if (
            type(status) is not dict
            or type(status.get("state")) is not str
            or status["state"] not in _TASK_STATES
            or type(event.get("final")) is not bool
        ):
            raise A2AError("A2A returned an invalid Task status update")
    elif event.get("kind") == "artifact-update":
        if not native:
            _artifact(event.get("artifact"))
        if any(type(event.get(key, False)) is not bool for key in ("append", "lastChunk")):
            raise A2AError("A2A returned an invalid Task artifact update")
    else:
        raise A2AError("A2A returned an unexpected Task streaming event")


class RemoteTaskSubscription(RemoteSubscription):
    def __init__(self, owner, method, params, *, task_id=None):
        self._method, self._params, self._task_id = method, params, task_id
        super().__init__(owner)

    async def _iterate(self):
        owner = self._owner
        method, params, native = owner._wire_request(self._method, self._params)
        rest = owner._rest
        request_id = None
        if rest:
            from .a2a_rest_client import build_request, wire_request

            verb, url, payload = wire_request(owner.url, method, params)
            request = build_request(owner, verb, url, payload, stream=True)
        else:
            owner._next_id += 1
            request_id = owner._next_id
            headers = httpx.Headers(owner._version_headers(native))
            headers["Accept"] = "text/event-stream, application/json"
            headers["Accept-Encoding"] = "identity"
            headers.pop("Last-Event-ID", None)
            request = owner._client.build_request(
                "POST",
                owner.url,
                json={
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "method": method,
                    "params": params,
                },
                headers=headers,
                timeout=owner._timeout,
            )
        media_type, chunks = await self._open(request, accept_json=not rest, rest_errors=rest)
        identity, final, terminal_task = None, False, False
        async with aclosing(
            _results(chunks, owner._max_response, media_type, request_id, rest=rest)
        ) as results:
            async for event in results:
                if final or native and terminal_task:
                    raise A2AError("A2A sent a result after a final stream event")
                if native:
                    from .a2a_v1_client import stream_event

                    event = stream_event(event, self._method, self._params, first=identity is None)
                if identity is None:
                    if event.get("kind") == "message" and self._task_id is None:
                        if not native:
                            _message(event)
                        final = True
                    else:
                        task = event if native else _task(event)
                        if self._task_id is not None and task["id"] != self._task_id:
                            raise A2AError("A2A returned a different Task identity")
                        identity = task["id"], task.get("contextId")
                        terminal_task = task["status"]["state"] in (
                            TERMINAL if native and not rest else CYCLE_END
                        )
                else:
                    if native and identity[1] is None:
                        identity = identity[0], event["contextId"]
                    _update(event, identity, native=native)
                    if event.get("kind") == "status-update":
                        terminal_task = False
                        if rest:
                            event["final"] = event["status"]["state"] in CYCLE_END
                        final = event["final"]
                yield event
        if not (final or terminal_task):
            raise A2AError(
                "A2A stream ended before a final status. Resubscribe to the original Task."
            )
