"""Project an original A2A Task as a bounded JSON-RPC SSE cycle."""

import asyncio

from .a2a import _response_limit_error, _RPCError
from .a2a_event_stream import _Disconnected, _wait_disconnect
from .errors import AuthorizationDenied, NotFound, ValidationError
from .messaging import _text
from .types import canonical

TERMINAL = frozenset({"completed", "failed", "canceled", "rejected"})
CYCLE_END = TERMINAL | {"input-required", "auth-required", "unknown"}
_POLL_INTERVAL = 0.1


def _frame(request_id, result=None, *, error=None):
    envelope = {
        "jsonrpc": "2.0",
        "id": request_id,
        **({"result": result} if error is None else {"error": error}),
    }
    return ("data: " + canonical(envelope) + "\n\n").encode("utf-8")


async def _start(send):
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [
                (b"content-type", b"text/event-stream; charset=utf-8"),
                (b"cache-control", b"no-store"),
            ],
        }
    )


async def reply_error(send, response, max_bytes):
    request_id = response["id"]
    frame = _frame(request_id, error=response["error"])
    if len(frame) > max_bytes:
        frame = _frame(request_id, error=_response_limit_error(request_id)["error"])
    if len(frame) > max_bytes:
        frame = _frame(None, error=_response_limit_error(None)["error"])
    await _start(send)
    await send({"type": "http.response.body", "body": frame})


async def prepare_cycle(
    app, scope, method, params, request_id, *, project=None, history_length=0, frame=_frame
):
    engine = app._engine(scope)
    if method == "message/stream":
        task = await app._rpc(
            scope, method, params, request_id, controls=engine, native=project is not None
        )
    else:
        if (
            not isinstance(params, dict)
            or set(params) - {"id", "metadata"}
            or not isinstance(params.get("metadata", {}), dict)
        ):
            raise ValidationError("Invalid Task subscription parameters")
        _text(params.get("id"), "Task identity")
        task = await app._task_snapshot(engine, await engine.status(params["id"]))
        if project is not None and task["status"]["state"] in TERMINAL:
            raise _RPCError(-32004, "Cannot subscribe to a terminal Task")
    if project is not None:
        response_overhead = len(frame(request_id, {"task": None})) - len("null")
        task = await app._native_task(
            engine, task, history_length, response_overhead=response_overhead
        )
    first = frame(request_id, task if project is None else project(task))
    if len(first) > app._max_response:
        raise _RPCError(-32603, "Response exceeds configured limit")
    return engine, task, first


def _revision(task):
    return task["metadata"]["ralf"]["stateRevision"], task["metadata"]["ralf"]["state"]


async def _snapshots(app, engine, task, stop_states):
    while task["status"]["state"] not in stop_states:
        await asyncio.sleep(_POLL_INTERVAL)
        snapshot = await engine.status(task["id"])
        if (snapshot.state_revision, snapshot.state) == _revision(task):
            continue
        observed = await app._task_snapshot(engine, snapshot)
        observed["contextId"] = task["contextId"]
        task = observed
        yield task


async def _updates(app, engine, task, stop_states):
    task_id, context_id = task["id"], task["contextId"]
    async for updated in _snapshots(app, engine, task, stop_states):
        for artifact in updated.get("artifacts", []):
            if artifact not in task.get("artifacts", []):
                yield {
                    "kind": "artifact-update",
                    "taskId": task_id,
                    "contextId": context_id,
                    "artifact": artifact,
                    "lastChunk": True,
                }
        metadata = updated["metadata"]
        # The revision is useful on a delivered frame but is not a visible
        # change by itself. A pending control or typed error is visible.
        old_facts = {k: v for k, v in task["metadata"]["ralf"].items() if k != "stateRevision"}
        facts = {k: v for k, v in metadata["ralf"].items() if k != "stateRevision"}
        if updated["status"] != task["status"] or facts != old_facts:
            yield {
                "kind": "status-update",
                "taskId": task_id,
                "contextId": context_id,
                "status": updated["status"],
                "metadata": metadata,
                "final": updated["status"]["state"] in stop_states,
            }
        task = updated


async def _send_cycle(
    app, engine, task, first, request_id, expires_at, send, project, frame, stop_states
):
    started, remaining = False, app._max_response
    outcome, end_body = "rpc_ok", b""

    async def write(message):
        try:
            await send(message)
        except OSError as exc:
            raise _Disconnected from exc

    async def emit(frame):
        nonlocal remaining
        if len(frame) > remaining:
            return False
        await write({"type": "http.response.body", "body": frame, "more_body": True})
        remaining -= len(frame)
        return True

    try:
        async with asyncio.timeout_at(expires_at):
            await _start(write)
            started = True
            await emit(first)
            async for update in _updates(app, engine, task, stop_states):
                if not await emit(
                    frame(request_id, update if project is None else project(update))
                ):
                    outcome = "rpc_error"
                    break
    except TimeoutError:
        outcome = "timeout"
    except _Disconnected:
        return "disconnected"
    except (AuthorizationDenied, NotFound):
        outcome = "not_found"
        end_body = frame(request_id, error={"code": -32001, "message": "Task not found"})
    except Exception:
        outcome = "internal_error"
        end_body = frame(request_id, error={"code": -32603, "message": "Internal error"})

    if started:
        try:
            async with asyncio.timeout(1):
                await write(
                    {
                        "type": "http.response.body",
                        "body": end_body if len(end_body) <= remaining else b"",
                    }
                )
        except _Disconnected:
            return "disconnected"
        except TimeoutError:
            return "timeout"
    return outcome


async def _observe(deliver, receive):
    disconnected = asyncio.create_task(_wait_disconnect(receive))
    delivery = asyncio.create_task(deliver)
    try:
        done, _ = await asyncio.wait({disconnected, delivery}, return_when=asyncio.FIRST_COMPLETED)
        if delivery in done:
            return await delivery
        await disconnected
        return None
    finally:
        delivery.cancel()
        disconnected.cancel()
        await asyncio.gather(disconnected, delivery, return_exceptions=True)


async def observe_completion(app, engine, task, receive):
    async def finish():
        current = task
        async for update in _snapshots(app, engine, task, CYCLE_END):
            current = update
        return current

    return await _observe(finish(), receive)


async def serve_cycle(
    app,
    engine,
    task,
    first,
    request_id,
    expires_at,
    receive,
    send,
    *,
    project=None,
    frame=_frame,
    stop_on_interruption=False,
):
    stop_states = CYCLE_END if project is None or stop_on_interruption else TERMINAL
    outcome = await _observe(
        _send_cycle(
            app, engine, task, first, request_id, expires_at, send, project, frame, stop_states
        ),
        receive,
    )
    return outcome or "disconnected"
