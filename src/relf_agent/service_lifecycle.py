"""Explicit owned lifecycle for a single local A2A execution authority."""

import asyncio
import uuid
from collections import deque

from .a2a import A2AApplication
from .errors import RalfError, ValidationError
from .handoff import _completed, validate_inbox
from .ports import _complete_sync_none, close_engine, is_async_callable, validate_engine
from .task_controls import TaskControlBridge


class LocalA2AService:
    """Own a local Engine/Inbox and an optional managed dispatcher.

    Host callbacks supply trusted authentication. Queued/recovering Runs are
    driven on this Engine's coordinator loop; shutdown stops dispatch, waits for
    actual drives/threads and closes resources in stages with retry. This class
    does not host async remote authorities or start an ASGI server implicitly.
    """

    def __init__(
        self, *, engine, inbox, task_push=None, manage_task_push=False, **application_options
    ):
        if type(manage_task_push) is not bool or (manage_task_push and task_push is None):
            raise ValidationError(
                "Managed push requires an explicit dispatcher and boolean ownership"
            )
        validate_engine(engine)
        validate_inbox(inbox)
        self._engine, self._inbox = engine, inbox
        self._controls = TaskControlBridge(engine, engine.scope)
        self._active = {}
        self._wake_requests = set()
        self._errors = deque(maxlen=100)
        self._closing, self._closed = False, False
        self._engine_closed, self._inbox_closed = False, False
        self._close_task = None
        self._loop = None
        self._stop_nonce = uuid.uuid4().hex
        self._owned_push = task_push if manage_task_push else None
        self._push_task = None
        self._push_stop = asyncio.Event()
        self.application = A2AApplication(
            engine_for_scope=lambda scope: engine,
            inbox=inbox,
            task_push=task_push,
            wakeup=self.wakeup,
            recovery_wakeup=self.recovery_wakeup,
            **application_options,
        )

    @property
    def closed(self):
        return self._closed

    @property
    def errors(self):
        return tuple(dict(item) for item in self._errors)

    def _check_loop(self):
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise ValidationError("Local service lifecycle must use its coordinator loop")

    async def start(self):
        """Start optional managed dispatch on this service's coordinator loop."""
        self._check_loop()
        if self._closing:
            raise ValidationError("Local service is closing")
        if self._owned_push is not None and self._push_task is None:
            self._owned_push._open()
            self._push_task = asyncio.create_task(
                self._owned_push.run(self.application, stop_event=self._push_stop)
            )
            self._push_task.add_done_callback(self._observe_push_exit)

    def _observe_push_exit(self, task):
        if not task.cancelled() and task.exception() is not None:
            self._errors.append({"code": "push_dispatch_failed"})

    async def wakeup(self, scope, run_id):
        await self._wakeup(scope, run_id, recovery=False)

    async def recovery_wakeup(self, scope, run_id):
        """Resume only the original managed root; controls retain effect authority."""
        await self._wakeup(scope, run_id, recovery=True)

    async def _wakeup(self, scope, run_id, *, recovery):
        self._check_loop()
        if self._closing:
            raise ValidationError("Local service is closing")
        if scope != self._controls.scope:
            raise ValidationError("Local service wakeup Scope mismatch")
        self._controls.verify()
        original_run_id = run_id
        parent_of = getattr(self._engine, "parent_run_id", None)
        seen = set()
        while callable(parent_of):
            if run_id in seen or len(seen) >= 16:
                raise ValidationError("Managed service ownership is cyclic or exceeds depth")
            seen.add(run_id)
            parent = parent_of(run_id)
            if parent is None:
                break
            if type(parent) is not str or not parent:
                raise ValidationError("Managed service root requires an original Run identity")
            run_id = parent
        if run_id in self._active:
            self._wake_requests.add(run_id)
            return
        state = (await self._controls.status(run_id)).state
        ready = {
            "queued",
            "running",
            "waiting_input",
        }
        if recovery:
            ready |= {"waiting_approval", "waiting_reconciliation", "outcome_unknown", "cancelling"}
        if state not in ready:
            # An applied child control can make its owner runnable while an
            # independent sibling still determines the aggregate root pause.
            if (
                original_run_id == run_id
                or state not in {"waiting_approval", "waiting_reconciliation", "outcome_unknown"}
                or (await self._controls.status(original_run_id)).state != "running"
            ):
                return
        self._start(run_id)

    def _start(self, run_id):
        self._controls.verify()
        task = asyncio.create_task(self._engine.drive(run_id))
        self._active[run_id] = task

        def finished(value):
            if self._active.get(run_id) is value:
                self._active.pop(run_id)
            if not value.cancelled():
                error = value.exception()
                if error is not None:
                    self._errors.append(
                        {
                            "run_id": run_id,
                            "code": error.code if isinstance(error, RalfError) else "drive_failed",
                        }
                    )
            if run_id in self._wake_requests:
                self._wake_requests.discard(run_id)
                if not self._closing and not value.cancelled() and value.exception() is None:
                    try:
                        self._controls.verify()
                        if self._engine.status(run_id).state not in {
                            "succeeded",
                            "failed",
                            "cancelled",
                        }:
                            self._start(run_id)
                    except Exception as error:
                        self._errors.append(
                            {
                                "run_id": run_id,
                                "code": error.code
                                if isinstance(error, RalfError)
                                else "drive_failed",
                            }
                        )

        task.add_done_callback(finished)

    async def _close(self):
        if self._owned_push is not None:
            self._push_stop.set()
            if self._push_task is not None:
                await asyncio.gather(self._push_task, return_exceptions=True)
            await self._owned_push.aclose()
            self._owned_push = None
        if not self._engine_closed:
            active = tuple(self._active.items())
            for run_id, _ in active:
                # Local controls finish synchronously on this coordinator; the
                # status/cancel sequence introduces no cooperative await gap.
                # Terminal state still does not prove the real drive has exited.
                if (await self._controls.status(run_id)).state not in {
                    "succeeded",
                    "failed",
                    "cancelled",
                }:
                    await self._controls.cancel(
                        run_id, command_id=f"a2a-host-stop:{self._stop_nonce}:{run_id}"
                    )
            # Cancellation requests do not prove real provider/tool calls ended.
            await asyncio.gather(*(task for _, task in active), return_exceptions=True)
            _complete_sync_none(await self._engine.wait_for_threads(), "Engine thread drain")
            close_engine(self._engine)
            self._engine_closed = True
        if not self._inbox_closed:
            operation = (
                self._inbox.aclose
                if is_async_callable(getattr(self._inbox, "aclose", None))
                else self._inbox.close
            )
            value = await operation() if is_async_callable(operation) else operation()
            _complete_sync_none(await _completed(value, "Inbox close"), "Inbox close")
            self._inbox_closed = True
        self._closed = True

    async def aclose(self):
        self._check_loop()
        if asyncio.current_task() in (self._close_task, self._push_task):
            raise ValidationError("Local service close cannot reenter itself")
        if self._closed:
            return
        self._closing = True
        if self._close_task is None or self._close_task.done():
            self._close_task = asyncio.create_task(self._close())
            self._close_task.add_done_callback(
                lambda task: None if task.cancelled() else task.exception()
            )
        await asyncio.shield(self._close_task)

    async def __call__(self, scope, receive, send):
        self._check_loop()
        if scope["type"] == "lifespan":
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    try:
                        await self.start()
                    except Exception:
                        await send(
                            {"type": "lifespan.startup.failed", "message": "Service start failed"}
                        )
                        return
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    try:
                        await self.aclose()
                    except Exception:
                        await send(
                            {"type": "lifespan.shutdown.failed", "message": "Resource close failed"}
                        )
                    else:
                        await send({"type": "lifespan.shutdown.complete"})
                    return
        elif self._closing and scope["type"] == "http":
            await self.application._reply(send, 503, {"error": "service_closing"})
        else:
            await self.application(scope, receive, send)
