"""Owned client lifetime, separate from local execution authority and factories."""

import asyncio
from contextlib import contextmanager
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
from types import MappingProxyType

from .errors import ValidationError
from .ports import _complete_sync_none, _invoke_sync_none, is_async_callable, is_sync_callable


@dataclass
class _OwnedResource:
    resource: object
    asynchronous: bool
    task: asyncio.Task | None = None


def _observe(task):
    if not task.cancelled():
        task.exception()


async def _close_async(method):
    _complete_sync_none(await method(), "Resource aclose")


class BuildContext:
    def __init__(self, store, db_path, scope, base_dir, *, allow_async=False, resource_owner=None):
        self.store, self.db_path, self.scope = store, str(db_path), scope
        self.base_dir = Path(base_dir).resolve()
        self.tools = None
        self.providers = MappingProxyType({})
        self._resources = []
        self._cleaning = False
        self._cleanup_started = False
        self._allow_async = allow_async
        self._loop = None
        self._resource_owner = resource_owner
        if resource_owner is not None:
            if (
                not isinstance(resource_owner, BuildContext)
                or resource_owner._resource_owner is not None
                or store is not None
                or resource_owner.store is not None
                or scope != resource_owner.scope
                or self.base_dir != resource_owner.base_dir
                or allow_async != resource_owner._allow_async
            ):
                raise ValidationError("Shared resources require one compatible owning context")
            self._resources = resource_owner._resources

    def own(self, resource):
        if resource is self.store:
            return resource
        return self._own(resource, asynchronous=False)

    def own_async(self, resource):
        if not self._allow_async:
            raise ValidationError("Async resources require RuntimeBuilder.abuild")
        if resource is self.store:
            raise ValidationError("Execution authority remains synchronously owned by the Engine")
        return self._own(resource, asynchronous=True)

    def _own(self, resource, *, asynchronous):
        if self._resource_owner is not None:
            return self._resource_owner._own(resource, asynchronous=asynchronous)
        if self._cleanup_started:
            raise ValidationError("Cannot register owned resources after cleanup starts")
        method = getattr(resource, "aclose" if asynchronous else "close", None)
        if not (is_async_callable(method) if asynchronous else is_sync_callable(method)):
            raise ValidationError(
                "Owned async resources require async aclose"
                if asynchronous
                else "Owned resources require synchronous close"
            )
        for owned in self._resources:
            if owned.resource is resource:
                if owned.asynchronous != asynchronous:
                    raise ValidationError("An owned resource cannot change its close mode")
                return resource
        if asynchronous:
            loop = asyncio.get_running_loop()
            if self._loop is not None and self._loop is not loop:
                raise ValidationError("Async resources must share their creation loop")
            self._loop = loop
        self._resources.append(_OwnedResource(resource, asynchronous))
        return resource

    def path(self, value):
        if not isinstance(value, str) or not value.strip():
            raise ValidationError("Resource path must be a non-empty string")
        path = Path(value)
        return str((path if path.is_absolute() else self.base_dir / path).resolve())

    @property
    def has_async_resources(self):
        return any(owned.asynchronous for owned in self._resources)

    def _check_loop(self):
        if self._resource_owner is not None:
            return self._resource_owner._check_loop()
        if self.has_async_resources and asyncio.get_running_loop() is not self._loop:
            raise ValidationError("Async cleanup must use the resource creation loop")

    def _require_sync_cleanup(self):
        if self.has_async_resources:
            raise ValidationError("Async resources require await runtime.aclose() or async with")

    def _check_cleanup_origin(self):
        current = asyncio.current_task()
        if any(owned.task is current for owned in self._resources):
            raise ValidationError("Resource cleanup cannot reenter its owning runtime cleanup")

    @contextmanager
    def _cleanup_guard(self):
        if self._cleaning:
            raise ValidationError("Resource cleanup is already in progress")
        self._cleanup_started = True
        self._cleaning = True
        try:
            yield
        finally:
            self._cleaning = False

    def cleanup(self):
        self._require_resource_ownership()
        self._require_sync_cleanup()
        with self._cleanup_guard():
            while self._resources:
                owned = self._resources[-1]
                _invoke_sync_none(getattr(owned.resource, "close", None), "Resource close")
                self._resources.pop()

    async def cleanup_async(self):
        self._require_resource_ownership()
        self._check_loop()
        self._check_cleanup_origin()
        with self._cleanup_guard():
            while self._resources:
                owned = self._resources[-1]
                if not owned.asynchronous:
                    _invoke_sync_none(getattr(owned.resource, "close", None), "Resource close")
                else:
                    if owned.task is None:
                        method = getattr(owned.resource, "aclose", None)
                        if not is_async_callable(method):
                            raise ValidationError("Owned resources require async aclose")
                        owned.task = asyncio.create_task(_close_async(method))
                        owned.task.add_done_callback(_observe)
                    try:
                        await asyncio.shield(owned.task)
                    except asyncio.CancelledError:
                        if owned.task.cancelled():
                            owned.task = None
                        raise
                    except BaseException:
                        owned.task = None
                        raise
                self._resources.pop()

    def _require_resource_ownership(self):
        if self._resource_owner is not None:
            raise ValidationError("Shared resources require their owning Host cleanup")


_GUARDED_METHODS = {
    "submit",
    "fork_from_checkpoint",
    "drive",
    "status",
    "timing",
    "root_capacity",
    "events",
    "approve",
    "cancel",
    "reconcile",
    "diagnostics",
    "workflow_progress",
    "send_input",
    "patch_plan",
    "compact_messages",
    "parent_run_id",
    "memory_stages",
    "context_stages",
    "context_artifacts",
}


class RuntimeInstance:
    """Close execution first; cleanup failures leave a retriable, stopped instance."""

    def __init__(self, engine, context, *, drain_engine=True):
        self._engine, self._context = engine, context
        self._drain_engine = drain_engine
        self._cleanup_only = False
        self._engine_closed = False
        self._async_shutdown = False
        self._aclosing = False
        self._coding_shutdown = False
        self._coding_cleanup_token = None

    @classmethod
    def _for_cleanup(cls, engine, context):
        instance = cls(engine, context, drain_engine=False)
        instance._cleanup_only = True
        return instance

    def _ensure_open(self):
        if self._cleanup_only or self._engine_closed or self._async_shutdown:
            raise ValidationError("Runtime is closing or closed; retry resource cleanup only")

    def __getattr__(self, name):
        self._ensure_open()
        value = getattr(self._engine, name)
        if name not in _GUARDED_METHODS or not callable(value):
            return value
        if is_async_callable(value):

            @wraps(value)
            async def operation(*args, **kwargs):
                self._ensure_open()
                self._context._check_loop()
                return await value(*args, **kwargs)
        else:

            @wraps(value)
            def operation(*args, **kwargs):
                self._ensure_open()
                return value(*args, **kwargs)

        return operation

    def __enter__(self):
        self._ensure_open()
        self._context._require_sync_cleanup()
        return self

    def __exit__(self, *args):
        self.close()

    async def __aenter__(self):
        self._ensure_open()
        self._context._check_loop()
        return self

    async def __aexit__(self, *args):
        await self.aclose()

    def _close_engine(self):
        if not self._engine_closed:
            owner = self._engine if self._engine is not None else self._context.store
            _invoke_sync_none(owner.close, "Engine close")
            self._engine_closed = True

    def close(self):
        if self._aclosing or (self._async_shutdown and not self._engine_closed):
            raise ValidationError("Async shutdown is in progress; retry await runtime.aclose()")
        self._context._require_sync_cleanup()
        self._close_engine()
        self._context.cleanup()

    async def aclose(self):
        self._context._check_cleanup_origin()
        if self._aclosing:
            raise ValidationError("Runtime is already closing")
        if self._engine_closed and not self._context._resources:
            return
        self._context._check_loop()
        self._aclosing = True
        self._async_shutdown = True
        try:
            if not self._engine_closed and self._engine is not None:
                from .delegated_coding import registered_coding_tool

                tools = getattr(self._engine, "tools", None)
                owned = {id(item.resource) for item in self._context._resources}
                self._coding_shutdown = self._coding_shutdown or any(
                    handler is not None and id(handler.runner) in owned
                    for name in getattr(tools, "_tools", {})
                    for handler in (registered_coding_tool(tools.get(name)),)
                )
                if self._coding_cleanup_token is None:
                    if self._coding_shutdown:
                        self._coding_cleanup_token = self._engine._begin_coding_cleanup()
            if self._drain_engine and self._engine is not None and not self._engine_closed:
                wait = getattr(self._engine, "wait_for_threads", None)
                if not is_async_callable(wait):
                    raise ValidationError("Engine wait_for_threads must be async")
                _complete_sync_none(await wait(), "Engine wait_for_threads")
            if self._coding_shutdown and not self._engine_closed and self._context._resources:
                preclose = getattr(self._engine, "preclose_delegated", None)
                if not is_async_callable(preclose):
                    raise ValidationError("Owned Coding requires original Engine preclose")
                _complete_sync_none(
                    await preclose(_cleanup_token=self._coding_cleanup_token),
                    "Engine delegated preclose",
                )
                await self._context.cleanup_async()
                self._engine._finish_coding_cleanup(self._coding_cleanup_token)
            self._close_engine()
            await self._context.cleanup_async()
        finally:
            self._aclosing = False

    async def wait_for_threads(self):
        if self._engine is not None and not self._engine_closed:
            self._context._check_loop()
            _complete_sync_none(await self._engine.wait_for_threads(), "Engine wait_for_threads")
