"""Trusted Python tools with explicit effect contracts and fixed definitions."""

import asyncio
import copy
import inspect
import json
import threading
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field, replace
from functools import partial
from types import (
    BuiltinFunctionType,
    ClassMethodDescriptorType,
    FunctionType,
    MethodDescriptorType,
    MethodType,
    MethodWrapperType,
    WrapperDescriptorType,
)
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from .errors import DefinitionMismatch, ValidationError
from .schema_validation import is_valid
from .types import canonical, credits, digest

_INPUT_GUARD_CONFIG = "relf_tool_input_guard"


class ThreadExecutionTracker:
    """Keep execution ownership until a synchronous callable really exits.

    Cancelling an asyncio Future does not stop its running executor thread.
    Pending calls may be withdrawn, but only the worker can finish a call
    that has begun. Neither transition depends on event-loop callbacks.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._calls: dict[object, tuple[str | None, bool]] = {}
        self._waiters: set[tuple[asyncio.AbstractEventLoop, asyncio.Future]] = set()

    @property
    def has_active(self) -> bool:
        return self.active_count > 0

    @property
    def active_count(self) -> int:
        with self._lock:
            return len(self._calls)

    def has_active_for(self, group: str) -> bool:
        with self._lock:
            return any(owner == group for owner, _ in self._calls.values())

    def _register(self, group):
        token = object()
        with self._lock:
            self._calls[token] = (group, False)
        return token

    def _begin(self, token):
        with self._lock:
            call = self._calls.get(token)
            if call is None:
                return False
            self._calls[token] = (call[0], True)
            return True

    def _finish(self, token):
        with self._lock:
            self._calls.pop(token, None)
            waiters = tuple(self._waiters)
        self._notify(waiters)

    def _withdraw_pending(self, token):
        with self._lock:
            call = self._calls.get(token)
            if call is not None and not call[1]:
                self._calls.pop(token)
                waiters = tuple(self._waiters)
            else:
                waiters = ()
        self._notify(waiters)

    @staticmethod
    def _notify(waiters):
        def wake(future):
            if not future.done():
                future.set_result(None)

        for loop, future in waiters:
            try:
                loop.call_soon_threadsafe(wake, future)
            except RuntimeError:
                # Execution ownership has already been cleared in the worker.
                # A closed loop cannot receive a drain notification.
                pass

    async def run(self, function, *args, group: str | None = None, **kwargs):
        token = self._register(group)

        def call():
            # The executor can already be running while cancellation withdraws
            # the pending call. Never start the handler after that withdrawal.
            if not self._begin(token):
                return None
            try:
                return function(*args, **kwargs)
            finally:
                self._finish(token)

        try:
            return await asyncio.to_thread(call)
        except BaseException:
            self._withdraw_pending(token)
            raise

    async def drain(self, group: str | None = None):
        loop = asyncio.get_running_loop()
        while True:
            with self._lock:
                active = (
                    self._calls
                    if group is None
                    else any(owner == group for owner, _ in self._calls.values())
                )
                if not active:
                    return
                waiter = (loop, loop.create_future())
                self._waiters.add(waiter)
            try:
                await waiter[1]
            finally:
                with self._lock:
                    self._waiters.discard(waiter)


current_thread_tracker: ContextVar[ThreadExecutionTracker | None] = ContextVar(
    "ralf_thread_execution_tracker", default=None
)
current_thread_group: ContextVar[str | None] = ContextVar(
    "ralf_thread_execution_group", default=None
)


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    input_schema: dict
    version: str = "1"
    effect: str = "read_only"
    requires_approval: bool = False
    cost: int = 1
    config: dict = field(default_factory=dict)
    approval_rejection: str = "fail"

    def __post_init__(self):
        if not self.name or not self.version:
            raise ValidationError("Tool name and version must be non-empty")
        if self.effect not in {
            "read_only",
            "idempotent_write",
            "queryable_write",
            "unqueryable_write",
        }:
            raise ValidationError("Unknown tool effect category")
        if isinstance(self.config, dict) and "relf_parallel_safe" in self.config:
            if type(self.config["relf_parallel_safe"]) is not bool:
                raise ValidationError("relf_parallel_safe requires a boolean")
            if self.config["relf_parallel_safe"] and (
                self.effect != "read_only" or self.requires_approval
            ):
                raise ValidationError("Parallel-safe tools must be read-only and approval-free")
        credits(self.cost)
        from .approval_feedback import MODEL_FEEDBACK, validate_rejection_mode

        validate_rejection_mode(self.approval_rejection, self.requires_approval)
        if self.approval_rejection == MODEL_FEEDBACK and "delegated_runner" in self.config:
            raise ValidationError("Model feedback requires a regular tool with explicit approval")
        from .tool_approval import EXEMPTION, approval_exemption_schema

        if isinstance(self.config, dict) and EXEMPTION in self.config:
            if self.config.keys() & {"delegated_runner", "node_executor"}:
                raise ValidationError("Approval exemption requires a regular tool")
            schema = approval_exemption_schema(
                self.config[EXEMPTION], requires_approval=self.requires_approval
            )
            object.__setattr__(self, "config", {**self.config, EXEMPTION: schema})
        try:
            Draft202012Validator.check_schema(self.input_schema)
        except SchemaError as exc:
            raise ValidationError("Invalid tool input Schema") from exc
        from .tool_output_policy import _CONFIG, ToolOutputPolicy

        if isinstance(self.config, dict) and _CONFIG in self.config:
            ToolOutputPolicy.from_dict(self.config[_CONFIG])


@dataclass(frozen=True)
class RegisteredTool:
    spec: ToolSpec
    handler: Callable
    reconciler: Callable | None
    implementation_digest: str
    _entry_pins: tuple | None = field(default=None, repr=False, compare=False)
    _input_guard: Any = field(default=None, repr=False, compare=False)
    _source_check: Callable[[], None] | None = field(default=None, repr=False, compare=False)

    def check(self):
        """Check transient executable entries without changing persisted identity."""
        if self._source_check is not None:
            self._source_check()
        if self._input_guard is not None:
            self._input_guard.check()
        if self._entry_pins is None:
            return
        try:
            current = (_entry_pin(self.handler), _entry_pin(self.reconciler))
        except ValidationError as exc:
            raise DefinitionMismatch("Original tool executable entry changed") from exc
        if not _same_entry_pin(current, self._entry_pins):
            raise DefinitionMismatch("Original tool executable entry changed")

    @property
    def manifest(self):
        self.check()
        fields = asdict(self.spec)
        if fields["approval_rejection"] == "fail":
            del fields["approval_rejection"]
        return {**fields, "implementation_digest": self.implementation_digest}

    def validate(self, arguments):
        self.check()
        if not isinstance(arguments, dict) or not is_valid(arguments, self.spec.input_schema):
            raise ValidationError(f"Arguments do not match Schema for tool {self.spec.name}")
        if self._input_guard is not None:
            self._input_guard.validate(self.spec, arguments)

    def resolve_arguments(self, arguments):
        """Resolve typed defaults before action identity, approval and policy."""
        self.check()
        from .tool_functions import TypedFunctionHandler

        if type(self.handler) is TypedFunctionHandler:
            values = self.handler.resolve_arguments(arguments)
            # The frozen Schema declares exactly the original non-context
            # parameters. Captured defaults are already merged; live signature
            # metadata and detached descriptors must not change this check.
            if any(
                name not in values for name in json.loads(self.handler._schema_json)["properties"]
            ):
                raise ValidationError("Typed arguments omit a required callable parameter")
            if self._input_guard is not None:
                self._input_guard.validate(self.spec, values)
            return values
        self.validate(arguments)
        return copy.deepcopy(arguments)


class ToolRegistry:
    def __init__(self):
        self._tools: dict[str, RegisteredTool] = {}

    @staticmethod
    def combine(*registries):
        """Build a detached registry while retaining the original executable registrations."""
        combined = ToolRegistry()
        for source in registries:
            if not isinstance(source, ToolRegistry):
                raise ValidationError("Combine requires ToolRegistry members")
            for name in source._tools:
                if name in combined._tools:
                    raise DefinitionMismatch(f"Tool already registered: {name}")
                tool = source.get(name)
                tool.check()
                combined._tools[name] = tool
        return combined

    def register(self, spec: ToolSpec, handler: Callable, *, reconciler: Callable | None = None):
        if not isinstance(spec, ToolSpec):
            raise ValidationError("Register a ToolSpec")
        if spec.name in self._tools:
            raise DefinitionMismatch(f"Tool already registered: {spec.name}")
        if isinstance(spec.config, dict) and _INPUT_GUARD_CONFIG in spec.config:
            raise ValidationError("Tool input guards require executable registration")
        if not callable(handler) or (reconciler is not None and not callable(reconciler)):
            raise ValidationError("Tool handlers and reconcilers must be callable")
        # Admission and later checks share static lookup; unsupported descriptors
        # fail before publishing a name, without evaluating their getters.
        entry_pins = (_entry_pin(handler), _entry_pin(reconciler))
        from .delegated_coding import registered_coding_tool

        registered_coding_tool(RegisteredTool(spec, handler, reconciler, ""))
        # Bound arguments, instance state and captured dependencies belong in the
        # integrator's explicit version/config identity, never inferred from repr
        # or serialized automatically (they may include secrets).
        canonical(asdict(spec))
        identities = [_callable_identity(function) for function in (handler, reconciler)]
        self._tools[spec.name] = RegisteredTool(
            copy.deepcopy(spec),
            handler,
            reconciler,
            digest(identities),
            entry_pins,
        )
        return handler

    def guard(self, name: str, guard):
        """Attach one pure guard to a registered ordinary tool before runtime assembly."""
        from .delegated_coding import registered_coding_tool
        from .tool_input_guard import _InputGuardRegistration
        from .user_input import input_tool_policy

        tool = self.get(name)
        if tool._input_guard is not None:
            raise DefinitionMismatch(f"Tool input guard already registered: {name}")
        if not isinstance(tool.spec.config, dict):
            raise ValidationError("Tool input guards require an object tool configuration")
        if input_tool_policy(tool) is not None or registered_coding_tool(tool) is not None:
            raise ValidationError("Tool input guards require an ordinary tool")
        registration = _InputGuardRegistration(guard)
        spec = replace(
            tool.spec, config={**tool.spec.config, _INPUT_GUARD_CONFIG: registration.descriptor()}
        )
        self._tools[name] = replace(tool, spec=spec, _input_guard=registration)

    def project_output(self, name: str, policy):
        """Pin a publication policy to an ordinary tool's confirmed result."""
        from .delegated_coding import registered_coding_tool
        from .tool_output_policy import _CONFIG, ToolOutputPolicy
        from .user_input import input_tool_policy

        tool = self.get(name)
        if type(policy) is not ToolOutputPolicy or not isinstance(tool.spec.config, dict):
            raise ValidationError("Tool output projection requires a ToolOutputPolicy")
        if input_tool_policy(tool) is not None or registered_coding_tool(tool) is not None:
            raise ValidationError("Tool output projection requires an ordinary tool")
        if _CONFIG in tool.spec.config:
            raise DefinitionMismatch(f"Tool output policy already registered: {name}")
        spec = replace(tool.spec, config={**tool.spec.config, _CONFIG: policy.to_dict()})
        self._tools[name] = replace(tool, spec=spec)

    def register_function(self, function, **metadata):
        """Register a keyword Python function; effect must be explicitly declared."""
        from .tool_functions import register_function

        return register_function(self, function, **metadata)

    def tool(self, **metadata):
        """Decorator returning the original callable after typed registration."""

        def decorate(function):
            self.register_function(function, **metadata)
            return function

        return decorate

    def register_many(self, entries, *, _source_checks=None):
        """Validate all entries before publishing any name into this registry."""
        staged = ToolRegistry()
        for spec, handler, reconciler in entries:
            if spec.name in self._tools:
                raise DefinitionMismatch(f"Tool already registered: {spec.name}")
            staged.register(spec, handler, reconciler=reconciler)
            if _source_checks is not None and spec.name in _source_checks:
                tool = staged._tools[spec.name]
                staged._tools[spec.name] = replace(tool, _source_check=_source_checks[spec.name])
        self._tools.update(staged._tools)

    def get(self, name: str) -> RegisteredTool:
        try:
            tool = self._tools[name]
        except KeyError as exc:
            raise DefinitionMismatch(f"Tool not registered: {name}") from exc
        # frozen dataclasses do not freeze nested Schema/config dictionaries.
        # A policy or caller receives a detached descriptor, not registry state.
        return replace(tool, spec=copy.deepcopy(tool.spec))

    def manifests(self, names):
        return {name: copy.deepcopy(self.get(name).manifest) for name in names}

    def descriptions(self, names):
        return [
            {
                "type": "function",
                "function": {
                    "name": tool.spec.name,
                    "description": tool.spec.description,
                    "parameters": copy.deepcopy(tool.spec.input_schema),
                },
            }
            for tool in (self.get(name) for name in names)
        ]


def _class_entry(owner, name):
    # Read actual MRO dictionaries, bypassing metaclass/descriptor getters.
    for base in type.__dict__["__mro__"].__get__(owner):
        namespace = type.__dict__["__dict__"].__get__(base)
        if name in namespace:
            return namespace[name]
    raise ValidationError(f"Unsupported callable descriptor for {name}")


def _direct_function_pin(function):
    if type(function) is FunctionType:
        return (function, function.__code__)
    if type(function) in {
        BuiltinFunctionType,
        MethodDescriptorType,
        ClassMethodDescriptorType,
        WrapperDescriptorType,
    }:
        return (function,)
    raise ValidationError(
        "Unsupported callable descriptor; use an explicit Python function wrapper"
    )


def _descriptor_pin(descriptor):
    # Only these built-in descriptor forms have known binding behavior. Custom
    # descriptors (including subclasses overriding __get__) need an explicit
    # ordinary wrapper, rather than running arbitrary getters during validation.
    if type(descriptor) in {staticmethod, classmethod}:
        return (descriptor, _direct_function_pin(descriptor.__func__))
    if type(descriptor) is property:
        return (descriptor, _direct_function_pin(descriptor.fget))
    return _direct_function_pin(descriptor)


def _entry_pin(function):
    # Only direct entries and code objects are retained, by identity. Never
    # serialize defaults, closures, receiver state or partial arguments.
    if function is None:
        return None
    if isinstance(function, partial):
        if _class_entry(type(function), "func") is not partial.func:
            raise ValidationError("Unsupported callable descriptor for partial.func; use a wrapper")
        return (
            function,
            _entry_pin(partial.func.__get__(function)),
            _descriptor_pin(_class_entry(type(function), "__call__")),
        )
    if type(function) is MethodType:
        return (function.__self__, _direct_function_pin(function.__func__))
    if isinstance(function, type):
        return (
            function,
            _descriptor_pin(_class_entry(type(function), "__call__")),
            _descriptor_pin(_class_entry(function, "__new__")),
            _descriptor_pin(_class_entry(function, "__init__")),
        )
    if type(function) is MethodWrapperType:
        raise ValidationError("Unsupported callable method-wrapper; use a Python function wrapper")
    if type(function) is BuiltinFunctionType:
        # This is the captured callable, just as for a captured Python method.
        # Rebinding the owner's attribute does not change this executable entry.
        return (function,)
    if type(function) in {
        FunctionType,
        MethodDescriptorType,
        ClassMethodDescriptorType,
        WrapperDescriptorType,
    }:
        return _direct_function_pin(function)
    return (function, _descriptor_pin(_class_entry(type(function), "__call__")))


def _same_entry_pin(current, original):
    if type(current) is tuple and type(original) is tuple:
        return len(current) == len(original) and all(
            _same_entry_pin(a, b) for a, b in zip(current, original, strict=True)
        )
    return current is original


def _callable_identity(function, *, read_source=None):
    from .delegated_coding import CodingToolHandler
    from .tool_functions import TypedFunctionHandler

    if type(function) is CodingToolHandler:
        return function.implementation_identity
    if type(function) is TypedFunctionHandler:
        return function.implementation_identity
    if function is None:
        return None
    if isinstance(function, partial):
        return {
            "kind": "partial",
            "function": _callable_identity(function.func, read_source=read_source),
        }
    if inspect.ismethod(function):
        owner = function.__self__
        owner_type = owner if inspect.isclass(owner) else type(owner)
        return {
            "kind": "bound-method",
            "owner": f"{owner_type.__module__}.{owner_type.__qualname__}",
            "function": _callable_identity(function.__func__, read_source=read_source),
        }
    target = function if hasattr(function, "__qualname__") else type(function)
    try:
        source = (inspect.getsource if read_source is None else read_source)(target)
    except (OSError, TypeError):
        source = None
    return {"module": target.__module__, "name": target.__qualname__, "source": source}


async def invoke(
    function,
    arguments: dict,
    context,
    *,
    thread_tracker: ThreadExecutionTracker | None = None,
    verify: Callable | None = None,
) -> Any:
    values = copy.deepcopy(arguments)
    if verify is not None:
        verify()
    if inspect.iscoroutinefunction(function):
        return await function(values, context)

    def call():
        # A worker may have waited in the pool while registration drifted.
        if verify is not None:
            verify()
        return function(values, context)

    # A trusted sync handler cannot block the coordinator's event loop.
    tracker = thread_tracker or current_thread_tracker.get()
    if tracker is None:
        result = await asyncio.to_thread(call)
    else:
        result = await tracker.run(call, group=context.run_id)
    if inspect.isawaitable(result):
        return await result
    return result
