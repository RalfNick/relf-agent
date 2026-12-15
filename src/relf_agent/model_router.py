"""Choose a stateless model route using the frozen request shape."""

import inspect
import re
from dataclasses import dataclass, replace
from typing import Protocol

from .errors import DefinitionMismatch, ValidationError
from .middleware import _entry, _identity
from .model_continuation import ContinuedModelResponse
from .model_fallback import _capabilities, _descriptor
from .model_protocol import ModelCapabilities, ModelStreamEvent, request
from .ports import _complete_sync_none, is_sync_callable
from .types import ModelResponse, canonical

_ADAPTER = "model-router"


@dataclass(frozen=True)
class ModelRouteRequest:
    tools: bool
    images: bool
    request_bytes: int


class ModelRoutePolicy(Protocol):
    """A pure, synchronous choice among already compatible route names."""

    identity: dict

    def select(self, shape: ModelRouteRequest, eligible: tuple[str, ...]) -> str: ...


@dataclass(frozen=True)
class ModelRoute:
    name: str
    provider: object
    match_tools: bool | None = None
    match_images: bool | None = None
    max_request_bytes: int | None = None

    def __post_init__(self):
        if type(self.name) is not str or not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", self.name):
            raise ValidationError("Model route names require a short non-secret identifier")
        for value in (self.match_images, self.match_tools):
            if value is not None and type(value) is not bool:
                raise ValidationError("Model route filters must be booleans")
        value = self.max_request_bytes
        if value is not None and (type(value) is not int or value <= 0):
            raise ValidationError("Model route request byte limit must be a positive integer")

    def _allows(self, shape, capabilities):
        return (
            capabilities.text
            and (not shape.tools or capabilities.tools)
            and (not shape.images or capabilities.images)
            and (self.match_tools is None or self.match_tools == shape.tools)
            and (self.match_images is None or self.match_images == shape.images)
            and (self.max_request_bytes is None or shape.request_bytes <= self.max_request_bytes)
        )


def _check_routes(routes):
    if (
        not isinstance(routes, (list, tuple))
        or not 1 <= len(routes) <= 16
        or any(type(route) is not ModelRoute for route in routes)
    ):
        raise ValidationError("A model router requires one to sixteen ModelRoute objects")
    if len({route.name for route in routes}) != len(routes):
        raise ValidationError("Model route names must be unique")


def _annotate(response, route):
    if not isinstance(response, ModelResponse) or isinstance(response, ContinuedModelResponse):
        raise ValidationError("A model route requires a stateless ModelResponse")
    if response.usage is not None and not isinstance(response.usage, dict):
        return response
    return replace(
        response, usage={**(response.usage or {}), "relf_route": {"selected": route.name}}
    )


class ModelRouter:
    """Pick one compatible route in policy order; delegate its original response."""

    def __init__(self, routes, *, policy: ModelRoutePolicy | None = None):
        _check_routes(routes)
        if any(isinstance(route.provider, ModelRouter) for route in routes):
            raise ValidationError("Model routers cannot nest")
        self._routes, self._policy = tuple(routes), policy
        self._pinned = canonical(self.identity)

    @property
    def capabilities(self):
        values = [_capabilities(r.provider) for r in self._routes]
        return ModelCapabilities(
            text=any(c.text for c in values),
            tools=any(c.text and c.tools for c in values),
            images=any(c.text and c.images for c in values),
            streaming=all(c.streaming for c in values),
        )

    @property
    def identity(self):
        return {
            "kind": _ADAPTER,
            "version": "1",
            "routes": [
                {
                    "name": route.name,
                    "match_tools": route.match_tools,
                    "match_images": route.match_images,
                    "max_request_bytes": route.max_request_bytes,
                    "provider": _descriptor(route.provider),
                }
                for route in self._routes
            ],
            "policy": (
                None
                if self._policy is None
                else _identity(self._policy, ("select",), is_sync_callable)
            ),
            "entry_points": {
                "filter": _entry(ModelRoute._allows),
                "annotate": _entry(_annotate),
                **{
                    name: _entry(getattr(self, name))
                    for name in ("_verify", "_prepare", "validate_request", "complete", "_stream")
                },
            },
        }

    def _verify(self):
        if canonical(self.identity) != self._pinned:
            raise DefinitionMismatch("Registered model routes or policy changed")

    def _prepare(self, messages, tools):
        self._verify()
        messages, tools = request(messages, tools, ModelCapabilities(images=True))
        shape = ModelRouteRequest(
            tools=bool(tools or any(m["role"] == "tool" or m.get("tool_calls") for m in messages)),
            images=any(isinstance(m.get("content"), list) for m in messages),
            request_bytes=len(canonical({"messages": messages, "tools": tools}).encode("utf-8")),
        )
        eligible = {
            route.name: route
            for route in self._routes
            if route._allows(shape, _capabilities(route.provider))
        }
        if not eligible:
            raise ValidationError("No compatible model route for this request")
        selected = (
            next(iter(eligible))
            if self._policy is None
            else self._policy.select(shape, tuple(eligible))
        )
        if type(selected) is not str or selected not in eligible:
            if inspect.iscoroutine(selected) or inspect.isgenerator(selected):
                selected.close()
            raise ValidationError("Model routing policy must select an eligible route name")
        route = eligible[selected]
        preflight = getattr(route.provider, "validate_request", None)
        if preflight is not None:
            # Preflight owns its view. It cannot rewrite the dispatched request.
            checked_messages, checked_tools = request(
                messages, tools, _capabilities(route.provider)
            )
            _complete_sync_none(preflight(checked_messages, checked_tools), "Model route preflight")
        self._verify()
        return route, messages, tools

    def validate_request(self, messages, tools):
        self._prepare(messages, tools)

    async def complete(self, messages, tools):
        route, messages, tools = self._prepare(messages, tools)
        return _annotate(await route.provider.complete(messages, tools), route)

    @property
    def stream(self):
        if not self.capabilities.streaming:
            raise AttributeError("Every model route must support streaming")
        return self._stream

    async def _stream(self, messages, tools):
        route, messages, tools = self._prepare(messages, tools)
        stream = route.provider.stream(messages, tools)
        if not callable(getattr(stream, "aclose", None)):
            if inspect.iscoroutine(stream):
                stream.close()
            raise ValidationError("Model route requires a closable stream")
        final = None
        try:
            while True:
                try:
                    event = await anext(stream)
                except StopAsyncIteration:
                    break
                if not isinstance(event, ModelStreamEvent) or final is not None:
                    raise ValidationError("Invalid event after complete model response")
                if event.kind == "response":
                    final = event.response
                else:
                    yield event
        finally:
            _complete_sync_none(await stream.aclose(), "Model route stream close")
        if final is None:
            raise ValidationError("Model route did not complete the stream")
        yield ModelStreamEvent("response", response=_annotate(final, route))


def prepare_model_router(registry, declaration):
    from .runtime_builder import _fields, _prepare_bundle
    from .runtime_config import component_declaration

    config = declaration["config"]
    _fields(config, {"routes"})
    entries = config.get("routes")
    if not isinstance(entries, list) or not 1 <= len(entries) <= 16:
        raise ValidationError("A model router requires one to sixteen route declarations")
    routes = []
    for value in entries:
        if type(value) is not dict or not {"name", "provider"}.issubset(value):
            raise ValidationError("A model route requires a name and provider")
        _fields(value, {"name", "provider", "match_tools", "match_images", "max_request_bytes"})
        provider = component_declaration(value["provider"])
        if provider["adapter"] == _ADAPTER:
            raise ValidationError("Model routers cannot nest")
        routes.append(ModelRoute(**{**value, "provider": provider}))
    _check_routes(routes)

    def build(providers):
        return ModelRouter(
            [
                replace(route, provider=provider)
                for route, provider in zip(routes, providers, strict=True)
            ]
        )

    return _prepare_bundle(
        registry, "provider", [route.provider for route in routes], build, "Fallback route factory"
    )
