"""Ordered fallback between compatible, stateless model providers."""

import copy
import inspect
from dataclasses import asdict, replace

from .errors import DefinitionMismatch, ProviderUnavailable, ValidationError
from .middleware import _entry, _identity
from .model_continuation import ContinuedModelResponse, provider_continuation_identity
from .model_protocol import ModelCapabilities, ModelStreamEvent, request
from .ports import _complete_sync_none, is_async_callable, is_sync_callable
from .types import ModelResponse, canonical

_ADAPTER = "ordered-fallback"


def _route_count(routes):
    if not isinstance(routes, (list, tuple)) or not 2 <= len(routes) <= 4:
        raise ValidationError("An ordered fallback requires two to four model routes")


def _stream_method(provider):
    method = getattr(provider, "stream", None)
    return method if inspect.isasyncgenfunction(method) or is_sync_callable(method) else None


def _capabilities(provider):
    declared = getattr(provider, "capabilities", None)
    if declared is None:
        return ModelCapabilities(streaming=False)
    if not isinstance(declared, ModelCapabilities):
        raise ValidationError("Fallback route capabilities require ModelCapabilities")
    return replace(declared, streaming=declared.streaming and _stream_method(provider) is not None)


def _descriptor(provider):
    if provider_continuation_identity(provider) is not None:
        raise ValidationError("Ordered fallback cannot accept provider-native continuation")
    preflight = getattr(provider, "validate_request", None)
    if preflight is not None and not is_sync_callable(preflight):
        raise ValidationError("Fallback route preflight must be synchronous")
    stream = _stream_method(provider)
    return {
        **_identity(provider, ("complete",), is_async_callable),
        "validate_request": None if preflight is None else _entry(preflight),
        "stream": None if stream is None else _entry(stream),
        "capabilities": asdict(_capabilities(provider)),
    }


def _received(response, index, rejections):
    if not isinstance(response, ModelResponse) or isinstance(response, ContinuedModelResponse):
        raise ValidationError("Fallback route must return a stateless ModelResponse")
    if response.usage is not None and not isinstance(response.usage, dict):
        return response
    return replace(
        response,
        usage={
            **(response.usage or {}),
            "relf_fallback": {"selected": index, "prior_rejections": list(rejections)},
        },
    )


class FallbackModelProvider:
    """Try the next explicit route only after a typed rejection without a result."""

    def __init__(self, routes):
        from .model_router import ModelRouter

        _route_count(routes)
        if len({id(route) for route in routes}) != len(routes) or any(
            isinstance(route, (FallbackModelProvider, ModelRouter)) for route in routes
        ):
            raise ValidationError("Fallback routes must be distinct and cannot nest")
        self._routes = tuple(routes)
        self._pinned = canonical(self.identity)

    @property
    def capabilities(self):
        values = [asdict(_capabilities(route)) for route in self._routes]
        return ModelCapabilities(
            **{name: all(value[name] for value in values) for name in values[0]}
        )

    @property
    def identity(self):
        return {
            "kind": _ADAPTER,
            "version": "1",
            "routes": [_descriptor(route) for route in self._routes],
            "entry_points": {
                name: _entry(getattr(self, name))
                for name in ("complete", "_stream", "validate_request", "_prepare", "_verify")
            },
        }

    def _verify(self):
        if canonical(self.identity) != self._pinned:
            raise DefinitionMismatch("Ordered model routes changed")

    def _prepare(self, messages, tools):
        self._verify()
        messages, tools = request(messages, tools, self.capabilities)
        for route in self._routes:
            preflight = getattr(route, "validate_request", None)
            if preflight is not None:
                _complete_sync_none(
                    preflight(copy.deepcopy(messages), copy.deepcopy(tools)),
                    "Fallback route preflight",
                )
        self._verify()
        return messages, tools

    def validate_request(self, messages, tools):
        self._prepare(messages, tools)

    async def complete(self, messages, tools):
        messages, tools = self._prepare(messages, tools)
        rejections = []
        for index, route in enumerate(self._routes):
            self._verify()
            try:
                response = await route.complete(copy.deepcopy(messages), copy.deepcopy(tools))
            except ProviderUnavailable as exc:
                if index + 1 == len(self._routes):
                    raise
                rejections.append(exc.reason)
            else:
                return _received(response, index, rejections)

    @property
    def stream(self):
        if not self.capabilities.streaming:
            raise AttributeError("Every fallback route must support streaming")
        return self._stream

    async def _stream(self, messages, tools):
        messages, tools = self._prepare(messages, tools)
        rejections = []
        for index, route in enumerate(self._routes):
            self._verify()
            seen, completed, rejected = False, None, None
            try:
                iterator = route.stream(copy.deepcopy(messages), copy.deepcopy(tools))
            except ProviderUnavailable as exc:
                rejected = exc
            else:
                if not callable(getattr(iterator, "aclose", None)):
                    if inspect.iscoroutine(iterator):
                        iterator.close()
                    raise ValidationError("Fallback route requires a closable model stream")
                try:
                    while True:
                        try:
                            event = await anext(iterator)
                        except StopAsyncIteration:
                            break
                        except ProviderUnavailable as exc:
                            rejected = exc
                            break
                        seen = True
                        if not isinstance(event, ModelStreamEvent) or completed is not None:
                            raise ValidationError("Invalid event after complete model response")
                        if event.kind == "response":
                            completed = event.response
                        else:
                            yield event
                finally:
                    _complete_sync_none(await iterator.aclose(), "Fallback stream close")
            if rejected is not None:
                if seen or index + 1 == len(self._routes):
                    raise rejected
                rejections.append(rejected.reason)
                continue
            if completed is None:
                raise ValidationError("Fallback route did not complete its stream")
            yield ModelStreamEvent("response", response=_received(completed, index, rejections))
            return


def prepare_model_fallback(registry, declaration):
    from .runtime_builder import _fields, _prepare_bundle
    from .runtime_config import component_declaration

    config = declaration["config"]
    _fields(config, {"routes"})
    routes = config.get("routes")
    _route_count(routes)
    components = [component_declaration(route) for route in routes]
    if any(route["adapter"] in {_ADAPTER, "model-router"} for route in components):
        raise ValidationError("Fallback routes cannot nest")
    return _prepare_bundle(
        registry, "provider", components, FallbackModelProvider, "Fallback route factory"
    )
