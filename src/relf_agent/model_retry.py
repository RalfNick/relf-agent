"""Bounded retries for confirmed rejections of a stateless model request."""

import copy
import inspect
from asyncio import sleep
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace

from .errors import DefinitionMismatch, ProviderError, ProviderUnavailable, ValidationError
from .middleware import _entry
from .model_continuation import ContinuedModelResponse
from .model_fallback import FallbackModelProvider, _capabilities, _descriptor
from .model_protocol import ModelStreamEvent, request
from .model_router import ModelRouter
from .ports import _complete_sync_none
from .types import ModelResponse, canonical

_ADAPTER = "model-retry"
_DEFAULT_DELAYS = (0.25, 0.5)
_COMPOSITE_ADAPTERS = {_ADAPTER, "ordered-fallback", "model-router"}
_ADMISSION = ContextVar("relf_model_retry_admission", default=None)


@contextmanager
def model_retry_admission(check):
    """Let retries consult the authority for the in-flight model invocation."""
    token = _ADMISSION.set(check)
    try:
        yield
    finally:
        _ADMISSION.reset(token)


async def _before_retry(delay):
    await sleep(delay)
    check = _ADMISSION.get()
    if check is not None:
        await check()


def requires_retry_admission(identity):
    """Recognize opt-in retry identities through the built-in provider wrappers."""
    if not isinstance(identity, dict):
        return False
    kind = identity.get("kind")
    if kind == _ADAPTER:
        return identity.get("retry_admission") == 1
    if kind == "tool-structured" and identity.get("correction_admission") == 1:
        return True
    if kind in ("ordered-fallback", "model-router"):
        routes = identity.get("routes")
        return isinstance(routes, list) and any(requires_retry_admission(route) for route in routes)
    if kind in (None, "middleware-provider", "streamed-model-provider", "tool-structured"):
        return requires_retry_admission(identity.get("provider", identity.get("configuration")))
    return False


def _check_delays(delays):
    if (
        not isinstance(delays, (list, tuple))
        or not 1 <= len(delays) <= 3
        or any(type(delay) not in (int, float) or not 0 <= delay <= 5 for delay in delays)
    ):
        raise ValidationError("Model retry requires one to three delays of 0 to 5 seconds")


def _received(response, rejections):
    if not isinstance(response, ModelResponse) or isinstance(response, ContinuedModelResponse):
        raise ValidationError("Model retry requires a stateless ModelResponse")
    if response.usage is not None and not isinstance(response.usage, dict):
        return response
    return replace(
        response,
        usage={
            **(response.usage or {}),
            "relf_retry": {"attempts": len(rejections) + 1, "prior_rejections": list(rejections)},
        },
    )


class RetryModelProvider:
    """Retry a confirmed rejection with fixed delays inside the original invocation."""

    def __init__(self, provider, *, delays=_DEFAULT_DELAYS):
        _check_delays(delays)
        if isinstance(provider, (RetryModelProvider, FallbackModelProvider, ModelRouter)):
            raise ValidationError("Place model retry inside a route around a single provider")
        self._provider = provider
        self._delays = tuple(delays)
        self._pinned = canonical(self.identity)

    @property
    def capabilities(self):
        return _capabilities(self._provider)

    @property
    def identity(self):
        return {
            "kind": _ADAPTER,
            "version": "1",
            "retry_admission": 1,
            "provider": _descriptor(self._provider),
            "delays": list(self._delays),
            "entry_points": {
                "received": _entry(_received),
                "before_retry": _entry(_before_retry),
                **{
                    name: _entry(getattr(self, name))
                    for name in ("_verify", "_preflight", "validate_request", "complete", "_stream")
                },
            },
        }

    def _verify(self):
        if canonical(self.identity) != self._pinned:
            raise DefinitionMismatch("Registered model retry definition changed")

    def _preflight(self, messages, tools):
        self._verify()
        validate = getattr(self._provider, "validate_request", None)
        if validate is not None:
            _complete_sync_none(
                validate(copy.deepcopy(messages), copy.deepcopy(tools)), "Model retry preflight"
            )
        self._verify()

    def validate_request(self, messages, tools):
        self._preflight(*request(messages, tools, self.capabilities))

    async def complete(self, messages, tools):
        messages, tools = request(messages, tools, self.capabilities)
        rejections = []
        for index in range(len(self._delays) + 1):
            self._preflight(messages, tools)
            try:
                response = await self._provider.complete(
                    copy.deepcopy(messages), copy.deepcopy(tools)
                )
            except ProviderUnavailable as error:
                if index == len(self._delays):
                    raise
                rejections.append(error.reason)
            else:
                return _received(response, rejections)
            await _before_retry(self._delays[index])

    @property
    def stream(self):
        if not self.capabilities.streaming:
            raise AttributeError("The retry provider does not support streaming")
        return self._stream

    async def _stream(self, messages, tools):
        messages, tools = request(messages, tools, self.capabilities)
        rejections = []
        for index in range(len(self._delays) + 1):
            self._preflight(messages, tools)
            seen, final, rejected = False, None, None
            try:
                iterator = self._provider.stream(copy.deepcopy(messages), copy.deepcopy(tools))
            except ProviderUnavailable as error:
                rejected = error
            else:
                if not callable(getattr(iterator, "aclose", None)):
                    if inspect.iscoroutine(iterator):
                        iterator.close()
                    raise ValidationError("Model retry requires a closable stream")
                try:
                    while True:
                        try:
                            event = await anext(iterator)
                        except StopAsyncIteration:
                            break
                        except ProviderUnavailable as error:
                            if seen:
                                raise ProviderError(
                                    "Model stream failed after receiving output"
                                ) from error
                            rejected = error
                            break
                        seen = True
                        if not isinstance(event, ModelStreamEvent) or final is not None:
                            raise ValidationError("Invalid event after complete model response")
                        if event.kind == "response":
                            final = event.response
                        else:
                            yield event
                finally:
                    try:
                        _complete_sync_none(await iterator.aclose(), "Model retry stream close")
                    except ProviderUnavailable as error:
                        raise ProviderError("Model stream could not be closed") from error
            if rejected is not None:
                if index == len(self._delays):
                    raise rejected
                rejections.append(rejected.reason)
                await _before_retry(self._delays[index])
                continue
            if final is None:
                raise ValidationError("Model retry did not complete the stream")
            yield ModelStreamEvent("response", response=_received(final, rejections))
            return


def prepare_model_retry(registry, declaration):
    from .runtime_builder import _fields, _prepare_bundle
    from .runtime_config import component_declaration

    config = declaration["config"]
    _fields(config, {"provider", "delays"})
    if "provider" not in config:
        raise ValidationError("Model retry requires a provider declaration")
    delays = config.get("delays", _DEFAULT_DELAYS)
    _check_delays(delays)
    delays = tuple(delays)
    component = component_declaration(config["provider"])
    if component["adapter"] in _COMPOSITE_ADAPTERS:
        raise ValidationError("Place model retry inside a route around a single provider")

    def build(providers):
        return RetryModelProvider(providers[0], delays=delays)

    return _prepare_bundle(registry, "provider", [component], build, "Fallback route factory")
