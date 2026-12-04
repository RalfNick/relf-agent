"""Project a model-only function into a validated final result."""

import copy
import inspect
import json
from dataclasses import replace

from .errors import DefinitionMismatch, ProviderError, ProviderUnavailable, ValidationError
from .middleware import _entry
from .model_continuation import ContinuedModelResponse
from .model_evidence import (
    ModelOutputSchemaMismatch,
    snapshot_model_rejection,
    validate_model_usage,
)
from .model_fallback import _capabilities, _descriptor
from .model_http import MAX_FRAME_BYTES, MAX_STREAM_BYTES
from .model_protocol import ModelStreamEvent, request
from .ports import _complete_sync_none
from .schema_validation import is_valid
from .structured_output import encode_output_schema
from .types import ModelResponse, ToolCall, canonical

_ADAPTER = "tool-structured"
_OUTPUT_TOOL = "relf_submit_output"


def _schema(value):
    if type(value) is not dict or value.get("type") != "object":
        raise ValidationError("Tool structured output requires an object Schema")
    return encode_output_schema(value)


class ToolStructuredModelProvider:
    """Return a typed object through a tool-capable stateless model."""

    def __init__(self, provider, *, output_schema):
        if isinstance(provider, ToolStructuredModelProvider):
            raise ValidationError("Tool structured output cannot nest")
        self._provider = provider
        self._schema = _schema(output_schema)
        capabilities = self.capabilities
        if not capabilities.text or not capabilities.tools:
            raise ValidationError("Tool structured output requires text and tool capability")
        self._pinned = canonical(self.identity)

    @classmethod
    def with_correction(cls, provider, *, output_schema, max_corrections=1):
        """Correct only validated protocol replies that fail the output Schema."""
        return _CorrectingToolStructuredProvider(
            provider, output_schema=output_schema, max_corrections=max_corrections
        )

    @property
    def capabilities(self):
        return _capabilities(self._provider)

    @property
    def identity(self):
        return {
            "kind": _ADAPTER,
            "version": "1",
            "output_schema": json.loads(self._schema),
            "output_tool": _OUTPUT_TOOL,
            "provider": _descriptor(self._provider),
            "entry_points": {
                name: _entry(getattr(self, name))
                for name in (
                    "_verify",
                    "_prepare",
                    "_project",
                    "validate_request",
                    "complete",
                    "_stream",
                )
            },
        }

    def _verify(self):
        if canonical(self.identity) != self._pinned:
            raise DefinitionMismatch("Tool structured output provider or Schema changed")

    def _prepare(self, messages, tools):
        self._verify()
        messages, tools = request(messages, tools, self.capabilities)
        if any(tool["function"]["name"] == _OUTPUT_TOOL for tool in tools) or any(
            isinstance(call, dict)
            and isinstance(call.get("function"), dict)
            and call["function"].get("name") == _OUTPUT_TOOL
            for message in messages
            if isinstance(message.get("tool_calls"), list)
            for call in message["tool_calls"]
        ):
            raise ValidationError("Tool name is reserved for structured output")
        messages.insert(
            0,
            {
                "role": "system",
                "content": (
                    f"To return the final result, call {_OUTPUT_TOOL} by itself with the result "
                    "object. Use business tools in separate turns before submitting the result."
                ),
            },
        )
        tools.append(
            {
                "type": "function",
                "function": {
                    "name": _OUTPUT_TOOL,
                    "description": "Submit the final result object.",
                    "parameters": json.loads(self._schema),
                },
            }
        )
        preflight = getattr(self._provider, "validate_request", None)
        if preflight is not None:
            _complete_sync_none(
                preflight(copy.deepcopy(messages), copy.deepcopy(tools)),
                "Tool structured output preflight",
            )
        self._verify()
        return messages, tools

    def _project(self, result):
        self._verify()
        if (
            not isinstance(result, ModelResponse)
            or isinstance(result, ContinuedModelResponse)
            or not isinstance(result.tool_calls, (tuple, list))
            or not result.tool_calls
            or any(not isinstance(call, ToolCall) for call in result.tool_calls)
        ):
            raise ProviderError("Model did not return a valid structured-output tool decision")
        output = [call for call in result.tool_calls if call.name == _OUTPUT_TOOL]
        if not output:
            return result
        if len(result.tool_calls) != 1:
            raise ProviderError("Model must submit structured output in a separate tool call")
        arguments = output[0].arguments
        try:
            canonical(arguments)
            valid = type(arguments) is dict and is_valid(arguments, json.loads(self._schema))
        except (ValidationError, RecursionError):
            valid = False
        if not valid:
            raise ModelOutputSchemaMismatch(result.usage)
        return ModelResponse(output=copy.deepcopy(arguments), usage=result.usage)

    def validate_request(self, messages, tools):
        self._prepare(messages, tools)

    async def complete(self, messages, tools):
        messages, tools = self._prepare(messages, tools)
        return self._project(await self._provider.complete(messages, tools))

    @property
    def stream(self):
        if not self.capabilities.streaming:
            raise AttributeError("Tool structured output source has no streaming port")
        return self._stream

    async def _stream(self, messages, tools):
        messages, tools = self._prepare(messages, tools)
        iterator = self._provider.stream(messages, tools)
        if not callable(getattr(iterator, "aclose", None)):
            if inspect.iscoroutine(iterator):
                iterator.close()
            raise ProviderError("Tool structured output requires a closable model stream")
        final = None
        try:
            if not callable(getattr(iterator, "__anext__", None)):
                raise ProviderError("Tool structured output requires its original async iterator")
            while True:
                try:
                    event = await anext(iterator)
                except StopAsyncIteration:
                    break
                if not isinstance(event, ModelStreamEvent) or final is not None:
                    raise ProviderError("Invalid event after a complete model response")
                if event.kind == "response":
                    final = event.response
                else:
                    yield event
        finally:
            try:
                _complete_sync_none(await iterator.aclose(), "Tool structured output stream close")
            except ProviderUnavailable as exc:
                raise ProviderError("Tool structured output stream did not close") from exc
        yield ModelStreamEvent("response", response=self._project(final))


def _correction_limit(value):
    if type(value) is not int or not 1 <= value <= 3:
        raise ValidationError("Tool structured output requires one to three corrections")
    return value


class _CorrectingToolStructuredProvider(ToolStructuredModelProvider):
    def __init__(self, provider, *, output_schema, max_corrections):
        self._maximum = _correction_limit(max_corrections)
        super().__init__(provider, output_schema=output_schema)

    @property
    def identity(self):
        value = super().identity
        value.update(max_corrections=self._maximum, correction_admission=1)
        value["entry_points"].update(
            {
                name: _entry(getattr(self, name))
                for name in ("_correct", "_feedback", "_receive_stream", "_corrected_usage")
            }
        )
        return value

    def _feedback(self, result, messages):
        if not isinstance(result, ModelResponse) or isinstance(result, ContinuedModelResponse):
            return None
        calls = result.tool_calls
        if not isinstance(calls, (list, tuple)) or len(calls) != 1:
            return None
        call = calls[0]
        if (
            not isinstance(call, ToolCall)
            or call.name != _OUTPUT_TOOL
            or type(call.arguments) is not dict
            or not isinstance(call.call_id, str)
            or not call.call_id
        ):
            return None
        if any(
            isinstance(old, dict) and old.get("id") == call.call_id
            for message in messages
            if isinstance(message.get("tool_calls"), list)
            for old in message["tool_calls"]
        ):
            return None
        try:
            arguments = canonical(call.arguments)
            if len(arguments.encode("utf-8")) > MAX_FRAME_BYTES:
                return None
        except (ValidationError, UnicodeError, RecursionError):
            return None
        return [
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": call.call_id,
                        "type": "function",
                        "function": {"name": _OUTPUT_TOOL, "arguments": arguments},
                    }
                ],
            },
            {
                "role": "tool",
                "tool_call_id": call.call_id,
                "content": canonical(
                    {
                        "error": {
                            "code": "output_schema_mismatch",
                            "message": "Submit a corrected result object matching the output Schema.",
                        }
                    }
                ),
            },
        ]

    def _corrected_usage(self, final, observations):
        final_usage = validate_model_usage(final.usage) or {}
        all_usage = [*observations, final_usage]
        usage = {**final_usage, "relf_structured_output": {"corrections": len(observations)}}
        for field in ("input_tokens", "output_tokens"):
            usage.pop(field, None)
            if all(field in item for item in all_usage):
                usage[field] = sum(item[field] for item in all_usage)
        return replace(final, usage=usage)

    async def _receive_stream(self, messages, tools):
        stream = self._provider.stream(messages, tools)
        if not callable(getattr(stream, "aclose", None)):
            if inspect.iscoroutine(stream):
                stream.close()
            raise ProviderError("Tool structured correction requires a closable model stream")
        final, size, text = None, 0, []
        try:
            if not callable(getattr(stream, "__anext__", None)):
                raise ProviderError(
                    "Tool structured correction requires its original async iterator"
                )
            while True:
                try:
                    event = await anext(stream)
                except StopAsyncIteration:
                    break
                if not isinstance(event, ModelStreamEvent) or final is not None:
                    raise ProviderError("Invalid event after a complete model response")
                if event.kind == "response":
                    final = event.response
                elif event.text:
                    size += len(event.text.encode("utf-8"))
                    if size > MAX_STREAM_BYTES:
                        raise ProviderError("Tool structured correction stream exceeds its limit")
                    text.append(event.text)
        except ProviderUnavailable as exc:
            if text or final is not None:
                raise ProviderError("Model stream failed after producing a response") from exc
            raise
        finally:
            try:
                _complete_sync_none(
                    await stream.aclose(), "Tool structured correction stream close"
                )
            except ProviderUnavailable as exc:
                raise ProviderError("Tool structured correction stream did not close") from exc
        return final, "".join(text)

    async def _correct(self, messages, tools, *, streaming):
        from .model_retry import _before_retry

        messages, tools = self._prepare(messages, tools)
        observations = []
        for attempt in range(self._maximum + 1):
            args = copy.deepcopy(messages), copy.deepcopy(tools)
            try:
                if streaming:
                    raw, text = await self._receive_stream(*args)
                else:
                    raw, text = await self._provider.complete(*args), ""
            except ProviderUnavailable as exc:
                if observations:
                    raise ProviderError("Model rejected the corrective request") from exc
                raise
            try:
                result = self._project(raw)
            except ProviderError as exc:
                feedback = self._feedback(raw, messages) if attempt < self._maximum else None
                if feedback is None:
                    if observations and isinstance(exc, ModelOutputSchemaMismatch):
                        final = replace(raw, usage=snapshot_model_rejection(exc)["usage"])
                        raise ModelOutputSchemaMismatch(
                            self._corrected_usage(final, observations).usage
                        ) from exc
                    raise
                observations.append(validate_model_usage(raw.usage) or {})
                messages.extend(feedback)
                tools = tools[-1:]
                self._verify()
                preflight = getattr(self._provider, "validate_request", None)
                try:
                    if preflight is not None:
                        _complete_sync_none(
                            preflight(copy.deepcopy(messages), copy.deepcopy(tools)),
                            "Tool structured correction preflight",
                        )
                    await _before_retry(0)
                except ProviderUnavailable as exc:
                    raise ProviderError("Model rejected the corrective request") from exc
                self._verify()
                continue
            if observations:
                if result.tool_calls:
                    raise ProviderError("Tool structured correction returned a business tool")
                result = self._corrected_usage(result, observations)
            return result, text

    async def complete(self, messages, tools):
        result, _ = await self._correct(messages, tools, streaming=False)
        return result

    async def _stream(self, messages, tools):
        result, text = await self._correct(messages, tools, streaming=True)
        if text:
            yield ModelStreamEvent("text", text=text)
        yield ModelStreamEvent("response", response=result)


def prepare_tool_structured_provider(registry, declaration):
    from .runtime_builder import _fields, _prepare_bundle
    from .runtime_config import component_declaration

    config = declaration["config"]
    _fields(config, {"provider", "output_schema", "max_corrections"})
    if not {"provider", "output_schema"} <= config.keys():
        raise ValidationError("Tool structured output requires a Provider and output Schema")
    schema = _schema(config["output_schema"])
    source = component_declaration(config["provider"])
    if source["adapter"] == _ADAPTER:
        raise ValidationError("Tool structured output cannot nest")
    maximum = _correction_limit(config["max_corrections"]) if "max_corrections" in config else None

    def build(providers):
        if maximum is not None:
            return ToolStructuredModelProvider.with_correction(
                providers[0], output_schema=json.loads(schema), max_corrections=maximum
            )
        return ToolStructuredModelProvider(providers[0], output_schema=json.loads(schema))

    return _prepare_bundle(registry, "provider", [source], build, "Structured output provider")
