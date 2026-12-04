"""Claude adaptive thinking with original signed Messages continuation."""

from dataclasses import asdict

from .errors import ValidationError
from .model_continuation import ContinuedModelResponse, ModelContinuation
from .model_native import (
    AnthropicProvider,
    AnthropicStream,
    _anthropic_messages,
    _anthropic_response,
)
from .types import digest

_PROTOCOL = "anthropic-thinking-v1"
_EFFORT = {"low", "medium", "high", "xhigh", "max"}


def _visible_blocks(blocks):
    if type(blocks) is not list:
        raise ValueError("Expected native assistant blocks")
    visible = []
    for block in blocks:
        kind = block["type"]
        if kind == "thinking":
            if (
                block.keys() != {"type", "thinking", "signature"}
                or not isinstance(block["thinking"], str)
                or not isinstance(block["signature"], str)
                or not block["signature"].strip()
            ):
                raise ValueError("Incomplete signed thinking block")
        elif kind == "redacted_thinking":
            if (
                block.keys() != {"type", "data"}
                or not isinstance(block["data"], str)
                or not block["data"].strip()
            ):
                raise ValueError("Incomplete redacted thinking block")
        elif (
            kind == "text"
            and not (block.keys() - {"type", "text", "citations"})
            and block.get("citations") in (None, [])
        ):
            visible.append(block)
        elif kind == "tool_use" and block.keys() == {"type", "id", "name", "input"}:
            visible.append(block)
        else:
            raise ValueError("Unsupported Claude thinking content block")
    return visible


def _decision(result):
    return digest(
        {"output": result.output, "tool_calls": [asdict(call) for call in result.tool_calls]}
    )


def _assistant_turn(blocks, reason):
    return _anthropic_response({"role": "assistant", "content": blocks, "stop_reason": reason})


def _original_blocks(message, projected, identity):
    reason = "tool_use" if message.get("tool_calls") else "end_turn"
    if "model_continuation" not in message:
        if reason == "tool_use":
            raise ValueError("Historical Claude tool calls require original native blocks")
        return projected
    prior = ModelContinuation(**message["model_continuation"])
    if (
        prior.protocol != identity["protocol"]
        or prior.owner_digest != identity["owner_digest"]
        or prior.data.keys() != {"content"}
    ):
        raise ValueError("Continuation differs from its original Claude Provider")
    original = prior.data["content"]
    if prior.decision_digest != _decision(_assistant_turn(projected, reason)) or (
        prior.decision_digest != _decision(_assistant_turn(_visible_blocks(original), reason))
    ):
        raise ValueError("Original Claude continuation does not match the assistant decision")
    return original


class AnthropicThinkingProvider(AnthropicProvider):
    """Adaptive reasoning for clients that preserve complete native tool turns."""

    def __init__(self, model, *, reasoning_effort=None, **options):
        self.reasoning_effort = reasoning_effort
        super().__init__(model, **options)

    @property
    def identity(self):
        value = super().identity
        if self.temperature is not None or self.top_p is not None or self.stop is not None:
            raise ValidationError(
                "Claude adaptive thinking requires default sampling and stop behavior"
            )
        value["kind"] = "anthropic-thinking"
        value["thinking"] = {"type": "adaptive", "display": "omitted"}
        if self.reasoning_effort is not None:
            if not isinstance(self.reasoning_effort, str) or self.reasoning_effort not in _EFFORT:
                raise ValidationError("Invalid Claude reasoning effort")
            value["reasoning_effort"] = self.reasoning_effort
        return value

    @property
    def continuation_identity(self):
        return {"protocol": _PROTOCOL, "owner_digest": digest(self.identity)}

    def _messages(self, messages, config):
        identity = {"protocol": _PROTOCOL, "owner_digest": digest(config)}
        return _anthropic_messages(
            messages,
            continuation=lambda message, blocks: _original_blocks(message, blocks, identity),
        )

    def _body(self, messages, tools, config):
        url, body = super()._body(messages, tools, config)
        body["thinking"] = config["thinking"]
        if "reasoning_effort" in config:
            body.setdefault("output_config", {})["effort"] = config["reasoning_effort"]
        return url, body

    def _response(self, value):
        if value.get("stop_reason") == "stop_sequence":
            raise ValueError("Claude thinking response stopped before normal completion")
        original = value["content"]
        completed = super()._response({**value, "content": _visible_blocks(original)})
        continuation = ModelContinuation(
            **self.continuation_identity,
            decision_digest=_decision(completed),
            data={"content": original},
        )
        return ContinuedModelResponse(
            completed.output, completed.tool_calls, completed.usage, continuation=continuation
        )

    def _stream_state(self):
        return AnthropicStream(self._response, thinking=True)
