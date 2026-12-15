"""Native Messages and GenerateContent protocols with explicit capability limits."""

import copy
import json
import re

from .errors import ValidationError
from .model_http import HTTPModelProvider
from .model_protocol import (
    ModelCapabilities,
    ModelToolCallDelta,
    json_object,
    response,
    token_count,
)
from .structured_output import encode_output_schema, validate_structured_response
from .types import ToolCall, canonical


def _anthropic_usage(value):
    if value is None:
        return None
    inputs = token_count(value["input_tokens"])
    for key in ("cache_read_input_tokens", "cache_creation_input_tokens"):
        inputs += token_count(value.get(key, 0))
    return {"input_tokens": inputs, "output_tokens": token_count(value["output_tokens"])}


def _anthropic_response(value):
    if value.get("role") != "assistant" or value.get("stop_reason") not in {
        "end_turn",
        "tool_use",
        "stop_sequence",
    }:
        raise ValueError("Unsupported or incomplete message")
    blocks = value["content"]
    if not isinstance(blocks, list):
        raise ValueError("Invalid message content")
    text, calls = [], []
    for block in blocks:
        if block["type"] == "text" and isinstance(block.get("text"), str):
            text.append(block["text"])
        elif block["type"] == "tool_use" and isinstance(block.get("input"), dict):
            calls.append(ToolCall(block["name"], block["input"], block["id"]))
        else:
            raise ValueError("Unsupported native content block")
    if bool(calls) != (value["stop_reason"] == "tool_use"):
        raise ValueError("Tool completion does not match message")
    return response("".join(text) or None, calls, _anthropic_usage(value.get("usage")))


def _anthropic_messages(messages, *, continuation=None):
    system, native, ids, answered = [], [], set(), set()
    pending = set()
    for message in messages:
        role, content = message["role"], message.get("content")
        allowed = {"role", "content", "tool_calls", "tool_call_id"}
        if continuation is not None:
            allowed = {
                "assistant": {"role", "content", "tool_calls", "model_continuation"},
                "tool": {"role", "content", "tool_call_id"},
            }.get(role, {"role", "content"})
            if pending and role != "tool":
                raise ValueError("Incomplete tool result group")
        if set(message) - allowed:
            raise ValueError("Native protocol cannot preserve these message fields")
        if role == "system":
            system.append(content)
            continue
        if isinstance(content, list):
            blocks = [
                part
                if part["type"] == "text"
                else {
                    "type": "image",
                    "source": {
                        "type": "base64",
                        "media_type": part["mime_type"],
                        "data": part["data"],
                    },
                }
                for part in content
            ]
        else:
            blocks = [{"type": "text", "text": content}] if content else []
        if role == "assistant":
            calls = message.get("tool_calls", [])
            if not isinstance(calls, list):
                raise ValueError("Invalid tool history")
            for call in calls:
                identifier = call["id"]
                if (
                    not isinstance(identifier, str)
                    or not identifier
                    or identifier in ids
                    or call.get("type", "function") != "function"
                ):
                    raise ValueError("Invalid tool history identity")
                ids.add(identifier)
                function = call["function"]
                if not isinstance(function["name"], str) or not function["name"]:
                    raise ValueError("Invalid historical tool name")
                blocks.append(
                    {
                        "type": "tool_use",
                        "id": identifier,
                        "name": function["name"],
                        "input": json_object(function["arguments"]),
                    }
                )
            if continuation is not None:
                if native and native[-1]["role"] == "assistant":
                    raise ValueError("Consecutive assistant turns cannot preserve native blocks")
                pending = {call["id"] for call in calls}
                blocks = continuation(message, blocks)
        elif role == "tool":
            identifier = message.get("tool_call_id")
            if not isinstance(identifier, str) or identifier not in ids or identifier in answered:
                raise ValueError("Unknown or repeated tool result")
            answered.add(identifier)
            if continuation is not None:
                if identifier not in pending:
                    raise ValueError("Tool result is outside its original assistant turn")
                pending.remove(identifier)
            role, blocks = (
                "user",
                [{"type": "tool_result", "tool_use_id": identifier, "content": content}],
            )
        if not blocks:
            raise ValueError("Empty native message")
        if native and native[-1]["role"] == role:
            native[-1]["content"].extend(blocks)
        else:
            native.append({"role": role, "content": blocks})
    if pending:
        raise ValueError("Incomplete tool result group")
    return "\n\n".join(system), native


class AnthropicStream:
    def __init__(self, completed, *, thinking=False):
        self._completed = completed
        self.thinking = thinking
        self.tool_call_deltas = False
        self.started, self.done, self.reason = False, False, None
        self.blocks, self.open, self.usage = {}, set(), {}

    def feed(self, event, data):
        value = json_object(data)
        kind = value["type"]
        if event is not None and event != kind:
            raise ValueError("Mismatched SSE event")
        if kind == "ping":
            return []
        if self.done or kind == "error":
            raise ValueError("Native stream error or data after completion")
        if kind == "message_start":
            if self.started or value["message"]["role"] != "assistant":
                raise ValueError("Invalid message start")
            if self.thinking and value["message"].get("content", []) != []:
                raise ValueError("Invalid initial content for native thinking stream")
            self.started = True
            usage = value["message"].get("usage")
            if usage is not None:
                if not isinstance(usage, dict):
                    raise ValueError("Invalid stream usage")
                self.usage.update(usage)
            return []
        if not self.started:
            raise ValueError("Missing message start")
        if kind in {"content_block_start", "content_block_delta", "content_block_stop"}:
            index = value["index"]
            if type(index) is not int or not 0 <= index < 1000 or self.reason is not None:
                raise ValueError("Invalid native block index or order")
            if kind == "content_block_start":
                if index in self.blocks:
                    raise ValueError("Repeated content block")
                block = copy.deepcopy(value["content_block"])
                if self.thinking:
                    if (
                        self.open
                        or index != len(self.blocks)
                        or {"_partial", "_saw_delta"} & block.keys()
                    ):
                        raise ValueError("Invalid sequence for native thinking stream")
                if block["type"] not in {"text", "tool_use"} and not (
                    self.thinking and block["type"] in {"thinking", "redacted_thinking"}
                ):
                    raise ValueError("Unsupported native stream block")
                if block["type"] == "thinking" and not (
                    isinstance(block.get("thinking"), str)
                    and isinstance(block.get("signature"), str)
                ):
                    raise ValueError("Invalid initial thinking block")
                if block["type"] == "text" and not isinstance(block.get("text"), str):
                    raise ValueError("Invalid text block")
                if block["type"] == "tool_use" and not isinstance(block.get("input"), dict):
                    raise ValueError("Invalid tool block")
                block["_partial"] = ""
                block["_saw_delta"] = False
                self.blocks[index] = block
                self.open.add(index)
                if self.tool_call_deltas and block["type"] == "tool_use":
                    return [
                        ModelToolCallDelta(
                            index=index,
                            call_id=block["id"],
                            name=block["name"],
                            arguments=canonical(block["input"]) if block["input"] else "",
                        )
                    ]
                return [block["text"]] if block["type"] == "text" and block["text"] else []
            if index not in self.open:
                raise ValueError("Content block is not open")
            block = self.blocks[index]
            if kind == "content_block_stop":
                self.open.remove(index)
                if (
                    self.tool_call_deltas
                    and block["type"] == "tool_use"
                    and not block["_saw_delta"]
                    and not block["input"]
                ):
                    return [ModelToolCallDelta(index=index, arguments="{}")]
                return []
            delta = value["delta"]
            if (
                delta["type"] == "text_delta"
                and block["type"] == "text"
                and isinstance(delta.get("text"), str)
            ):
                block["text"] += delta["text"]
                return [delta["text"]] if delta["text"] else []
            if (
                delta["type"] == "input_json_delta"
                and block["type"] == "tool_use"
                and block["input"] == {}
                and isinstance(delta.get("partial_json"), str)
            ):
                block["_partial"] += delta["partial_json"]
                block["_saw_delta"] = True
                return (
                    [ModelToolCallDelta(index=index, arguments=delta["partial_json"])]
                    if self.tool_call_deltas and delta["partial_json"]
                    else []
                )
            if block["type"] == "thinking" and not block["signature"]:
                if delta["type"] == "thinking_delta" and isinstance(delta.get("thinking"), str):
                    block["thinking"] += delta["thinking"]
                    return []
                if (
                    delta["type"] == "signature_delta"
                    and isinstance(delta.get("signature"), str)
                    and delta["signature"].strip()
                ):
                    block["signature"] = delta["signature"]
                    return []
            raise ValueError("Unsupported native block delta")
        if kind == "message_delta":
            if self.open:
                raise ValueError("Message ended with open content")
            if value["delta"].get("stop_reason") is not None:
                if self.reason is not None and self.reason != value["delta"]["stop_reason"]:
                    raise ValueError("Changed stop reason")
                self.reason = value["delta"]["stop_reason"]
            if value.get("usage") is not None:
                if not isinstance(value["usage"], dict):
                    raise ValueError("Invalid stream usage")
                self.usage.update(value["usage"])
            return []
        if kind == "message_stop" and not self.open and self.reason is not None:
            self.done = True
            return []
        raise ValueError("Unsupported native stream event")

    def finish(self):
        if not self.done:
            raise ValueError("Native stream did not complete")
        blocks = []
        for _, original in sorted(self.blocks.items()):
            block = copy.deepcopy(original)
            partial = block.pop("_partial")
            saw_delta = block.pop("_saw_delta")
            if block["type"] == "tool_use" and saw_delta:
                block["input"] = json_object(partial)
            blocks.append(block)
        return self._completed(
            {
                "role": "assistant",
                "content": blocks,
                "stop_reason": self.reason,
                "usage": self.usage or None,
            }
        )


class AnthropicProvider(HTTPModelProvider):
    supported = ModelCapabilities(images=True)
    max_temperature = 1
    allow_seed = False

    def __init__(
        self,
        model,
        *,
        api_key=None,
        base_url="https://api.anthropic.com/v1",
        api_version="2023-06-01",
        max_output_tokens=1024,
        timeout=60,
        client=None,
        temperature=None,
        top_p=None,
        stop=None,
        stream=False,
        capabilities=None,
        output_schema=None,
    ):
        self.api_version = api_version
        self._output_schema = (
            None
            if output_schema is None
            else encode_output_schema(output_schema, closed_objects=True)
        )
        self._configure(
            model,
            api_key,
            "ANTHROPIC_API_KEY",
            base_url,
            max_output_tokens,
            timeout,
            client,
            temperature,
            top_p,
            stop,
            None,
            stream,
            capabilities,
        )

    @property
    def identity(self):
        value = self._configuration("anthropic-messages")
        if (
            not isinstance(self.api_version, str)
            or re.fullmatch(r"\d{4}-\d{2}-\d{2}", self.api_version) is None
        ):
            raise ValidationError("Invalid Anthropic API version")
        value["api_version"] = self.api_version
        if self._output_schema is not None:
            value["output_schema"] = json.loads(self._output_schema)
        return value

    def _headers(self, key):
        return {"x-api-key": key, "anthropic-version": self.api_version}

    def _messages(self, messages, config):
        return _anthropic_messages(messages)

    def _body(self, messages, tools, config):
        system, messages = self._messages(messages, config)
        options = copy.deepcopy(config.get("generation", {}))
        if "stop" in options:
            options["stop_sequences"] = options.pop("stop")
        body = {
            "model": config["model"],
            "max_tokens": config["max_output_tokens"],
            "messages": messages,
            **options,
        }
        if system:
            body["system"] = system
        if "output_schema" in config:
            body["output_config"] = {
                "format": {"type": "json_schema", "schema": config["output_schema"]}
            }
        if tools:
            body["tools"] = [
                {
                    "name": item["function"]["name"],
                    "description": item["function"].get("description", ""),
                    "input_schema": item["function"]["parameters"],
                }
                for item in tools
            ]
        return config["base_url"] + "/messages", body

    def _stream_body(self, url, body):
        return url, {**body, "stream": True}

    def _parse(self, text):
        return self._response(json_object(text))

    def _response(self, value):
        return validate_structured_response(_anthropic_response(value), self._output_schema)

    def _stream_state(self):
        return AnthropicStream(self._response)


def _gemini_usage(value):
    if value is None:
        return None
    return {
        "input_tokens": token_count(value["promptTokenCount"]),
        "output_tokens": token_count(value["candidatesTokenCount"])
        + token_count(value.get("thoughtsTokenCount", 0)),
    }


def _gemini_candidate(value, *, streaming=False):
    if value.get("promptFeedback", {}).get("blockReason"):
        raise ValueError("Blocked model response")
    candidates = value["candidates"]
    if not isinstance(candidates, list) or len(candidates) != 1:
        raise ValueError("Expected one model candidate")
    candidate = candidates[0]
    content = candidate.get("content")
    reason = candidate.get("finishReason")
    if streaming and content is None and reason == "STOP":
        return [], reason
    if content.get("role", "model") != "model" or not isinstance(content["parts"], list):
        raise ValueError("Unsupported native content")
    text = []
    for part in content["parts"]:
        if set(part) - {"text", "thought", "thoughtSignature"} or not isinstance(
            part.get("text"), str
        ):
            raise ValueError("This Gemini adapter supports text responses only")
        if type(part.get("thought", False)) is not bool:
            raise ValueError("Invalid thought marker")
        if not part.get("thought"):
            text.append(part["text"])
    return text, reason


class GeminiStream:
    def __init__(self, completed):
        self._completed = completed
        self.text, self.usage, self.reason = [], None, None

    def feed(self, event, data):
        value = json_object(data)
        if "error" in value or event == "error":
            raise ValueError("Upstream stream error")
        if value.get("usageMetadata") is not None:
            self.usage = _gemini_usage(value["usageMetadata"])
        if "candidates" not in value and value.get("usageMetadata") is not None:
            return []
        if self.reason is not None:
            raise ValueError("Content after final candidate")
        text, reason = _gemini_candidate(value, streaming=True)
        self.text.extend(text)
        self.reason = reason
        return [item for item in text if item]

    def finish(self):
        if self.reason != "STOP":
            raise ValueError("Native stream did not finish successfully")
        return self._completed("".join(self.text), self.usage)


def _gemini_user_parts(content):
    if isinstance(content, list):
        return [
            {"text": part["text"]}
            if part["type"] == "text"
            else {"inlineData": {"mimeType": part["mime_type"], "data": part["data"]}}
            for part in content
        ]
    return [{"text": content}]


class GeminiProvider(HTTPModelProvider):
    supported = ModelCapabilities(tools=False, images=True)

    def __init__(
        self,
        model,
        *,
        api_key=None,
        base_url="https://generativelanguage.googleapis.com/v1beta",
        max_output_tokens=1024,
        timeout=60,
        client=None,
        temperature=None,
        top_p=None,
        stop=None,
        seed=None,
        stream=False,
        capabilities=None,
        output_schema=None,
    ):
        self._output_schema = None if output_schema is None else encode_output_schema(output_schema)
        self._configure(
            model,
            api_key,
            "GEMINI_API_KEY",
            base_url,
            max_output_tokens,
            timeout,
            client,
            temperature,
            top_p,
            stop,
            seed,
            stream,
            capabilities,
        )

    @property
    def identity(self):
        value = self._configuration("gemini-generate-content-text")
        if re.fullmatch(r"[A-Za-z0-9_.-]+", self.model) is None:
            raise ValidationError("Use a Gemini Developer API model name without a path")
        if self._output_schema is not None:
            value["output_schema"] = json.loads(self._output_schema)
        return value

    def _headers(self, key):
        return {"x-goog-api-key": key}

    def _body(self, messages, tools, config):
        system, native = [], []
        for item in messages:
            if set(item) - {"role", "content"}:
                raise ValueError("Native text protocol cannot preserve these message fields")
            if item["role"] == "system":
                system.append(item["content"])
            else:
                role = "model" if item["role"] == "assistant" else "user"
                parts = _gemini_user_parts(item["content"])
                if native and native[-1]["role"] == role:
                    native[-1]["parts"].extend(parts)
                else:
                    native.append({"role": role, "parts": parts})
        body = {
            "contents": native,
            "generationConfig": self._generation_config(config),
        }
        if system:
            body["systemInstruction"] = {"parts": [{"text": "\n\n".join(system)}]}
        return config["base_url"] + "/models/" + config["model"] + ":generateContent", body

    @staticmethod
    def _generation_config(config):
        names = {
            "temperature": "temperature",
            "top_p": "topP",
            "stop": "stopSequences",
            "seed": "seed",
        }
        options = {"maxOutputTokens": config["max_output_tokens"]}
        options.update({names[key]: value for key, value in config.get("generation", {}).items()})
        if "output_schema" in config:
            options.update(
                responseMimeType="application/json", responseJsonSchema=config["output_schema"]
            )
        return options

    def _stream_body(self, url, body):
        return url.removesuffix(":generateContent") + ":streamGenerateContent?alt=sse", body

    def _parse(self, text):
        value = json_object(text)
        parts, reason = _gemini_candidate(value)
        if reason != "STOP":
            raise ValueError("Incomplete or refused model response")
        return self._completed_text("".join(parts), _gemini_usage(value.get("usageMetadata")))

    def _completed_text(self, output, usage):
        return validate_structured_response(response(output, [], usage), self._output_schema)

    def _stream_state(self):
        return GeminiStream(self._completed_text)
