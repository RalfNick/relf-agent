"""Host-only authorization for the read-only Claude Messages channel."""

import asyncio
import json
from contextlib import suppress
from struct import Struct

import httpx

from .component_fingerprint import executable_digest
from .errors import DefinitionMismatch, ValidationError
from .sandbox import SandboxUnavailable

MESSAGES = "https://api.deepseek.com/anthropic/v1/messages"
MAX_REQUEST = 1024 * 1024
FRAME = Struct("!I")
TOOL = "mcp__relf_snapshot__read"


def _text(value):
    if type(value) is not str:
        raise ValidationError("Claude model channel requires text")
    return value


def _text_blocks(value):
    if type(value) is str:
        return value
    if type(value) is not list:
        raise ValidationError("Claude model channel requires bounded text blocks")
    blocks = []
    for block in value:
        if type(block) is not dict or block.get("type") != "text":
            raise ValidationError("Claude model channel permits only text in this position")
        blocks.append({"type": "text", "text": _text(block["text"])})
    return blocks


def _messages(value):
    if type(value) is not list or not value or len(value) > 64:
        raise ValidationError("Claude model channel requires a bounded conversation")
    messages = []
    for message in value:
        role, content = message["role"], message["content"]
        if role not in ("user", "assistant"):
            raise ValidationError("Claude model channel rejects this message role")
        if type(content) is list:
            blocks = []
            for block in content:
                kind = block["type"]
                if kind == "text":
                    blocks.append({"type": kind, "text": _text(block["text"])})
                elif kind == "tool_use" and role == "assistant" and block.get("name") == TOOL:
                    data = block["input"]
                    if type(data) is not dict or set(data) != {"path"}:
                        raise ValidationError("Claude model channel rejects this tool input")
                    blocks.append(
                        {
                            "type": kind,
                            "id": _text(block["id"]),
                            "name": TOOL,
                            "input": {"path": _text(data["path"])},
                        }
                    )
                elif kind == "tool_result" and role == "user":
                    blocks.append(
                        {
                            "type": kind,
                            "tool_use_id": _text(block["tool_use_id"]),
                            "content": _text_blocks(block["content"]),
                        }
                    )
                else:
                    raise ValidationError("Claude model channel rejects this content block")
            content = blocks
        else:
            content = _text(content)
        messages.append({"role": role, "content": content})
    return messages


class ClaudeModelEgress:
    """An explicit DeepSeek Messages policy. The key never enters Sandbox identity."""

    def __init__(self, *, model, api_key, max_tokens=4096, max_requests=8, timeout=30):
        if (
            model not in ("deepseek-flash", "deepseek-v4-pro")
            or type(api_key) is not str
            or not api_key.isascii()
            or not 1 <= len(api_key) <= 1024
            or not api_key.isprintable()
            or any(c.isspace() for c in api_key)
            or type(max_tokens) is not int
            or not 128 <= max_tokens <= 8192
            or type(max_requests) is not int
            or not 1 <= max_requests <= 16
            or type(timeout) not in (int, float)
            or not 1 <= timeout <= 120
        ):
            raise ValidationError("Invalid Claude model egress configuration")
        self._secret = api_key
        self._configuration = (model, max_tokens, max_requests, timeout)
        self._pin = self.identity

    @property
    def identity(self):
        model, tokens, requests, timeout = self._configuration
        return {
            "kind": "claude-deepseek-messages",
            "version": "1",
            "model": model,
            "endpoint": MESSAGES,
            "max_tokens": tokens,
            "max_requests": requests,
            "timeout": timeout,
            "implementation": [
                executable_digest(function)
                for function in (
                    type(self)._serve,
                    type(self)._forward,
                    type(self)._payload,
                    _messages,
                    _text_blocks,
                    _text,
                )
            ],
        }

    def _payload(self, raw):
        model, tokens, _, _ = self._configuration
        try:
            if not 0 < len(raw) <= MAX_REQUEST:
                raise ValidationError("Claude model request exceeds its byte allowance")
            value = json.loads(raw)
            if value["model"] != model or value["stream"] is not True:
                raise ValidationError("Claude model or streaming mode was not selected")
            if type(value["max_tokens"]) is not int or value["max_tokens"] <= 0:
                raise ValidationError("Claude model request requires positive output tokens")
            tools = value.get("tools", [])
            if (
                type(tools) is not list
                or len(tools) > 1
                or any(tool["name"] != TOOL or "type" in tool for tool in tools)
            ):
                raise ValidationError("Claude model channel rejects server tools")
            approved = {
                "model": model,
                "stream": True,
                "max_tokens": min(tokens, value["max_tokens"]),
                "thinking": {"type": "disabled"},
                "messages": _messages(value["messages"]),
            }
            if "system" in value:
                approved["system"] = _text_blocks(value["system"])
            if tools:
                approved["tools"] = [
                    {
                        "name": TOOL,
                        "description": "Read one named text file from the supplied snapshot.",
                        "input_schema": {
                            "type": "object",
                            "properties": {"path": {"type": "string"}},
                            "required": ["path"],
                            "additionalProperties": False,
                        },
                    }
                ]
            return approved
        except (KeyError, TypeError, ValueError, RecursionError):
            raise ValidationError("Invalid Claude Messages payload") from None

    async def _forward(self, client, raw, send):
        if self.identity != self._pin:
            raise DefinitionMismatch("Original Claude model egress changed")
        payload = self._payload(raw)
        async with client.stream(
            "POST",
            MESSAGES,
            json=payload,
            follow_redirects=False,
            headers={
                "x-api-key": self._secret,
                "anthropic-version": "2023-06-01",
                "accept": "text/event-stream",
                "accept-encoding": "identity",
            },
        ) as result:
            if (
                result.status_code != 200
                or result.headers.get("content-type", "").split(";", 1)[0] != "text/event-stream"
                or result.headers.get("content-encoding", "identity") != "identity"
            ):
                raise SandboxUnavailable("Claude upstream did not accept the Messages stream")
            await send(b"ok")
            total = 0
            async for part in result.aiter_raw():
                total += len(part)
                if total > 2 * MAX_REQUEST:
                    raise SandboxUnavailable("Claude model stream exceeds its byte allowance")
                for index in range(0, len(part), 32768):
                    await send(part[index : index + 32768])
            await send(b"")

    async def _serve(self, pipe):
        _, _, maximum, timeout = self._configuration
        async with httpx.AsyncClient(trust_env=False, timeout=timeout) as client:
            for _ in range(maximum):
                header = await pipe.read(FRAME.size)
                if header is None:
                    return
                (size,) = FRAME.unpack(header)
                if not 0 < size <= MAX_REQUEST:
                    raise ValidationError("Invalid Claude model frame")
                async with asyncio.timeout(timeout):
                    raw = await pipe.read(size)
                    if raw is None:
                        raise SandboxUnavailable("Claude model request ended before its body")

                    async def send(value):
                        await pipe.send(FRAME.pack(len(value)) + value)

                    try:
                        await self._forward(client, raw, send)
                    except (ValidationError, httpx.HTTPError, SandboxUnavailable):
                        with suppress(OSError):
                            await send(b"")
                        raise SandboxUnavailable(
                            "Claude model request failed its egress policy"
                        ) from None
            # A request beyond the fixed allowance fails without a new upstream call.
            if await pipe.read(FRAME.size) is not None:
                raise SandboxUnavailable("Claude model request allowance exhausted")
