import asyncio
import json

import httpx
import pytest

from relf_agent.errors import ValidationError
from relf_agent.sandbox import SandboxUnavailable


def _request(**overrides):
    return json.dumps(
        {
            "model": "deepseek-flash",
            "stream": True,
            "max_tokens": 10000,
            "system": "Read the snapshot",
            "messages": [{"role": "user", "content": "Read notes.txt"}],
            "tools": [{"name": "mcp__relf_snapshot__read", "input_schema": {"type": "object"}}],
            "metadata": {"user_id": "sandbox-process-only"},
            **overrides,
        }
    ).encode()


def test_model_egress_pins_destination_auth_model_and_payload():
    from relf_agent.claude_model_egress import ClaudeModelEgress

    async def scenario():
        policy = ClaudeModelEgress(model="deepseek-flash", api_key="fixture-only", max_tokens=512)
        sent = []

        def upstream(request):
            sent.append(request)
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=httpx.ByteStream(b"data: {}\n\n"),
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            chunks = []

            async def send(chunk):
                chunks.append(chunk)

            await policy._forward(client, _request(), send)
            assert chunks == [b"ok", b"data: {}\n\n", b""]
        (request,) = sent
        assert str(request.url) == "https://api.deepseek.com/anthropic/v1/messages"
        assert request.headers["x-api-key"] == "fixture-only"
        forwarded = json.loads(request.content)
        assert forwarded["max_tokens"] == 512
        assert forwarded["thinking"] == {"type": "disabled"}
        assert "metadata" not in forwarded
        assert "fixture-only" not in json.dumps(policy.identity)

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "changes",
    [
        {"model": "another-model"},
        {"stream": False},
        {"tools": [{"name": "deepseek_read_url", "type": "deepseek_read_url"}]},
        {"tools": [{"name": "mcp__relf_snapshot__read", "type": "web_search"}]},
        {"messages": [{"role": "user", "content": [{"type": "image", "source": {"type": "url"}}]}]},
        {"messages": [{"role": "assistant", "content": [{"type": "tool_use", "name": "bash"}]}]},
        {
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "original",
                            "content": [
                                {"type": "document", "source": {"type": "url"}},
                            ],
                        },
                    ],
                }
            ]
        },
    ],
)
def test_model_egress_rejects_unselected_model_and_server_features(changes):
    from relf_agent.claude_model_egress import ClaudeModelEgress

    policy = ClaudeModelEgress(model="deepseek-flash", api_key="fixture-only")
    with pytest.raises(ValidationError):
        policy._payload(_request(**changes))


def test_model_egress_never_follows_provider_redirects():
    from relf_agent.claude_model_egress import ClaudeModelEgress

    async def scenario():
        policy = ClaudeModelEgress(model="deepseek-flash", api_key="fixture-only")
        calls = []

        def upstream(request):
            calls.append(request.url.host)
            return httpx.Response(307, headers={"location": "https://unexpected.example/target"})

        async def send(value):
            pytest.fail("A redirect must not be published as model output")

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(upstream), follow_redirects=True
        ) as client:
            with pytest.raises(SandboxUnavailable):
                await policy._forward(client, _request(), send)
        assert calls == ["api.deepseek.com"]

    asyncio.run(scenario())
