import asyncio

from relf_agent.types import ModelResponse, ToolCall


async def wait_for_completed_turn(session, run, *, wait_timeout):
    # The terminal snapshot can precede hosted drive exit. Both observations
    # must fit the original deadline before the next Turn can start.
    async with asyncio.timeout(wait_timeout):
        completed = await run.wait(wait_timeout=wait_timeout, terminal_only=True)
        assert completed.snapshot.state == "succeeded", completed
        while (await session.status()).busy:  # noqa: ASYNC110 -- no Session idle event
            await asyncio.sleep(0.01)
        return completed


class ScriptedProvider:
    identity = {"kind": "scripted-test", "version": "1"}

    def __init__(self, responses):
        self.responses = iter(responses)
        self.calls = 0
        self.messages = []

    async def complete(self, messages, tools):
        self.calls += 1
        self.messages.append(messages)
        return next(self.responses)


def tool_response(name="change", arguments=None):
    return ModelResponse(tool_calls=(ToolCall(name, arguments or {"value": 1}),))
