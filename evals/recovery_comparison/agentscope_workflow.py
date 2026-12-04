"""AgentScope native approval events with an explicit fixture-owned checkpoint."""

import asyncio
import json
import os

from agentscope.agent import Agent, InjectionConfig, ReActConfig
from agentscope.credential import OpenAICredential
from agentscope.event import ConfirmResult, RequireUserConfirmEvent, UserConfirmResultEvent
from agentscope.formatter import OpenAIChatFormatter
from agentscope.message import TextBlock, ToolCallBlock, UserMsg
from agentscope.model import ChatModelBase, ChatResponse, OpenAIChatModel
from agentscope.permission import PermissionBehavior, PermissionDecision
from agentscope.state import AgentState
from agentscope.tool import ToolBase, ToolChunk, Toolkit

from .fixture import OPERATION, ApprovalMismatch, digest, encode


class OfflineModel(ChatModelBase):
    def __init__(self):
        super().__init__(
            credential=OpenAICredential(api_key="offline-fixture"),
            model="offline-release",
            parameters=OpenAIChatModel.Parameters(),
            stream=False,
            max_retries=0,
        )
        self.formatter = OpenAIChatFormatter()

    async def _call_api(self, model_name, messages, tools=None, tool_choice=None, **kwargs):
        results = [
            block
            for message in messages
            for block in message.get_content_blocks("tool_result")
            if block.name == "release"
        ]
        if not results:
            [task] = [message for message in messages if message.role == "user"]
            parameters = encode(json.loads(task.get_text_content()))
            block = ToolCallBlock(id="release-call", name="release", input=parameters)
        else:
            [result] = results
            if result.state == "success":
                [text] = result.output
                receipt = json.loads(text.text)
                block = TextBlock(text=encode({"state": "succeeded", "result": receipt}))
            elif result.state == "denied":
                block = TextBlock(text=encode({"state": "rejected", "result": None}))
            else:
                raise AssertionError(f"Unexpected tool result state {result.state}")
        return ChatResponse(content=[block], is_last=True)


class ReleaseOrder(ToolBase):
    name = "release"
    description = "Release the synthetic order"
    input_schema = {
        "type": "object",
        "properties": {key: {"type": "string"} for key in OPERATION},
        "required": list(OPERATION),
        "additionalProperties": False,
    }
    is_read_only = False
    is_concurrency_safe = False

    def __init__(self, ledger, *, probe_receipt, crash):
        super().__init__()
        self.ledger, self.probe_receipt, self.crash = ledger, probe_receipt, crash

    async def check_permissions(self, tool_input, context):
        return PermissionDecision(
            behavior=PermissionBehavior.ASK,
            decision_reason="order_release",
            message="Confirm the order release",
        )

    async def call(self, **operation):
        receipt = self.ledger.lookup(operation) if self.probe_receipt else None
        if receipt is None:
            receipt = self.ledger.write(operation, crash=self.crash)
        return ToolChunk(content=[TextBlock(text=encode(receipt))], state="success")


def save_new(path, record):
    with path.open("x", encoding="utf-8") as stream:
        stream.write(encode(record) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def read(path):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


async def park(agent, pending_path):
    events = [
        event
        async for event in agent.reply_stream(UserMsg(name="operator", content=encode(OPERATION)))
        if isinstance(event, RequireUserConfirmEvent)
    ]
    [event] = events
    [call] = event.tool_calls
    operation = json.loads(call.input)
    assert operation == OPERATION
    opening = {
        "ref": event.reply_id,
        "state": "waiting_approval",
        "result": None,
        "approval": {"action_id": call.id, "digest": digest(operation)},
    }
    save_new(
        pending_path,
        {
            "view": opening,
            "agent": agent.state.model_dump(mode="json"),
            "challenge": event.model_dump(mode="json"),
        },
    )
    return opening


def step(directory, ledger, phase, reference, command, *, crash, probe_receipt):
    pending_path = directory / "pending.json"
    pending = read(pending_path)
    recorded = directory / "decision.json"
    decision = read(recorded)
    finished = directory / "terminal.json"
    final = read(finished)
    if phase != "prepare":
        opening = pending["view"]
        if opening["ref"] != reference:
            raise ValueError("Unknown fixture approval")
        if phase == "observe":
            if final is not None:
                return final
            return (
                opening
                if decision is None
                else {"ref": reference, "state": "running", "result": None}
            )
        if any(command[key] != expected for key, expected in opening["approval"].items()) or (
            decision is not None and decision != command
        ):
            raise ApprovalMismatch
        if final is not None:
            return final
        if decision is None:
            save_new(recorded, command)
    agent = Agent(
        name="order-desk",
        system_prompt="Release only the provided synthetic order after confirmation.",
        model=OfflineModel(),
        toolkit=Toolkit(tools=[ReleaseOrder(ledger, probe_receipt=probe_receipt, crash=crash)]),
        state=None if pending is None else AgentState.model_validate(pending["agent"]),
        react_config=ReActConfig(max_iters=3),
        injection_config=InjectionConfig(inject_runtime_state=False),
    )
    if phase == "prepare":
        return asyncio.run(park(agent, pending_path))
    challenge = RequireUserConfirmEvent.model_validate(pending["challenge"])
    [call] = challenge.tool_calls
    response = UserConfirmResultEvent(
        reply_id=challenge.reply_id,
        confirm_results=[ConfirmResult(confirmed=command["approved"], tool_call=call)],
    )
    result = asyncio.run(agent.reply(response))
    final = {
        "ref": reference,
        **json.loads(result.get_text_content()),
        "approval_receipt": command,
    }
    save_new(finished, final)
    return final
