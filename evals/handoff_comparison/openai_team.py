"""Exercise actual Agents SDK handoff tools, input filtering and RunState."""

import json
from typing import Annotated

from agents import (
    Agent,
    Model,
    ModelBehaviorError,
    ModelResponse,
    RunConfig,
    Runner,
    RunState,
    Usage,
    function_tool,
    handoff,
)
from openai.types.responses import (
    ResponseFunctionToolCall,
    ResponseOutputMessage,
    ResponseOutputText,
)
from pydantic import BaseModel, ConfigDict, Field

from .fixture import REJECTION_MESSAGE, billing, encode, route, settle, task_for


class HandoffPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    case: Annotated[str, Field(min_length=1)]


def model_items(value):
    return [{"role": "user", "content": value}] if isinstance(value, str) else value


def user_payload(items):
    users = [item["content"] for item in items if item.get("role") == "user"]
    assert len(users) == 1
    content = users[0]
    if isinstance(content, list):
        (part,) = content
        content = part["text"]
    return json.loads(content)


def decode_tool_output(value):
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def call(name, arguments):
    return ResponseFunctionToolCall(
        id="fc_" + name,
        call_id="call_" + name,
        name=name,
        arguments=encode(arguments),
        type="function_call",
        status="completed",
    )


def message(result):
    part = ResponseOutputText(text=encode(result), annotations=[], type="output_text")
    return ResponseOutputMessage(
        id="msg_result", type="message", status="completed", role="assistant", content=[part]
    )


class FixtureModel(Model):
    def __init__(self, member, directory):
        self.member, self.directory = member, directory

    async def get_response(
        self,
        system_instructions,
        input,
        model_settings,
        tools,
        output_schema,
        handoffs,
        tracing,
        **options,
    ):
        items = model_items(input)
        payload = user_payload(items)
        if self.member == "intake":
            offered = [item.agent_name for item in handoffs]
            decision = route(self.directory, payload, offered)
            item = (
                call("transfer_to_" + decision["target"], decision["input"])
                if decision["kind"] == "handoff"
                else message(decision["result"])
            )
        else:
            tool_outputs = [
                decode_tool_output(item["output"])
                for item in items
                if item.get("type") == "function_call_output"
            ]
            result = billing(self.directory, {"payload": payload, "wire": items}, tool_outputs)
            item = call("settle", payload) if result is None else message(result)
        return ModelResponse(output=[item], usage=Usage(), response_id=None)

    def stream_response(self, *args, **kwargs):
        raise AssertionError("The handoff comparison uses the non-streaming Runner")


def definition(directory):
    @function_tool(name_override="settle", needs_approval=True)
    async def settle_case(case: str) -> str:
        return encode(settle(directory, case))

    receiver = Agent(
        "billing",
        instructions="Settle a case",
        model=FixtureModel("billing", directory),
        tools=[settle_case],
    )

    def remember_payload(context, payload):
        context.context["handoff_payload"] = payload.model_dump()

    def payload_only(data):
        payload = data.run_context.context["handoff_payload"]
        return data.clone(
            input_history=({"role": "user", "content": encode(payload)},),
            pre_handoff_items=(),
            input_items=(),
        )

    return Agent(
        "intake",
        instructions="Route billing cases",
        model=FixtureModel("intake", directory),
        handoffs=[
            handoff(
                receiver,
                input_type=HandoffPayload,
                on_handoff=remember_payload,
                input_filter=payload_only,
            )
        ],
    )


async def run(case, directory, phase):
    agent = definition(directory)
    config = RunConfig(tracing_disabled=True, nest_handoff_history=False)
    checkpoint = directory / "checkpoint.json"
    try:
        if phase == "start":
            result = await Runner.run(agent, encode(task_for(case)), context={}, run_config=config)
            if result.interruptions:
                (interruption,) = result.interruptions
                checkpoint.write_text(result.to_state().to_string())
                return {"state": "waiting_approval", "approval": interruption.raw_item.call_id}
        else:
            state = await RunState.from_string(agent, checkpoint.read_text())
            (interruption,) = state.get_interruptions()
            if case == "approve":
                state.approve(interruption)
            else:
                state.reject(interruption, rejection_message=REJECTION_MESSAGE)
            result = await Runner.run(agent, state, run_config=config)
    except ModelBehaviorError as exc:
        return {"state": "failed", "result": None, "error": str(exc)}
    assert not result.interruptions, result
    response = {"state": "succeeded", "result": json.loads(result.final_output)}
    if phase != "start":
        response["approval"] = interruption.raw_item.call_id
    return response
