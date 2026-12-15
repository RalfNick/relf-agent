"""Run actual Agent.as_tool, nested streamed callbacks and serialized RunState."""

import json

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
)
from openai.types.responses import Response, ResponseCompletedEvent, ResponseTextDeltaEvent
from pydantic import BaseModel, ConfigDict

from evals.handoff_comparison.openai_team import call, message, model_items, user_payload

from .fixture import (
    CATALOG,
    PROGRESS,
    REJECTED_TOOL,
    calls_or_answer,
    decode,
    encode,
    release,
    specialist,
    task,
)


class OrderInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    order: str


class RuleModel(Model):
    def __init__(self, member, case, directory):
        self.member, self.case, self.directory = member, case, directory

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
        outputs = {
            item["call_id"]: decode(item["output"])
            for item in items
            if item.get("type") == "function_call_output"
        }
        if self.member == "manager":
            calls, result = calls_or_answer(
                self.directory,
                self.case,
                payload,
                {name.removeprefix("call_"): value for name, value in outputs.items()},
                [tool.name for tool in tools],
            )
            result_items = (
                [call(name, args) for name, args in calls] if calls else [message(result)]
            )
        else:
            result = specialist(self.directory, self.member, payload, items, list(outputs.values()))
            result_items = [call("release_order", payload)] if result is None else [message(result)]
        if result_items[0].type == "function_call":
            progress = message(None).model_copy(update={"id": "msg_progress_" + self.member})
            progress.content[0].text = PROGRESS[self.member]
            result_items.insert(0, progress)
        return ModelResponse(output=result_items, usage=Usage(), response_id=None)

    async def stream_response(self, *args, **kwargs):
        original = await self.get_response(*args, **kwargs)
        yield ResponseTextDeltaEvent(
            type="response.output_text.delta",
            delta=original.output[0].content[0].text,
            item_id=original.output[0].id,
            output_index=0,
            content_index=0,
            logprobs=[],
            sequence_number=1,
        )
        response = Response(
            id="resp_fixture",
            model="fixture",
            created_at=0,
            object="response",
            status="completed",
            output=original.output,
            parallel_tool_calls=True,
            tool_choice="auto",
            tools=[],
        )
        yield ResponseCompletedEvent(
            type="response.completed", response=response, sequence_number=2
        )


def make_team(case, directory, progress, config):
    @function_tool(name_override="release_order", needs_approval=True)
    async def release_order(order: str) -> str:
        return encode(release(directory, order))

    def on_stream(event):
        item = event["event"]
        if item.type == "raw_response_event" and isinstance(item.data, ResponseTextDeltaEvent):
            progress.append(item.data.delta)

    def query_only(options):
        return encode(options["params"])

    def specialist_tool(name):
        agent = Agent(
            name,
            instructions=CATALOG[name],
            model=RuleModel(name, case, directory),
            tools=[release_order] if name == "billing" else [],
        )
        return agent.as_tool(
            name,
            CATALOG[name],
            parameters=OrderInput,
            input_builder=query_only,
            on_stream=on_stream,
            run_config=config,
            failure_error_function=None,
            needs_approval=(case == "delegation-gate" and name == "billing"),
        )

    return Agent(
        "manager",
        instructions="Check stock and release the order if approved.",
        model=RuleModel("manager", case, directory),
        tools=[specialist_tool(name) for name in CATALOG],
    )


async def run(case, directory, phase):
    progress = []
    config = RunConfig(tracing_disabled=True)
    agent = make_team(case, directory, progress, config)
    checkpoint = directory / "checkpoint.json"
    original = None
    if phase == "start":
        initial = encode(task(case))
    else:
        initial = await RunState.from_string(agent, checkpoint.read_text())
        (original,) = initial.get_interruptions()
        if case in {"approve", "delegation-gate"}:
            initial.approve(original)
        else:
            initial.reject(original, rejection_message=encode(REJECTED_TOOL))
    try:
        result = Runner.run_streamed(agent, initial, run_config=config)
        async for event in result.stream_events():
            if event.type == "raw_response_event" and isinstance(
                event.data, ResponseTextDeltaEvent
            ):
                progress.append(event.data.delta)
    except ModelBehaviorError as exc:
        return {"state": "failed", "result": None, "progress": progress, "error": str(exc)}
    if result.interruptions:
        (approval,) = result.interruptions
        if phase == "start":
            checkpoint.write_text(result.to_state().to_string())
        return {
            "state": "waiting_approval",
            "result": None,
            "progress": progress,
            "approval": approval.raw_item.call_id,
            "approval_name": approval.raw_item.name,
        }
    return {
        "state": "succeeded",
        "result": json.loads(result.final_output),
        "progress": progress,
        "approval": None if original is None else original.raw_item.call_id,
    }
