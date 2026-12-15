"""Exercise the two real approval APIs over the frozen order fixture."""

import json
from contextlib import aclosing
from dataclasses import asdict

from agents import RunConfig, Runner, RunState
from openai.types.responses import ResponseTextDeltaEvent

import relf_agent as r
from evals.agent_tool_comparison import openai_agent_tools, relf_agent_tools
from evals.agent_tool_comparison.fixture import (
    REFUSED,
    REJECTED_TOOL,
    SPECIALIST_INPUT,
    decode,
    encode,
    task,
)

FIXTURE = "delegation-gate"
STEPS = {
    "start": (None, None),
    "approve-expert": ("expert", True),
    "deny-expert": ("expert", False),
    "replay-expert": ("expert", True),
    "approve-write": ("write", True),
    "deny-write": ("write", False),
    "replay-write": ("write", True),
}


class ReviewRuleProvider(relf_agent_tools.RuleProvider):
    async def complete(self, messages, tools):
        # Present a refused delegation in the business oracle's result shape.
        messages = [
            {**row, "content": encode(REFUSED)}
            if row.get("role") == "tool"
            and row.get("tool_call_id") == "call_billing"
            and decode(row["content"]) == REJECTED_TOOL
            else row
            for row in messages
        ]
        return await super().complete(messages, tools)


def gate(name, arguments, approval_id):
    if name == "review_specialist":
        assert arguments == {"specialist": "billing", "arguments": SPECIALIST_INPUT}, arguments
        normalized = "expert"
    else:
        assert name in {"billing", "release_order"} and arguments == SPECIALIST_INPUT, (
            name,
            arguments,
        )
        normalized = "expert" if name == "billing" else "write"
    assert isinstance(approval_id, str) and approval_id
    return {"gate": normalized, "tool": name, "id": approval_id, "arguments": arguments}


def save_checkpoint(directory, phase, pending, contents):
    if phase not in {"start", "approve-expert"}:
        return
    # Never replace original checkpoints. Replays can only read them.
    with (directory / (pending["gate"] + ".json")).open("x") as output:
        output.write(contents)


async def relf(directory, phase):
    previous, approved = STEPS[phase]
    original, providers, tools, old_models = relf_agent_tools.definition(FIXTURE, directory)
    manager = r.StreamedModelProvider(
        ReviewRuleProvider("manager", FIXTURE, directory), chunk_chars=1
    )
    providers["manager"] = r.AgentToolModelProvider(manager)
    providers["specialist-approval"] = r.SpecialistApproval()
    team = original.to_dict()
    team["members"]["billing"] = r.SpecialistApproval.wrap(
        r.AgentSpec(**team["members"]["billing"])
    ).to_dict()
    engine = r.LocalEngine(
        r.SQLiteStore(directory / "runs.sqlite"),
        providers=providers,
        tools=r.ToolRegistry.combine(tools, r.SpecialistApproval.tools()),
        team_strategies={"agent-tools": r.AgentToolTeam()},
        stream_updates=r.StreamUpdatePolicy(),
    )
    try:
        async with r.Runtime(engine, owned=True) as host:
            receipt, after = None, None
            if previous is None:
                root = await host.create_agent(r.TeamSpec.from_dict(team)).submit(
                    task(FIXTURE), command_id="order"
                )
            else:
                checkpoint = json.loads((directory / (previous + ".json")).read_text())
                root = await host.aattach(r.RunRef.from_dict(checkpoint["root"]))
                approval = checkpoint["approval"]
                owner = await host.aattach(r.RunRef.from_dict(approval["ref"]))
                receipt = await owner.approve(
                    approval["action_id"],
                    approval["digest"],
                    command_id="decide-" + previous,
                    approved=approved,
                )
                cursor = checkpoint["cursor"]
                if phase == "replay-expert":
                    advanced = json.loads((directory / "write.json").read_text())
                    cursor = advanced["cursor"]
                after = r.RunTreeCursor.from_dict(cursor)
            progress = {}
            async with aclosing(
                root.stream_tree_updates(after=after, stop_on_control=True)
            ) as view:
                async for item in view:
                    if item.event.kind == "model_delta":
                        key = item.path[-1]
                        progress[key] = progress.get(key, "") + item.event.data["text"]
            snapshot = await root.status()
            found = None
            if view.control and view.control.controls:
                (approval,) = view.control.controls
                assert approval["kind"] == "approval"
                found = gate(approval["tool"], approval["arguments"], approval["action_id"])
                save_checkpoint(
                    directory,
                    phase,
                    found,
                    encode(
                        {
                            "root": root.ref.to_dict(),
                            "approval": approval,
                            "cursor": view.cursor.to_dict(),
                        }
                    ),
                )
            return {
                "state": "waiting_approval" if found else snapshot.state,
                "result": decode(snapshot.result),
                "error": snapshot.error,
                "pending": found,
                "progress": list(progress.values()),
                "receipt": asdict(receipt) if receipt is not None else None,
            }
    finally:
        for provider in (*old_models.values(), manager):
            await provider.aclose()


async def openai(directory, phase):
    previous, approved = STEPS[phase]
    progress = []
    config = RunConfig(tracing_disabled=True)
    agent = openai_agent_tools.make_team(FIXTURE, directory, progress, config)
    if previous is None:
        request = encode(task(FIXTURE))
    else:
        request = await RunState.from_string(agent, (directory / (previous + ".json")).read_text())
        (original,) = request.get_interruptions()
        assert original.raw_item.name == ("billing" if previous == "expert" else "release_order")
        if approved:
            request.approve(original)
        else:
            answer = REFUSED if previous == "expert" else REJECTED_TOOL
            request.reject(original, rejection_message=encode(answer))
    stream = Runner.run_streamed(agent, request, run_config=config)
    async for event in stream.stream_events():
        if event.type == "raw_response_event" and isinstance(event.data, ResponseTextDeltaEvent):
            progress.append(event.data.delta)
    found = None
    if stream.interruptions:
        (approval,) = stream.interruptions
        raw = approval.raw_item
        found = gate(raw.name, decode(raw.arguments), raw.call_id)
        save_checkpoint(directory, phase, found, stream.to_state().to_string())
    return {
        "state": "waiting_approval" if found else "succeeded",
        "result": None if found else decode(stream.final_output),
        "pending": found,
        "progress": progress,
    }
