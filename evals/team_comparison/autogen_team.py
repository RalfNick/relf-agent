"""Run the same task through AutoGen AgentChat and its exported Team state."""

import ast
import json

from autogen_agentchat.agents import AssistantAgent
from autogen_agentchat.conditions import FunctionalTermination
from autogen_agentchat.teams import RoundRobinGroupChat, SelectorGroupChat
from autogen_core.models import ChatCompletionClient, CreateResult, RequestUsage

from .fixture import MEMBERS, TASKS, business_turn, choose, encode, record, terminal


def parse_conversation(messages):
    task, turns = None, []
    for source, content in messages:
        if source == "user":
            assert task is None
            task = json.loads(content)
        if source in MEMBERS:
            turns.append({"member": source, "result": json.loads(content)})
    assert task is not None
    return task, turns


class ModelClient(ChatCompletionClient):
    def __init__(self, member, directory):
        self.member = member
        self.directory = directory

    @property
    def model_info(self):
        return {
            "vision": False,
            "function_calling": False,
            "json_output": False,
            "structured_output": False,
            "family": "unknown",
        }

    @property
    def capabilities(self):
        return {"vision": False, "function_calling": False, "json_output": False}

    async def create(self, messages, **kwargs):
        if self.member == "chooser":
            candidates_block, history = messages[-1].content.split("\nHISTORY\n", 1)
            candidates = ast.literal_eval(candidates_block.removeprefix("CANDIDATES\n"))
            task, turns = parse_conversation(
                (source, content)
                for source, _, content in (line.partition(": ") for line in history.splitlines())
                if source
            )
            content = choose(task, turns)
            assert content in candidates
            record(
                self.directory, event="selection", candidates=candidates, member=content, seen=turns
            )
        else:
            task, turns = parse_conversation(
                (m.source, m.content) for m in messages if hasattr(m, "source")
            )
            content = encode(business_turn(self.directory, self.member, task, turns))
        return CreateResult(
            finish_reason="stop", content=content, usage=RequestUsage(0, 0), cached=False
        )

    async def create_stream(self, messages, **kwargs):
        yield await self.create(messages, **kwargs)

    async def close(self):
        pass

    def actual_usage(self):
        return RequestUsage(0, 0)

    def total_usage(self):
        return self.actual_usage()

    def count_tokens(self, messages, **kwargs):
        return 0

    def remaining_tokens(self, messages, **kwargs):
        return 10_000


def finished(messages):
    return any(m.source in MEMBERS and terminal(json.loads(m.content)) for m in messages)


async def run(mode, task_name, directory, phase):
    members = MEMBERS[:2] if mode == "round-robin" else MEMBERS
    clients = {member: ModelClient(member, directory) for member in members}
    agents = [
        AssistantAgent(member, client, description=f"Perform the {member} role")
        for member, client in clients.items()
    ]
    paused = phase == "start" and task_name == "revision"
    options = {
        "max_turns": 1 if paused else 6,
        "termination_condition": FunctionalTermination(finished),
    }
    if mode == "round-robin":
        team = RoundRobinGroupChat(agents, **options)
    else:
        team = SelectorGroupChat(
            agents,
            ModelClient("chooser", directory),
            selector_prompt="CANDIDATES\n{participants}\nHISTORY\n{history}",
            allow_repeated_speaker=False,
            max_selector_attempts=1,
            **options,
        )
    checkpoint = directory / "checkpoint.json"
    if phase == "resume":
        await team.load_state(json.loads(checkpoint.read_text()))
        task = None
    else:
        task = encode(TASKS[task_name])
    result = await team.run(task=task)
    last = json.loads(result.messages[-1].content)
    if paused:
        assert last["status"] == "draft", result
        checkpoint.write_text(encode(await team.save_state()))
        return {"state": "state_saved", "reason": result.stop_reason}
    assert terminal(last), result
    return {"state": "succeeded", "result": last}
