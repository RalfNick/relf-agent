"""Managed planning and execution for the Web App's multi-Agent sessions."""

import asyncio
import json

from relf_agent import (
    AgentSpec,
    DAGNode,
    DAGProposal,
    DynamicWorkflowSpec,
    InputMap,
    Literal,
    ModelResponse,
    ModelStreamEvent,
    OpenAIResponsesProvider,
    OpenAIResponsesReasoningProvider,
    StreamedModelProvider,
    ValueRef,
)
from relf_agent.errors import ValidationError

ASSIGNMENTS = {
    "type": "object",
    "properties": {
        "analyst": {"type": "string"},
        "reviewer": {"type": "string"},
        "writer": {"type": "string"},
    },
    "required": ["analyst", "reviewer", "writer"],
    "additionalProperties": False,
}

PLAN_EVENTS = {
    "planning_request_saved",
    "child_submitted",
    "children_observed",
    "children_waiting",
    "plan_revision_adopted",
    "dag_node_dispatched",
    "dag_nodes_completed",
    "plan_verified",
}


class TeamPlanner:
    identity = {"kind": "relf-web-team-planner", "version": "1"}
    agent = AgentSpec(
        "web-team-planner",
        "Return JSON assigning three short, concrete tasks in the user's language. "
        "The analyst develops a solution. The reviewer independently checks constraints, "
        "risks and acceptance criteria. The writer uses both findings to deliver the "
        "requested result. Use exactly the keys analyst, reviewer and writer. "
        "Each value must be a non-empty assignment of at most 280 characters.",
        provider="web-team-planner",
        output_schema=ASSIGNMENTS,
        max_decisions=1,
    )

    async def plan(self, request, caller):
        snapshot = await caller.call("assignments", "@planner", {"task": request.task})
        if snapshot.state not in {"succeeded", "failed", "cancelled"}:
            return None
        if snapshot.state != "succeeded":
            raise ValidationError("The Web App's planner Agent did not succeed")
        assignments = {role: text.strip() for role, text in snapshot.result.items()}
        if any(not assignment or len(assignment) > 280 for assignment in assignments.values()):
            raise ValidationError("Planner assignments must have 1 to 280 characters")

        nodes = []
        for role in ("analyst", "reviewer", "writer"):
            fields = {
                "task": ValueRef(),
                "assignment": Literal(assignments[role]),
            }
            dependencies = ()
            if role == "writer":
                dependencies = ("analyst", "reviewer")
                fields.update({name: ValueRef(name) for name in dependencies})
            nodes.append(DAGNode(role, role, depends_on=dependencies, input=InputMap(fields)))
        return DAGProposal(nodes, output=ValueRef("writer"))


def team_definition():
    instructions = {
        "analyst": "Develop the requested solution. Provide up to six brief findings. ",
        "reviewer": "Independently review constraints, risks and acceptance criteria in up to six points. ",
        "writer": (
            "Use the analyst and reviewer outputs to satisfy the original task. "
            "Deliver the final answer directly in the requested format and language. "
        ),
    }
    return DynamicWorkflowSpec(
        "relf-web-team",
        {
            name: AgentSpec(
                name,
                instruction + "Use the JSON input and follow the assignment.",
                provider="web-team",
                max_decisions=1,
            )
            for name, instruction in instructions.items()
        },
        planner="web-team",
        plan_mode="dag",
        max_steps=4,
        max_revisions=1,
        max_concurrency=2,
        max_depth=2,
        child_budget=2,
    )


class DemoTeamModel:
    def __init__(self, planning=False):
        self.planning = planning

    @property
    def identity(self):
        return {"kind": "relf-web-team-demo", "version": "1", "planning": self.planning}

    async def complete(self, messages, tools):
        raise AssertionError("The Web App uses the streaming provider port")

    async def stream(self, messages, tools):
        task = json.loads(messages[1]["content"])
        if self.planning:
            subject = task["task"][:32]
            result = {
                "analyst": f"为「{subject}」制定可执行方案。",
                "reviewer": f"独立检查「{subject}」的约束、风险和验收条件。",
                "writer": "合并分析与复核结论，给出最终方案。",
            }
        elif "analyst" in task:
            result = f"任务：{task['task']}\n\n分析依据：{task['analyst']}\n\n复核依据：{task['reviewer']}"
        else:
            result = task["assignment"]
        await asyncio.sleep(0.2 if self.planning else 0.65)
        yield ModelStreamEvent("response", response=ModelResponse(output=result))


def team_providers(model, reasoning, worker):
    if model is None:
        planner = DemoTeamModel(planning=True)
        worker = StreamedModelProvider(DemoTeamModel())
    else:
        provider_class = OpenAIResponsesReasoningProvider if reasoning else OpenAIResponsesProvider
        options = {"reasoning_effort": "low"} if reasoning else {}
        planner = provider_class(
            model,
            stream=True,
            max_output_tokens=1024,
            output_schema=ASSIGNMENTS,
            schema_name="team_assignments",
            **options,
        )
    return {"web-team": worker, "web-team-planner": StreamedModelProvider(planner)}


async def plan_view(run):
    details = await run.diagnostics()
    workflow = details.workflow
    children = {child["id"]: child for child in workflow["children"]}
    planner = next((child for child in children.values() if child["member"] == "@planner"), None)
    dag = workflow.get("dag")
    steps = []
    if dag:
        for node in dag["proposal"]["nodes"]:
            state = dag["nodes"][node["id"]]
            child = children.get(state.get("call_id"))
            steps.append(
                {
                    "id": node["id"],
                    "role": node["member"],
                    "assignment": node["input"]["fields"]["assignment"]["value"],
                    "depends_on": node["depends_on"],
                    "state": child["snapshot"]["state"] if child else state["state"],
                    "run_id": child["run_id"] if child else None,
                }
            )
    return {
        "planner_state": planner["snapshot"]["state"]
        if planner
        else ("succeeded" if dag else "pending"),
        "steps": steps,
    }
