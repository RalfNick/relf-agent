"""Model-free human members use original Action and parent/child ownership."""

import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.model_protocol import json_value

POLICY = r.UserInputPolicy(
    {"type": "object", "properties": {"zone": {"enum": ["east", "west"]}}, "required": ["zone"]},
    max_requests=1,
)
TASK = "switch"
ANSWER = {"zone": "west"}


class ClarifyingTeam:
    identity = {"kind": "clarifying-team-fixture", "version": "1"}

    def select(self, request):
        for member, payload in (
            ("inspect", request.task),
            ("human", {"prompt": "Which zone?"}),
            ("apply", request.results.get("human", {}).get("reply")),
        ):
            if member not in request.results:
                return r.TeamSelection([r.ChildCall(member, member, payload)])
        return r.TeamSelection(done=True, result=request.results["apply"])


class Provider:
    identity = {"kind": "clarification-fixture", "version": "1"}

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        assert not tools
        value = next(message["content"] for message in messages if message["role"] == "user")
        self.calls.append(value)
        if value == TASK:
            return r.ModelResponse("case inspected")
        return r.ModelResponse(json.loads(value))


def team_definition():
    return r.TeamSpec(
        "regional-team",
        {
            "inspect": r.AgentSpec("inspect", "Inspect the request"),
            "human": r.AgentSpec(
                "human", "Request a zone.", provider="human", tools=("request_input",)
            ),
            "apply": r.AgentSpec(
                "apply", "Use the selected region", output_schema={"type": "object"}
            ),
        },
        strategy="clarifying",
        max_steps=3,
    )


def input_tools(policy=POLICY):
    tools = r.ToolRegistry()
    r.register_user_input(tools, policy=policy)
    return tools


def components(calls):
    return {
        "providers": {"default": Provider(calls), "human": r.UserInputProvider()},
        "tools": input_tools(),
        "team_strategies": {"clarifying": ClarifyingTeam()},
    }


def test_model_free_member_uses_only_the_selected_intrinsic_declaration():
    async def run():
        provider = r.UserInputProvider()
        declarations = input_tools().descriptions(("request_input",))
        task = {"role": "user", "content": '{"prompt":"Which zone?"}'}
        proposed = await provider.complete([task], declarations)
        (call,) = proposed.tool_calls
        assert call.name == "request_input" and call.arguments == {"prompt": "Which zone?"}
        assistant = {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": call.call_id,
                    "type": "function",
                    "function": {"name": call.name, "arguments": '{"prompt":"Which zone?"}'},
                }
            ],
        }
        reply = {"role": "tool", "tool_call_id": call.call_id, "content": "null"}
        response = await provider.complete([task, assistant, reply], declarations)
        assert response.output == {"reply": None} and not response.tool_calls
        for transcript, selected_tools in (
            ([task], []),
            ([task], [{"type": "function", "function": {"name": "request_input"}}]),
            ([{"role": "user", "content": "{}"}], declarations),
            ([task, reply], declarations),
            ([task, assistant, {**reply, "tool_call_id": "other"}], declarations),
            ([task, assistant, {**reply, "content": "NaN"}], declarations),
        ):
            with pytest.raises(ValidationError):
                await provider.complete(transcript, selected_tools)

    asyncio.run(run())


class ClarifyingPlan:
    identity = {"kind": "clarifying-plan-fixture", "version": "1"}

    async def plan(self, request, caller):
        return r.DAGProposal(
            [
                r.DAGNode("inspect", "inspect", input=r.Literal(request.task)),
                r.DAGNode(
                    "human",
                    "human",
                    depends_on=("inspect",),
                    input=r.Literal({"prompt": "Which zone?"}),
                ),
                r.DAGNode(
                    "apply",
                    "apply",
                    depends_on=("human",),
                    input=r.ValueRef("human", ("reply",)),
                ),
            ],
            output=r.ValueRef("apply"),
        )


def scenario(kind, calls):
    team = team_definition()
    options = components(calls)
    members = {name: r.AgentSpec(**agent) for name, agent in team.members.items()}
    if kind == "team":
        return team, options
    if kind == "dynamic":
        options["planners"] = {"clarifying": ClarifyingPlan()}
        return r.DynamicWorkflowSpec(
            "regional-plan",
            members,
            planner="clarifying",
            plan_mode="dag",
            max_steps=3,
        ), options
    return r.GraphWorkflowSpec(
        "regional-graph",
        [
            r.GraphNode("inspect", agent=members["inspect"]),
            r.GraphNode(
                "human",
                agent=members["human"],
                depends_on=("inspect",),
                input=r.Literal({"prompt": "Which zone?"}),
            ),
            r.GraphNode(
                "apply",
                agent=members["apply"],
                depends_on=("human",),
                input=r.ValueRef("human", ("reply",)),
            ),
        ],
        output=r.ValueRef("apply"),
    ), options


async def wait_for_question(parent, calls, seconds, *, own_run=False):
    control = await parent.wait_for_control(wait_timeout=seconds)
    assert len(control.controls) == 1, control
    (question,) = control.controls
    assert question["kind"] == "input" and question["prompt"] == "Which zone?"
    assert question["ref"]["run_id"] == question["owner"]["run_id"]
    assert (question["ref"]["run_id"] == parent.ref.run_id) == own_run
    assert calls == [TASK]
    return question


async def finish(host, parent_ref, question, calls, seconds):
    parent = await host.aattach(parent_ref)
    assert (await parent.wait_for_control(wait_timeout=seconds)).controls == (question,)
    child = await host.aattach(r.RunRef.from_dict(question["ref"]))
    target = (question["pending_id"], question["target_digest"])
    if child.ref != parent.ref:
        wrong_owner = await parent.send_input(*target, ANSWER, command_id="wrong-owner")
        assert wrong_owner.apply_state == "rejected"
    rejected = await child.send_input(*target, {"zone": "invalid"}, command_id="invalid")
    assert rejected.apply_state == "rejected" and rejected.outcome["reason"] == "invalid_input"
    (still_pending,) = (await child.wait_for_control(wait_timeout=seconds)).controls
    assert (still_pending["pending_id"], still_pending["target_digest"]) == target
    assert calls == [TASK]
    receipt = await child.send_input(*target, ANSWER, command_id="answer")
    assert receipt.apply_state == "applied"
    done = (await parent.wait(wait_timeout=seconds, terminal_only=True)).snapshot
    assert done.state == "succeeded" and done.result == ANSWER, done
    assert await child.send_input(*target, ANSWER, command_id="answer") == receipt
    assert calls[0] == TASK and len(calls) == 2 and json_value(calls[1]) == ANSWER
    assert not await parent.pending()


@pytest.mark.parametrize("kind", ["team", "static", "dynamic"])
def test_local_human_member_resumes_after_reopen(tmp_path, kind):
    async def run():
        calls = []
        workflow, options = scenario(kind, calls)

        def host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "human.sqlite"), **options), owned=True
            )

        async with host() as runtime:
            parent = await runtime.create_agent(workflow).submit(
                TASK, command_id="start", budget=32
            )
            ref = parent.ref
            question = await wait_for_question(parent, calls, 10, own_run=kind == "static")
        async with host() as runtime:
            await finish(runtime, ref, question, calls, 10)

    asyncio.run(asyncio.wait_for(run(), 35))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("kind", ["team", "static", "dynamic"])
def test_temporal_human_member_resumes_after_worker_change(tmp_path, kind):
    async def run():
        from temporalio.client import Client

        calls = []
        workflow, _ = scenario(kind, calls)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "human-member-" + uuid.uuid4().hex

        def execution():
            return r.TemporalRuntime(**scenario(kind, calls)[1])

        original = execution()
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("human-member", queue),
            release=original.orchestration_release,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=original):
                async with r.Runtime.from_temporal(engine) as runtime:
                    parent = await runtime.create_agent(workflow).submit(
                        TASK, command_id="start", budget=32
                    )
                    ref = parent.ref
                    question = await wait_for_question(parent, calls, 20)
            restored = execution()
            assert restored.orchestration_release == original.orchestration_release
            async with r.build_temporal_worker(client, task_queue=queue, runtime=restored):
                async with r.Runtime.from_temporal(engine) as runtime:
                    await finish(runtime, ref, question, calls, 20)
                    parent = await runtime.aattach(ref)
                    projection = (await parent.diagnostics()).workflow
                histories = [ref.run_id, *(c["run_id"] for c in projection["children"])]
                assert len(histories) == 4
                for index, run_id in enumerate(histories):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{kind}-{index}-human-member.json").write_text(
                        history.to_json(), encoding="utf-8"
                    )
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 80))


def test_builtin_profile_assembles_fixed_prompt_and_null_reply(tmp_path):
    async def run():
        profile = r.RuntimeProfile(
            "human-member",
            "1",
            {"default": {"adapter": "user-input", "config": {"prompt": "Continue?"}}},
            components={
                "user_input_policies": {
                    "adapter": "configured",
                    "config": {
                        "policies": {"confirmation": {"reply_schema": {"type": "null"}}},
                        "tools": {"request_input": {"policy": "confirmation"}},
                    },
                }
            },
        )
        assembly = r.RuntimeBuilder().build(profile, tmp_path / "configured.sqlite")
        with assembly:
            agent = r.AgentSpec("confirmation", "Request confirmation.", tools=("request_input",))
            async with r.Runtime(assembly, owned=False) as host:
                run = await host.create_agent(agent).submit("arbitrary payload", command_id="start")
                (question,) = (await run.wait_for_control(wait_timeout=8)).controls
                assert question["prompt"] == "Continue?"
                receipt = await run.send_input(
                    question["pending_id"], question["target_digest"], None, command_id="reply"
                )
                assert receipt.apply_state == "applied"
                assert (await run.wait(wait_timeout=8)).snapshot.result == {"reply": None}

    asyncio.run(asyncio.wait_for(run(), 20))


def test_cancelled_team_retires_the_original_question_without_advancing(tmp_path):
    async def run():
        calls = []
        team, options = scenario("team", calls)
        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(tmp_path / "cancelled.sqlite"), **options), owned=True
        ) as host:
            parent = await host.create_agent(team).submit(TASK, command_id="start", budget=32)
            question = await wait_for_question(parent, calls, 8)
            owner = await host.aattach(r.RunRef.from_dict(question["ref"]))
            await parent.cancel(command_id="cancel")
            assert (
                await parent.wait(wait_timeout=8, terminal_only=True)
            ).snapshot.state == "cancelled"
            assert (
                await owner.wait(wait_timeout=8, terminal_only=True)
            ).snapshot.state == "cancelled"
            assert not await parent.pending() and not await owner.pending()
            reply = await owner.send_input(
                question["pending_id"], question["target_digest"], ANSWER, command_id="late"
            )
            assert reply.apply_state == "rejected" and reply.outcome["reason"] == "target_closed"
            assert calls == [TASK]

    asyncio.run(asyncio.wait_for(run(), 25))
