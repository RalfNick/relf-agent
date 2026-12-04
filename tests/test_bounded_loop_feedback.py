"""Feedback resumes the original projected input in a multi-node loop body."""

import asyncio
import os
from uuid import uuid4

import pytest

import relf_agent as r

TASK = {"start": 2, "target": 8}
EXPECTED = {"progress": {"cursor": 8}, "done": True, "audit": {"checked": 8}}
INITIAL = r.InputMap({"cursor": r.ValueRef(path=("start",))})
CARRY = r.InputMap({"cursor": r.ValueRef(path=("progress", "cursor"))})
LOOP_CONFIG = {
    "max_iterations": 2,
    "initial": {"kind": "object", "fields": {"cursor": {"kind": "ref", "path": ["start"]}}},
    "carry": {
        "kind": "object",
        "fields": {"cursor": {"kind": "ref", "path": ["progress", "cursor"]}},
    },
}


class Advance:
    identity = {"kind": "loop-advance", "version": "1"}

    def __init__(self, visits):
        self.visits = visits

    async def execute(self, input, config, context):
        assert set(input["previous"]) == {"cursor"}
        cursor = input["previous"]["cursor"]
        self.visits.append((input["iteration"], cursor))
        return {"cursor": cursor + 3}


class Check:
    identity = {"kind": "loop-check", "version": "1"}

    async def execute(self, input, config, context):
        cursor = input["cursor"]
        return {
            "progress": {"cursor": cursor},
            "done": cursor >= input["target"],
            "audit": {"checked": cursor},
        }


def executors(visits):
    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec(
            "feedback-advance", "Advance cursor", effect="read_only", requires_approval=True
        ),
        Advance(visits),
    )
    nodes.register(
        r.NodeExecutorSpec("feedback-check", "Check progress", effect="read_only"), Check()
    )
    return nodes


def definition():
    body = r.GraphWorkflowSpec(
        "feedback-body",
        [
            r.GraphNode(
                "advance",
                executor="feedback-advance",
                input=r.InputMap(
                    {
                        "previous": r.ValueRef(path=("previous",)),
                        "iteration": r.ValueRef(path=("iteration",)),
                    }
                ),
            ),
            r.GraphNode(
                "check",
                executor="feedback-check",
                depends_on=("advance",),
                input=r.InputMap(
                    {
                        "cursor": r.ValueRef("advance", ("cursor",)),
                        "target": r.ValueRef(path=("task", "target")),
                    }
                ),
            ),
        ],
        output=r.ValueRef("check"),
    )
    return r.DynamicWorkflowSpec(
        "recoverable-feedback",
        {"worker": body},
        planner="bounded-loop",
        verifier="bounded-loop",
        plan_mode="dag",
        max_steps=2,
        max_revisions=2,
        child_budget=3,
    )


async def pending(run):
    wait = await run.wait_for_control(wait_timeout=25)
    assert len(wait.controls) == 1, wait.snapshot
    return wait.controls[0]


async def approve(host, control, command_id):
    ref = r.RunRef.from_dict(control["ref"])
    target = await host.aattach(ref)
    args = control["action_id"], control["digest"]
    receipt = await target.approve(*args, command_id=command_id)
    assert receipt == await target.approve(*args, command_id=command_id)
    return ref


async def finish(host, ref, second):
    run = await host.aattach(ref)
    control = await pending(run)
    for key in ("ref", "action_id", "digest"):
        assert control[key] == second[key]
    child_ref = await approve(host, control, "allow-second")
    snapshot = (await run.wait(wait_timeout=25, terminal_only=True)).snapshot
    assert snapshot.result == EXPECTED, snapshot
    assert snapshot.state == "succeeded"
    return child_ref


def test_local_profile_feedback_reconnects_before_second_body(tmp_path):
    visits = []
    registry = r.ComponentRegistry()
    registry.register("workflow_executors", "feedback-fixture", lambda *_: executors(visits))
    profile = r.RuntimeProfile(
        "feedback",
        "1",
        providers={},
        components={
            **{
                role: {"adapter": "bounded-loop", "config": LOOP_CONFIG}
                for role in ("planners", "plan_verifiers")
            },
            "workflow_executors": {"adapter": "feedback-fixture"},
        },
    )
    builder = r.RuntimeBuilder(registry, base_dir=tmp_path)

    async def run():
        async with r.Runtime.from_profile(
            profile, tmp_path / "runs.sqlite", builder=builder
        ) as host:
            handle = await host.create_agent(definition()).submit(TASK, budget=6, command_id="loop")
            await approve(host, await pending(handle), "allow-first")
            second = await pending(handle)
            ref = handle.ref
            assert visits == [(1, 2)]
        async with r.Runtime.from_profile(
            profile, tmp_path / "runs.sqlite", builder=builder
        ) as host:
            await finish(host, ref, second)
        assert visits == [(1, 2), (2, 5)]

    asyncio.run(asyncio.wait_for(run(), 90))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_worker_change_reuses_original_projected_body_input(tmp_path):
    from temporalio.client import Client

    async def run():
        visits = []
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = f"loop-feedback-{uuid4().hex}"
        policy = r.BoundedLoopPolicy(max_iterations=2, initial=INITIAL, carry=CARRY)

        def runtime():
            return r.TemporalRuntime(
                providers={},
                tools=r.ToolRegistry(),
                workflow_executors=executors(visits),
                planners={"bounded-loop": policy},
                plan_verifiers={"bounded-loop": policy},
            )

        def engine(host):
            return r.TemporalEngine(
                client,
                task_queue=queue,
                scope=r.Scope("loop-feedback", queue),
                release=host.orchestration_release,
                activity_timeout=10,
            )

        first = runtime()
        async with r.build_temporal_worker(client, task_queue=queue, runtime=first):
            async with r.Runtime.from_temporal(engine(first)) as host:
                handle = await host.create_agent(definition()).submit(
                    TASK, budget=6, command_id="loop"
                )
                await approve(host, await pending(handle), "allow-first")
                second = await pending(handle)
                ref = handle.ref
                assert visits == [(1, 2)]
        replacement = runtime()
        async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
            async with r.Runtime.from_temporal(engine(replacement)) as host:
                child_ref = await finish(host, ref, second)
        for name, run_ref in (("root", ref), ("original-action", child_ref)):
            history = await client.get_workflow_handle(run_ref.run_id).fetch_history()
            (tmp_path / f"history-{name}.json").write_text(history.to_json(), encoding="utf-8")
            await r.replay_temporal_history(history, namespace=client.namespace)
        assert visits == [(1, 2), (2, 5)]

    asyncio.run(asyncio.wait_for(run(), 100))
