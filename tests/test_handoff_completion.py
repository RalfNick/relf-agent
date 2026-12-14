import asyncio
import json
import os
import uuid
from dataclasses import asdict

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_graph_shared_state import pause

FIRST = ["triage", "@call", "visit-1"]
LAST = ["triage", "@call", "visit-3"]
EXPECTED = {"result": {"closed": True}, "state": {"rounds": [1, 3]}}


def definition():
    return r.TeamSpec(
        "handoff-review",
        {
            "triage": r.AgentSpec(
                "triage",
                "Inspect the case.",
                ("inspect_case",),
                provider="triage",
                output_schema=r.HandoffTeam.output_schema("billing", writes_state=True),
            ),
            "billing": r.AgentSpec(
                "billing",
                "Verify billing.",
                ("confirm",),
                provider="billing",
                output_schema=r.HandoffTeam.output_schema("triage"),
            ),
        },
        strategy="handoff",
        strategy_config={
            "entry": "triage",
            "routes": {"triage": ["billing"], "billing": ["triage"]},
        },
        max_steps=3,
        completion_policy="audit",
        state=r.GraphState(reducers={"rounds": "append"}, initial={"rounds": []}),
        state_access={"triage": {"read": ["rounds"], "write": ["rounds"]}},
    )


class BusinessProvider:
    def __init__(self, member, omit_last):
        self.member, self.omit_last = member, omit_last
        self.identity = {
            "kind": "completion-handoff-fixture",
            "version": "1",
            "member": member,
            "omit_last": omit_last,
        }

    async def complete(self, messages, tools):
        incoming = json.loads(
            next(message["content"] for message in messages if message["role"] == "user")
        )
        has_receipt = any(message["role"] == "tool" for message in messages)
        if self.member == "billing":
            return (
                r.ModelResponse({"kind": "handoff", "target": "triage", "input": {"phase": 3}})
                if has_receipt
                else r.ModelResponse(tool_calls=[r.ToolCall("confirm", {}, "bill")])
            )
        phase = incoming["input"]["phase"]
        if not has_receipt and not (self.omit_last and phase == 3):
            return r.ModelResponse(
                tool_calls=[r.ToolCall("inspect_case", {"phase": phase}, "inspect")]
            )
        directive = (
            {"kind": "handoff", "target": "billing", "input": {"phase": 2}}
            if phase == 1
            else {"kind": "finish", "result": {"closed": True}}
        )
        return r.ModelResponse({"result": directive, "state_update": {"rounds": [phase]}})


class ReviewProvider:
    identity = {"kind": "handoff-proof-review", "version": "1"}

    def __init__(self, reviews):
        self.reviews = reviews

    async def complete(self, messages, tools):
        source = json.loads(
            next(message["content"] for message in messages if message["role"] == "user")
        )
        self.reviews.append(source)
        return r.ModelResponse({"status": "accept", "feedback": None, "evidence_ids": []})


def components(effects, reviews, *, omit_last=False, model=True):
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", context_parameter="context")
    async def inspect_case(phase: int, *, context):
        effects.append(("inspect", phase, context.effect_key))
        return {"inspected": True}

    @tools.tool(effect="read_only", requires_approval=True, context_parameter="context")
    async def confirm(*, context):
        effects.append(("confirm", 2, context.effect_key))
        return {"confirmed": True}

    gate = r.ReceiptParentCompletionGate(
        [
            {"id": "initial-inspection", "member_path": FIRST, "tool": "inspect_case"},
            {"id": "final-inspection", "member_path": LAST, "tool": "inspect_case"},
        ]
    )
    policy = r.ParentCompletionPolicy(
        gate, model_stage=r.ModelParentVerificationStage(provider="review") if model else None
    )
    return {
        "providers": {
            **{name: BusinessProvider(name, omit_last) for name in ("triage", "billing")},
            "review": ReviewProvider(reviews),
        },
        "tools": tools,
        "team_strategies": {"handoff": r.HandoffTeam()},
        "parent_completion_policies": {"audit": policy},
    }


async def approve(host, item):
    owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
    receipt = await owner.approve(item["action_id"], item["digest"], command_id="handoff-audit")
    assert receipt == await owner.approve(
        item["action_id"], item["digest"], command_id="handoff-audit"
    )


def check_source(record, *, omit_last=False):
    inspectors = [item for item in record["source"]["receipts"] if item["tool"] == "inspect_case"]
    assert [item["member_path"] for item in inspectors] == ([FIRST] if omit_last else [FIRST, LAST])
    assert [item["arguments"]["phase"] for item in inspectors] == ([1] if omit_last else [1, 3])
    assert len({item["run_id"] for item in inspectors}) == len(inspectors)
    assert all(item["consumed_by"] for item in inspectors)
    assert record["gate_verdict"]["status"] == ("reject" if omit_last else "accept")
    assert record["status"] == "adopted"
    assert record["adopted_verdict"]["status"] == ("reject" if omit_last else "accept")
    if not omit_last:
        assert {item["id"] for item in inspectors} <= set(record["gate_verdict"]["evidence_ids"])


@pytest.mark.parametrize("omit_last,model", [(False, False), (False, True), (True, True)])
def test_local_handoff_completion_checks_distinct_visits_after_reopen(tmp_path, omit_last, model):
    async def run():
        effects, reviews = [], []
        args = components(effects, reviews, omit_last=omit_last, model=model)

        def open_engine():
            return r.LocalEngine(r.SQLiteStore(tmp_path / "team.sqlite"), **args)

        first = open_engine()
        async with r.Runtime(first, owned=True) as host:
            handle = await host.create_agent(definition()).submit({"phase": 1}, command_id="first")
            ref, item = handle.ref, await pause(handle, 10)
        second = open_engine()
        async with r.Runtime(second, owned=True) as host:
            handle = await host.aattach(ref)
            await approve(host, item)
            done = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert done.state == ("failed" if omit_last else "succeeded"), done
            if not omit_last:
                assert done.result == EXPECTED
            journal = second.store.run(ref.run_id)["parent_completion_stages"]["r0"]
            check_source(journal, omit_last=omit_last)
            assert len(reviews) == int(model and not omit_last)
            assert [phase for _, phase, _ in effects] == ([1, 2] if omit_last else [1, 2, 3])
            assert (await handle.diagnostics()).budget["held"] == 0

    asyncio.run(asyncio.wait_for(run(), 35))


def test_temporal_bounded_team_requires_a_separate_model_verifier_slot():
    from relf_agent.temporal_state import validate_request
    from relf_agent.types import submission_request

    request = submission_request(definition(), {"phase": 1}, budget=32)
    policy = r.TemporalExecutionPolicy(max_children=3)
    model = r.TemporalRuntime(**components([], []), execution_policy=policy)
    with pytest.raises(ValidationError, match="child slot"):
        validate_request(request, model.orchestration_release)
    gate_only = r.TemporalRuntime(**components([], [], model=False), execution_policy=policy)
    validate_request(request, gate_only.orchestration_release)


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("omit_last", [False, True])
def test_actual_temporal_handoff_gate_checks_each_visit_across_workers(omit_last):
    async def run():
        from temporalio.client import Client

        effects, reviews = [], []
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        execution = r.TemporalRuntime(
            **components(effects, reviews, omit_last=omit_last),
            execution_policy=r.TemporalExecutionPolicy(max_children=4),
        )
        queue = "handoff-gate-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("handoff-gate", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(definition()).submit(
                        {"phase": 1}, command_id="first"
                    )
                    ref, item = handle.ref, await pause(handle, 20)
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    assert await handle.pending() == [item]
                    await approve(host, item)
                    done = (await handle.wait(wait_timeout=30, terminal_only=True)).snapshot
                    assert done.state == ("failed" if omit_last else "succeeded"), done
                    if not omit_last:
                        assert done.result == EXPECTED
                    root = client.get_workflow_handle(ref.run_id)
                    info = await root.query(
                        "view", {"kind": "diagnostics", "scope": asdict(engine.scope)}
                    )
                    assert info["budget"]["reserved"] == info["budget"]["unknown"] == 0
                    record = info["parent_completion_stages"]["r0"]
                    check_source(record, omit_last=omit_last)
                    children = info["workflow"]["children"]
                    assert [child["role"] for child in children] == ["worker"] * 3 + (
                        [] if omit_last else ["verifier"]
                    )
                for run_id in [ref.run_id, *(child["run_id"] for child in children)]:
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    await r.replay_temporal_history(history, namespace=client.namespace)
            assert len(reviews) == int(not omit_last)
            assert [phase for _, phase, _ in effects] == ([1, 2] if omit_last else [1, 2, 3])
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 100))
