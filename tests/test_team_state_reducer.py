"""Managed reducers consume adopted Team visits under both execution authorities."""

import asyncio
import os
from uuid import uuid4

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.team_state import bind_call

from .test_managed_state_reducer import _FOLDS, reducer_nodes

INITIAL = {"score": {"score": 2, "trace": ["seed"]}}
EXPECTED = {"score": {"score": 16, "trace": ["seed", 3, 2]}}


class Value:
    def __init__(self, score):
        self.score = score
        self.identity = {"kind": "team-score", "version": "1", "value": score}

    async def complete(self, messages, tools):
        return r.ModelResponse({"score": self.score})


def state(*, overwrite=True):
    return r.GraphState(
        {"score": "replace"}, INITIAL, overwrite_fields=("score",) if overwrite else ()
    )


GRANTS = {"combine": {"read": ["score"], "write": ["score"]}}


def flow(*, access=GRANTS, declared_state=None):
    return r.TeamSpec(
        "team-score",
        {
            "low": r.AgentSpec("low", "Provide score.", provider="low"),
            "high": r.AgentSpec("high", "Provide score.", provider="high"),
            "combine": r.state_reducer_member(executor="score-reducer", field="score"),
        },
        strategy="state-reducer",
        strategy_config={"sources": ["high", "low"], "reducer": "combine"},
        max_concurrency=2,
        child_budget=8,
        state=state() if declared_state is None else declared_state,
        state_access=access,
        state_reducer_members=("combine",),
    )


def components():
    return {
        "providers": {"low": Value(2), "high": Value(3)},
        "tools": r.ToolRegistry(),
        "workflow_executors": reducer_nodes(),
        "team_strategies": {"state-reducer": r.ReducerTeam()},
    }


def test_default_strategy_uses_visit_ids_and_declared_order():
    strategy = r.ReducerTeam()
    declared = flow()
    assert r.TeamSpec.from_dict(declared.to_dict()).to_dict() == declared.to_dict()
    collect = strategy.select(
        r.TeamRequest({}, declared.member_order, {}, declared.strategy_config, state=INITIAL)
    )
    assert [call["member"] for call in collect.calls] == ["high", "low"]
    merged = strategy.select(
        r.TeamRequest(
            {},
            declared.member_order,
            {"low": {"score": 2}, "high": {"score": 3}},
            declared.strategy_config,
            state=INITIAL,
        )
    )
    (call,) = merged.calls
    assert call["member"] == "combine" and call["input"] == {"source_calls": ["high", "low"]}


@pytest.mark.parametrize("kind", ["unknown_visit", "duplicate_visit", "injected_values"])
def test_reducer_call_cannot_use_unadopted_results_or_forged_values(kind):
    call = r.team_reducer_call("fold", "combine", sources=("high-1", "low-1")).to_dict()
    if kind == "unknown_visit":
        call["input"]["source_calls"][0] = "pending"
    if kind == "duplicate_visit":
        call["input"]["source_calls"][0] = "low-1"
    if kind == "injected_values":
        call["input"]["updates"] = [99]
    with pytest.raises(ValidationError, match="Team state reducer"):
        bind_call(
            flow().to_dict(),
            call,
            INITIAL,
            receipts={"high-1": ("high", {"score": 3}), "low-1": ("low", {"score": 2})},
        )


def test_reducer_uses_business_receipts_not_private_state_patches():
    declared = flow(access={**GRANTS, "high": {"write": ["score"]}})
    call = r.team_reducer_call("fold", "combine", sources=("high-1", "low-1")).to_dict()
    bound = bind_call(
        declared.to_dict(),
        call,
        INITIAL,
        receipts={
            "high-1": ("high", {"result": {"score": 3}, "state_update": {"score": -999}}),
            "low-1": ("low", {"score": 2}),
        },
    )
    assert bound["input"] == {"field": "score", "current": INITIAL["score"], "updates": [3, 2]}


def test_generic_team_members_keep_their_input_and_result_contract():
    from relf_agent.team_state import project

    definition = flow().to_dict()
    definition.pop("state_reducer_members")
    definition["state_access"] = {}
    bounded = bind_call(
        definition, {"id": "normal", "member": "combine", "input": {"request": 1}}, INITIAL
    )
    assert bounded["input"] == {"input": {"request": 1}, "state": {}}
    raw = {"score": {"$overwrite": 3}}
    assert project(definition, [("combine", raw)]) == (INITIAL, {"combine": raw})


def test_reducer_turn_only_exposes_business_result():
    from relf_agent.team_state import recent_turns

    definition = {**flow().to_dict(), "turn_history": 2}
    receipt = {"score": {"$overwrite": EXPECTED["score"]}}
    assert recent_turns(definition, [("fold", "combine", receipt)]) == [
        {"id": "fold", "member": "combine", "result": EXPECTED}
    ]
    with pytest.raises(ValidationError, match="field replacement"):
        recent_turns(definition, [("fold", "combine", {**receipt, "other": 1})])


@pytest.mark.parametrize("missing", ["read", "write", "overwrite"])
def test_host_must_grant_reducer_read_write_and_overwrite(tmp_path, missing):
    access = {"combine": {key: value for key, value in GRANTS["combine"].items() if key != missing}}
    declared = flow(access=access, declared_state=state(overwrite=missing != "overwrite"))
    with r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **components()) as engine:
        with pytest.raises(ValidationError, match="Team state reducer"):
            engine.submit(declared, {}, budget=48, command_id="denied")


async def check_resume(host, handle, pending, *, wait_seconds):
    child = await host.aattach(r.RunRef.from_dict(pending["ref"]))
    args = pending["action_id"], pending["digest"]
    receipt = await child.approve(*args, command_id="approve-reducer")
    assert receipt == await child.approve(*args, command_id="approve-reducer")
    snapshot = (await handle.wait(wait_timeout=wait_seconds, terminal_only=True)).snapshot
    assert snapshot.state == "succeeded", snapshot
    assert snapshot.result == {"result": EXPECTED, "state": EXPECTED}
    assert _FOLDS == [(["seed"], 3), (["seed", 3], 2)]
    return child.ref.run_id


def test_local_team_reducer_uses_original_receipts_after_reopen(tmp_path):
    _FOLDS.clear()

    registry = r.ComponentRegistry()
    registry.register("provider", "score-fixture", lambda config, context: Value(config["score"]))
    registry.register(
        "workflow_executors", "score-fixture", lambda config, context: reducer_nodes()
    )
    profile = r.RuntimeProfile(
        "team-reducer",
        "1",
        {
            "low": {"adapter": "score-fixture", "config": {"score": 2}},
            "high": {"adapter": "score-fixture", "config": {"score": 3}},
        },
        {
            "team_strategies": {"adapter": "state-reducer"},
            "workflow_executors": {"adapter": "score-fixture"},
        },
    )
    builder = r.RuntimeBuilder(registry, base_dir=tmp_path)

    def host():
        return r.Runtime.from_profile(profile, tmp_path / "runs.sqlite", builder=builder)

    async def run():
        async with host() as original:
            handle = await original.create_agent(flow()).submit({}, budget=48, command_id="score")
            control = await handle.wait_for_control(wait_timeout=15)
            assert len(control.controls) == 1, control.snapshot.error
            ref, pending = handle.ref, control.controls[0]
            assert not _FOLDS
        async with host() as replacement:
            await check_resume(
                replacement, await replacement.aattach(ref), pending, wait_seconds=15
            )

    asyncio.run(asyncio.wait_for(run(), 45))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_team_reducer_reuses_receipts_after_worker_change(tmp_path):
    from temporalio.client import Client

    _FOLDS.clear()

    async def run():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = f"team-reducer-{uuid4().hex}"
        original = r.TemporalRuntime(**components())

        def engine():
            return r.TemporalEngine(
                client,
                task_queue=queue,
                scope=r.Scope("reducer-team", queue),
                release=original.orchestration_release,
                activity_timeout=10,
            )

        async with r.build_temporal_worker(client, task_queue=queue, runtime=original):
            async with r.Runtime.from_temporal(engine()) as host:
                handle = await host.create_agent(flow()).submit({}, budget=48, command_id="score")
                control = await handle.wait_for_control(wait_timeout=30)
                assert len(control.controls) == 1, control.snapshot.error
                ref, pending = handle.ref, control.controls[0]
                assert not _FOLDS
        replacement = r.TemporalRuntime(**components())
        async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
            async with r.Runtime.from_temporal(engine()) as host:
                handle = await host.aattach(ref)
                child = await check_resume(host, handle, pending, wait_seconds=30)
                info = await handle.diagnostics()
                (reducer,) = (
                    row for row in info.workflow["children"] if row["member"] == "combine"
                )
                for index, run_id in enumerate((handle.ref.run_id, reducer["run_id"], child)):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"history-{index}.json").write_text(
                        history.to_json(), encoding="utf-8"
                    )
                    await r.replay_temporal_history(history, namespace=client.namespace)
                assert _FOLDS == [(["seed"], 3), (["seed", 3], 2)]

    asyncio.run(asyncio.wait_for(run(), 100))
