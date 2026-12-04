"""Deployment Session image identity belongs to the original Registry and Turn."""

import asyncio
import os
from copy import deepcopy
from dataclasses import asdict

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, IdempotencyConflict, ValidationError
from relf_agent.temporal_deployment_admission import root_run_id
from relf_agent.temporal_session_state import TemporalSessionState, workflow_id
from relf_agent.types import digest
from relf_agent.vision import turn_input_digest, turn_input_fields

from .test_a2a_vision import TEMPORAL_FLAGS, definition
from .test_graph_shared_state import fixture, pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_deployment_public_service import public_system
from .test_temporal_deployment_session_registry import NAMESPACE, POLICY, SCOPE, command, state
from .test_vision_composite_sessions import Inspector, Reporter
from .test_vision_inputs import image, vision
from .test_vision_session_turn import FOLLOWUP, altered_image


def test_original_image_turn_identity_is_checked_before_registry_claim():
    release = r.TemporalRuntime(
        providers={"default": Inspector([], "native")},
        tools=fixture([], [])[1],
        enable_sessions=True,
        deployment_sessions=True,
        enable_vision_deployment_sessions=True,
        admission_policy=POLICY,
    ).orchestration_release
    original = command()
    declaration = original["session_submission"]["binding"]
    declaration["manifest"] = release
    authority = TemporalSessionState(
        {
            **declaration,
            "scope": SCOPE,
            "namespace_id": NAMESPACE["id"],
            "session_namespace": None,
            "session_id": "chat",
            "command_id": "open",
        },
        deployment_context={"namespace": NAMESPACE, "coordinator_execution_epoch": "original"},
    )
    payload = {
        "kind": "submit",
        "scope": SCOPE,
        "command_id": "image",
        "session_ref": authority.ref.to_dict(),
        "budget": 32,
        **turn_input_fields(vision()),
    }
    reservation = {
        **original,
        "kind": "session_submit",
        "command_id": "image",
        "payload_digest": digest(payload),
        "session_submission": {
            **original["session_submission"],
            "payload": payload,
            "logical_payload": payload,
        },
    }
    registry = state()
    without_protocol = deepcopy(reservation)
    manifest = without_protocol["session_submission"]["binding"]["manifest"]
    del manifest["deployment_session_vision_protocol"]
    binding = without_protocol["session_submission"]["binding"]
    changed_ref = {**authority.ref.to_dict(), "definition_digest": digest(binding)}
    without_protocol["session_submission"]["payload"]["session_ref"] = changed_ref
    without_protocol["payload_digest"] = digest(without_protocol["session_submission"]["payload"])
    with pytest.raises(ValidationError, match="release"):
        registry.reserve(without_protocol)
    assert not registry.session_commands

    accepted = registry.reserve(reservation)
    assert registry.reserve(reservation) == accepted
    receipt = authority.command(payload)
    assert authority.command(payload) == receipt
    turn = receipt["outcome"]["turn"]
    assert turn["input_digest"] == turn_input_digest(payload)
    intent = authority.deployment_turn().intent
    assert registry._intent(intent, reservation) == intent
    assert not registry.roots

    changed = {**payload, **turn_input_fields(altered_image())}
    with pytest.raises(IdempotencyConflict):
        registry.reserve(
            {
                **reservation,
                "payload_digest": digest(changed),
                "session_submission": {
                    **reservation["session_submission"],
                    "payload": changed,
                    "logical_payload": changed,
                },
            }
        )
    with pytest.raises(IdempotencyConflict):
        authority.command(changed)
    forged = deepcopy(intent)
    forged["submission"]["request"]["vision_images"] = changed["vision_images"]
    forged["intent_digest"] = digest(
        {key: value for key, value in forged.items() if key != "intent_digest"}
    )
    with pytest.raises(DefinitionMismatch, match="accepted submit"):
        registry._intent(forged, reservation)
    assert registry._intent(intent, reservation) == intent and not registry.roots


@pytest.mark.parametrize("shape", list(TEMPORAL_FLAGS))
def test_actual_deployment_image_turn_recovers_original_approval_and_retires(shape, tmp_path):
    if not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires actual Temporal")
    visits, reports, effects = [], [], []
    options = {
        "providers": {"default": Inspector(visits, shape), "reporter": Reporter(reports, shape)},
        "tools": fixture([], effects)[1],
        "enable_sessions": True,
        "deployment_sessions": True,
        "enable_vision_deployment_sessions": True,
        **TEMPORAL_FLAGS[shape],
    }

    async def test():
        async with public_system(tmp_path, options=options) as system:
            engine = system.facade(timeout=10)

            def expect_root(ref, command_id):
                command_id = "ralf-session-run:" + digest([ref.key.to_dict(), command_id])
                run_id = root_run_id(system.policy.deployment_id, asdict(system.scope), command_id)
                system.targets.add(run_id)
                return run_id

            async with system.worker():
                async with r.Runtime.from_temporal(engine) as runtime:
                    session = await runtime.open_session(
                        definition(shape), "photos", command_id="open"
                    )
                    ref = session.ref
                    coordinator = workflow_id(ref.key)
                    system.targets.add(coordinator)
                    expected = expect_root(ref, "image")
                    turn = await session.submit(vision(), command_id="image")
                    assert turn.ref.run_id == expected and turn.turn.turn_seq == 1
                    pending = await pause(turn, 30)
                    assert visits == ["image"] and not effects
                    await system.count(1)
            async with system.worker():
                async with r.Runtime.from_temporal(engine) as runtime:
                    session = await runtime.aattach_session(ref)
                    resumed = await session.submit(vision(), command_id="image")
                    assert (
                        resumed.ref == turn.ref
                        and resumed.turn == turn.turn
                        and resumed.receipt == turn.receipt
                    )
                    with pytest.raises(IdempotencyConflict):
                        await session.submit(altered_image(), command_id="image")
                    assert await resumed.pending() == [pending]
                    owner = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
                    args = pending["action_id"], pending["digest"]
                    approval = await owner.approve(*args, command_id="approve")
                    assert approval == await owner.approve(*args, command_id="approve")
                    first = (await resumed.wait(wait_timeout=45, terminal_only=True)).snapshot
                    assert (first.state, first.result) == ("succeeded", "inspected"), first
                    await _eventually(session.status, lambda status: not status.busy, seconds=45)
                    await system.count(0)
                    expected = expect_root(ref, "followup")
                    next_turn = await session.submit(FOLLOWUP, command_id="followup")
                    assert next_turn.ref.run_id == expected and next_turn.turn.turn_seq == 2
                    done = (await next_turn.wait(wait_timeout=45, terminal_only=True)).snapshot
                    assert (done.state, done.result) == ("succeeded", "followup"), done
                    await _eventually(session.status, lambda status: not status.busy, seconds=45)
                    await system.count(0)
                    assert (
                        await session.submit(vision(), command_id="image")
                    ).receipt == turn.receipt
                    assert [turn.turn_seq for turn in await session.turns()] == [1, 2]
                    assert visits == ["image", "image", "followup"] and len(effects) == 1
                    assert reports == ([] if shape == "native" else ["inspected", "followup"])
                    assert image().data not in str(await resumed.events())
                    if shape in {"native", "team"}:
                        ids = {
                            "session": coordinator,
                            "image": turn.ref.run_id,
                            "followup": next_turn.ref.run_id,
                        }
                        if owner.ref.run_id != turn.ref.run_id:
                            ids["owner"] = owner.ref.run_id
                        for name, run_id in ids.items():
                            history = await system.client.get_workflow_handle(
                                run_id
                            ).fetch_history()
                            (tmp_path / f"{name}.json").write_text(
                                history.to_json(), encoding="utf-8"
                            )

    asyncio.run(asyncio.wait_for(test(), 180))
