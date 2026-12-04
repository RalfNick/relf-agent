"""Published tool values flow through model-backed parent verification."""

import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r

from .test_local_parent_completion import Provider, policy, spec

RAW = {"value": 7, "internal": "synthetic-private-measurement"}
PUBLIC = {"value": 7}


def options(effects, provider):
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True)
    async def measure(value: int):
        assert value == RAW["value"]
        effects.append(value)
        return RAW

    tools.project_output(
        "measure", r.ToolOutputPolicy(projection=r.InputMap({"value": r.ValueRef(path=("value",))}))
    )
    return {
        "providers": {"default": provider},
        "tools": tools,
        "parent_completion_policies": {"business": policy(model=True)},
    }


async def open_case(host):
    run = await host.submit(spec("team"), {"value": 7}, command_id="submit", budget=10)
    waiting = await run.wait_for_control(wait_timeout=10)
    (pending,) = waiting.controls
    return run.ref, pending


async def check_case(host, ref, pending, provider, effects):
    run = await host.aattach(ref)
    worker = await host.aattach(r.RunRef.from_dict(pending["ref"]))
    approval = pending["action_id"], pending["digest"]
    receipt = await worker.approve(*approval, command_id="approve")
    assert receipt == await worker.approve(*approval, command_id="approve")
    result = (await run.wait(wait_timeout=12, terminal_only=True)).snapshot
    child = await worker.status()
    (tool,) = [action for action in child.actions if action["kind"] == "tool"]
    assert tool["result"] == RAW and tool["published_result"] == PUBLIC and tool["receipt"]
    assert effects == [7]
    assert result.state == "succeeded" and result.result == PUBLIC, result.error
    assert len(provider.calls) == 3
    assert all(RAW["internal"] not in json.dumps(call) for call in provider.calls)
    (judge,) = [call for call in provider.calls if call[0]["content"] == "judge"]
    frame = json.loads(judge[1]["content"])
    (evidence,) = frame["receipts"]
    assert evidence["result"] == PUBLIC and evidence["consumed_by"]
    return worker.ref


def test_local_parent_verifier_only_receives_published_tool_value_after_reconnect(tmp_path):
    async def run():
        effects, provider = [], Provider()
        for first in (True, False):
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"), **options(effects, provider)
            )
            async with r.Runtime(engine, owned=True) as host:
                if first:
                    ref, approval = await open_case(host)
                else:
                    await check_case(host, ref, approval, provider, effects)

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_parent_verifier_only_receives_published_tool_value_after_reconnect(tmp_path):
    from temporalio.client import Client

    from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history

    async def run():
        effects, provider = [], Provider()
        runtime = r.TemporalRuntime(**options(effects, provider), model_continuation=True)
        queue = "parent-tool-publication-" + uuid.uuid4().hex
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        for first in (True, False):
            engine = TemporalEngine(
                client,
                task_queue=queue,
                release=runtime.orchestration_release,
                scope=r.Scope("parent-tool-publication", queue),
            )
            async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    if first:
                        ref, approval = await open_case(host)
                    else:
                        worker = await check_case(host, ref, approval, provider, effects)
                        for kind, run_ref in (("parent", ref), ("worker", worker)):
                            history = await client.get_workflow_handle(
                                run_ref.run_id
                            ).fetch_history()
                            (tmp_path / f"{kind}-tool-output.json").write_text(history.to_json())
                            await replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 50))


def test_legacy_policy_keeps_its_original_parent_evidence():
    from relf_agent.tool_output_policy import (
        publish_tool_result,
        tool_result_for_consumer,
        tool_result_for_parent,
    )

    descriptor = r.ToolOutputPolicy(
        projection=r.InputMap({"value": r.ValueRef(path=("value",))})
    ).to_dict()
    descriptor["protocol"] = 1
    assert r.ToolOutputPolicy.from_dict(descriptor).to_dict() == descriptor
    action = {"result": RAW}
    manifest = {"config": {"relf_tool_output_policy": descriptor}}
    assert publish_tool_result(action, manifest, RAW) == (PUBLIC, False)
    assert tool_result_for_consumer(action) == PUBLIC
    assert tool_result_for_parent(action) == RAW
    assert "output_policy_protocol" not in action
