"""Worker replacement at the actual approval decision boundary."""

import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.temporal import TemporalEngine, build_temporal_worker, replay_temporal_history

from .test_approval_feedback import FEEDBACK, Provider, register
from .test_temporal_engine import JournalContractFixture

pytestmark = pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)


@pytest.mark.parametrize("nested", [False, True], ids=["native", "team"])
def test_actual_rejection_continues_original_model_after_worker_replacement(tmp_path, nested):
    async def run():
        from temporalio.client import Client

        calls, effects = [], []
        journal = JournalContractFixture()
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "approval-feedback-" + uuid.uuid4().hex
        execution = r.TemporalRuntime(
            providers={"default": Provider(calls)},
            tools=register(effects, feedback=True),
            journal=journal,
        )
        engine = TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("approval-feedback", queue),
            activity_timeout=10,
        )
        spec = r.AgentSpec("writer", "Write", ("write",))
        definition = r.TeamSpec("delegated", {"writer": spec}) if nested else spec
        try:
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(definition).submit("task", command_id="submit")
                    assert (await handle.wait(wait_timeout=20)).snapshot.state == "waiting_approval"
                    (target,) = await handle.pending()
                    owner_ref = r.RunRef.from_dict(target["ref"])
                    ref = handle.ref
            async with build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    owner = await host.aattach(owner_ref)
                    handle = await host.aattach(ref)
                    args = (target["action_id"], target["digest"])
                    receipt = await owner.approve(*args, command_id="deny", approved=False)
                    assert await owner.approve(*args, command_id="deny", approved=False) == receipt
                    snapshot = (await handle.wait(wait_timeout=25, terminal_only=True)).snapshot
                    assert snapshot.state == "succeeded", snapshot.error
                    assert snapshot.result == FEEDBACK
                    owner_status = await owner.status()
                    action = next(a for a in owner_status.actions if a["id"] == args[0])
                    assert action["status"] == "failed" and action["approval_feedback"] is True
                    assert (
                        action["approved"] is False
                        and action["attempts"] == []
                        and "receipt" not in action
                    )
                    assert calls == [[], [("request-0", FEEDBACK)]]
                    assert not effects and not journal.intent and not journal.acknowledged
                    assert (await owner.diagnostics()).budget["spent"] == 2
                    for workflow in {ref.run_id, owner_ref.run_id}:
                        history = await client.get_workflow_handle(workflow).fetch_history()
                        (tmp_path / f"{workflow}.json").write_text(history.to_json())
                        await replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 75))
