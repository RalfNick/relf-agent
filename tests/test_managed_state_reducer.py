"""Custom Python state reduction uses the original managed node contract."""

import asyncio
import json
import os
import threading
from dataclasses import asdict
from uuid import uuid4

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError

_FOLDS = []
_ENTERED = threading.Event()
_RELEASE = threading.Event()


def apply_update(current, incoming):
    _FOLDS.append((current["trace"], incoming))
    return {
        "trace": current["trace"] + [incoming],
        "score": 2 * current["score"] + incoming,
    }


def different_update(current, incoming):
    pytest.fail("A replaced reducer must not execute")


def blocking_update(current, incoming):
    _ENTERED.set()
    assert _RELEASE.wait(timeout=5)
    return incoming


def context():
    return r.InvocationContext(r.Scope(), "run", "action", "attempt", "effect", "epoch")


def reducer_nodes(function=apply_update, *, approval=True):
    nodes = r.NodeExecutorRegistry()
    r.register_state_reducer(
        nodes, function, name="score-reducer", field="score", requires_approval=approval
    )
    return nodes


class ScoreProvider:
    def __init__(self, score):
        self.score = score
        self.identity = {"kind": "score-fixture", "version": "1", "value": score}

    async def complete(self, messages, tools):
        return r.ModelResponse({"score": self.score})


def providers():
    return {"first": ScoreProvider(2), "second": ScoreProvider(3)}


def graph():
    return r.GraphWorkflowSpec(
        "scoring",
        [
            r.GraphNode("first", agent=r.AgentSpec("first", "Score", provider="first")),
            r.GraphNode("second", agent=r.AgentSpec("second", "Score", provider="second")),
            r.state_reducer_node(
                "fold", executor="score-reducer", field="score", sources=("second", "first")
            ),
        ],
        state=r.GraphState(
            {"score": "replace"},
            {"score": {"trace": [], "score": 1}},
            overwrite_fields=("score",),
        ),
        max_concurrency=2,
    )


def test_registration_and_definition_round_trip():
    spec = graph()
    assert r.GraphWorkflowSpec.from_dict(spec.to_dict()).to_dict() == spec.to_dict()
    assert spec.nodes[-1].writes_state and spec.nodes[-1].depends_on == ("second", "first")
    registered = reducer_nodes().get("score-reducer")
    other = reducer_nodes(different_update).get("score-reducer")
    assert registered.manifest["component"] != other.manifest["component"]
    assert registered.spec.effect == "read_only" and registered.spec.requires_approval


def test_reducer_field_requires_explicit_overwrite_before_dispatch(tmp_path):
    value = graph().to_dict()
    value["state"].pop("overwrite_fields")
    no_grant = r.GraphWorkflowSpec.from_dict(value)
    with r.LocalEngine(
        r.SQLiteStore(tmp_path / "disabled.sqlite"),
        providers=providers(),
        tools=r.ToolRegistry(),
        workflow_executors=reducer_nodes(),
    ) as engine:
        with pytest.raises(ValidationError, match="reducer.*overwrite"):
            engine.submit(no_grant, {}, command_id="run")


@pytest.mark.parametrize("sources", [(), ("first", "first"), "first"])
def test_reducer_node_demands_explicit_unique_dependencies(sources):
    with pytest.raises(ValidationError, match="reducer"):
        r.state_reducer_node("fold", executor="score-reducer", field="score", sources=sources)


def test_reducer_rejects_wrong_signature_and_deferred_functions():
    async def deferred(current, incoming):
        return incoming

    for function in (lambda current: current, deferred, None):
        with pytest.raises(ValidationError, match="reducer"):
            reducer_nodes(function)


def test_cancel_waits_until_original_worker_thread_exits():
    component = reducer_nodes(blocking_update).get("score-reducer").component
    _ENTERED.clear()
    _RELEASE.clear()

    async def run():
        task = asyncio.create_task(
            component.execute({"field": "score", "current": 0, "updates": [1]}, {}, context())
        )
        try:
            assert await asyncio.to_thread(_ENTERED.wait, 5)
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            _RELEASE.set()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(run())


def test_temporal_preflight_rejects_a_reducer_without_original_field_grant():
    pytest.importorskip("temporalio")
    from relf_agent.temporal_state import validate_request
    from relf_agent.types import submission_request

    runtime = r.TemporalRuntime(
        providers=providers(), tools=r.ToolRegistry(), workflow_executors=reducer_nodes()
    )
    value = graph().to_dict()
    value["state"].pop("overwrite_fields")
    request = submission_request(r.GraphWorkflowSpec.from_dict(value), {}, budget=8)
    with pytest.raises(ValidationError, match="reducer.*overwrite"):
        validate_request(request, runtime.orchestration_release)


def test_local_original_hold_restore_and_read_only_checkpoint(tmp_path):
    _FOLDS.clear()
    path = tmp_path / "runs.sqlite"

    def engine(function=apply_update):
        return r.LocalEngine(
            r.SQLiteStore(path),
            providers=providers(),
            tools=r.ToolRegistry(),
            workflow_executors=reducer_nodes(function),
        )

    with engine() as original:
        handle = original.submit(graph(), {}, budget=8, command_id="run")
        pending = asyncio.run(original.drive(handle.run_id)).pending[0]
        assert not _FOLDS
        assert pending["arguments"]["input"] == {
            "field": "score",
            "current": {"trace": [], "score": 1},
            "updates": [3, 2],
        }
    with engine(different_update) as changed:
        with pytest.raises(DefinitionMismatch):
            asyncio.run(changed.drive(handle.run_id))
        assert not _FOLDS
    with engine() as restarted:
        receipt = restarted.approve(
            handle.run_id, pending["action_id"], pending["digest"], command_id="approve"
        )
        assert receipt == restarted.approve(
            handle.run_id, pending["action_id"], pending["digest"], command_id="approve"
        )
        result = asyncio.run(restarted.drive(handle.run_id))
        assert result.state == "succeeded", result
        assert result.result == {"score": {"trace": [3, 2], "score": 12}}
    with engine() as recovered:
        point = recovered.node_checkpoint(handle.run_id, "fold")
        assert point.graph_state == result.result
        assert asyncio.run(recovered.drive(handle.run_id)) == result
    assert _FOLDS == [([], 3), ([3], 2)]


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_original_reducer_approval_worker_change_and_history(tmp_path):
    from temporalio.client import Client

    _FOLDS.clear()

    def runtime():
        return r.TemporalRuntime(
            providers=providers(),
            tools=r.ToolRegistry(),
            workflow_executors=reducer_nodes(),
        )

    async def run():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = f"managed-reducer-{uuid4().hex}"
        execution = runtime()

        def engine():
            return r.TemporalEngine(
                client,
                task_queue=queue,
                scope=r.Scope("managed-reducer", queue),
                release=execution.orchestration_release,
                activity_timeout=10,
            )

        async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
            async with r.Runtime.from_temporal(engine()) as host:
                # Temporal reserves up to eight credits for each active child.
                handle = await host.create_agent(graph()).submit({}, command_id="run", budget=24)
                status = await handle.wait_for_control(wait_timeout=25)
                if len(status.controls) != 1:
                    details = await handle.diagnostics()
                    (tmp_path / "diagnostics.json").write_text(
                        json.dumps(asdict(details), default=str), encoding="utf-8"
                    )
                assert len(status.controls) == 1, status.snapshot.error
                (pending,) = status.controls
                ref = handle.ref
                assert not _FOLDS
        async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime()):
            async with r.Runtime.from_temporal(engine()) as host:
                handle = await host.aattach(ref)
                child = await host.aattach(r.RunRef.from_dict(pending["ref"]))
                arguments = pending["action_id"], pending["digest"]
                receipt = await child.approve(*arguments, command_id="approve")
                assert await child.approve(*arguments, command_id="approve") == receipt
                result = (await handle.wait(wait_timeout=25, terminal_only=True)).snapshot
                assert result.state == "succeeded", result
                assert result.result == {"score": {"trace": [3, 2], "score": 12}}
                assert (await handle.node_checkpoint("fold")).graph_state == result.result
                run_ids = (handle.ref.run_id, child.ref.run_id)
                for index, run_id in enumerate(run_ids):
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"history-{index}.json").write_text(
                        history.to_json(), encoding="utf-8"
                    )
                    await r.replay_temporal_history(history, namespace=client.namespace)
        assert _FOLDS == [([], 3), ([3], 2)]

    asyncio.run(asyncio.wait_for(run(), 85))
