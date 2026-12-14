"""The original History query exposes skipped and admitted nodes."""

import asyncio
import json
import os
import uuid
from contextlib import aclosing
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_graph_skip_has_an_event_without_a_child_intent(tmp_path, monkeypatch):
    from temporalio.client import Client

    async def run():
        tools, effects = r.ToolRegistry(), []
        payload = "synthetic-private-payload/" * 4096

        @tools.tool(effect="read_only")
        async def read():
            effects.append("once")
            return {"answer": 7, "details": payload}

        tools.project_output("read", r.ToolOutputPolicy(projection=r.ValueRef(path=("answer",))))

        graph = r.GraphWorkflowSpec(
            "branch",
            [
                r.GraphNode(
                    "optional",
                    tool="read",
                    when=r.BranchCondition(r.ValueRef(), "allow"),
                    input=r.Literal({}),
                ),
                r.GraphNode("actual", tool="read", input=r.Literal({})),
            ],
            output=r.ValueRef("actual"),
        )
        runtime = r.TemporalRuntime(providers={}, tools=tools, enable_workflow_tools=True)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "node-event-skip-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.orchestration_release,
            scope=r.Scope("node-event-skip", queue),
            activity_timeout=4,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.submit(graph, "skip", budget=4, command_id="submit")
                    done = await handle.wait(wait_timeout=14, terminal_only=True)
                    assert done.snapshot.result == 7 and effects == ["once"]
                    async with aclosing(handle.stream_updates(follow=False)) as updates:
                        rows = [
                            (event.cursor.after, row)
                            async for event in updates
                            for row in event.workflow_nodes
                        ]
                    assert [(row.node_id, row.state) for _, row in rows] == [
                        ("optional", "skipped"),
                        ("actual", "scheduled"),
                        ("actual", "completed"),
                    ]
                    (_, skipped), (start, scheduled), (finish, completed) = rows
                    assert start < finish
                    assert skipped.call_id is None and skipped.child_run_id is None
                    assert scheduled.call_id == completed.call_id
                    assert scheduled.child_run_id == completed.child_run_id
                    skip_point = await handle.node_checkpoint("optional")
                    point = await handle.node_checkpoint("actual")
                    assert skip_point.transitions == (skipped,) and skip_point.result_digests == {}
                    assert (
                        point.transitions == (completed,)
                        and point.based_on_revision > skip_point.based_on_revision
                    )
                    assert set(point.result_digests) == {"actual"}
                    assert payload not in json.dumps(point.to_dict())
                    diagnostics = await engine._view(handle.ref.run_id, "diagnostics")
                    assert payload in json.dumps(diagnostics)
                    seen = []
                    query = engine._view

                    async def measure(run_id, kind, **options):
                        response = await query(run_id, kind, **options)
                        seen.append((kind, len(json.dumps(response).encode("utf-8"))))
                        return response

                    with monkeypatch.context() as patch:
                        patch.setattr(engine, "_view", measure)
                        progress = await handle.workflow_progress()
                    assert [(n.node_id, n.state) for n in progress.nodes] == [
                        ("optional", "skipped"),
                        ("actual", "completed"),
                    ]
                    [(kind, wire_bytes)] = seen
                    assert kind == "status" and wire_bytes < 2048
                    full_bytes = len(json.dumps(diagnostics).encode("utf-8"))
                    assert full_bytes > 100_000
                    (tmp_path / "progress-query-bytes.json").write_text(
                        json.dumps({"progress": wire_bytes, "diagnostics": full_bytes})
                    )
                    forged = replace(handle.ref, release_digest="0" * 64)
                    with pytest.raises(DefinitionMismatch):
                        await r.AgentRun(host, forged).workflow_progress()
                    with pytest.raises(DefinitionMismatch):
                        await r.AgentRun(host, forged).node_checkpoint("actual")
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 24))
