"""Historical DAG topology from the original Local and Temporal authorities."""

import asyncio
import json
import os
import uuid
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, DefinitionMismatch, NotFound, ValidationError
from relf_agent.types import digest

_GATE = r.DAGNode("gate", "gate")
_FIRST = r.DAGProposal(
    [_GATE, r.DAGNode("old_tail", "tail", depends_on=("gate",), input=r.Literal("private-task"))]
)
_SECOND = r.DAGProposal(
    [_GATE, r.DAGNode("new_tail", "tail", depends_on=("gate",), input=r.ValueRef("gate"))],
    output=r.ValueRef("new_tail"),
)
_SPEC = r.DynamicWorkflowSpec(
    "investigation",
    {"gate": r.AgentSpec("gate", "Gate", ("record",)), "tail": r.AgentSpec("tail", "Summarize")},
    planner="first",
    plan_mode="dag",
    child_budget=5,
)


class Planner:
    identity = {"kind": "revision-example", "version": "1"}

    async def plan(self, request, caller):
        return _FIRST


class Provider:
    identity = {"kind": "revision-example-provider", "version": "1"}

    async def complete(self, messages, tools):
        if tools and not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=(r.ToolCall("record", {}),))
        return r.ModelResponse(output={"result": "done"})


def components(calls):
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True)
    async def record():
        calls.append("record")
        return "recorded"

    return {"providers": {"default": Provider()}, "tools": tools, "planners": {"first": Planner()}}


async def verify_ref(handle, host):
    forged = replace(handle.ref, release_digest="0" * 64)
    with pytest.raises(DefinitionMismatch):
        await r.AgentRun(host, forged).plan_revision()
    with pytest.raises(ValidationError):
        await handle.plan_revision(True)
    with pytest.raises(NotFound):
        await handle.plan_revision(2)


def test_local_plan_revision_window_expires_without_deleting_original_evidence(tmp_path):
    async def scenario():
        calls = []
        path = tmp_path / "window.sqlite"
        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(path), **components(calls)), owned=True
        ) as host:
            static = r.GraphWorkflowSpec("simple", [r.GraphNode("copy", transform="identity")])
            graph = await host.submit(static, "input", budget=4, command_id="graph")
            assert await graph.plan_revision() is None
            handle = await host.submit(_SPEC, "example", budget=16, command_id="start")
            assert (await handle.wait_for_control(wait_timeout=5)).controls
            for revision in range(33):
                host.engine.patch_plan(
                    handle.ref.run_id,
                    _SECOND,
                    expected_plan_revision=revision,
                    command_id=f"patch-{revision}",
                )
            latest = await handle.plan_revision()
            assert (latest.revision, latest.oldest_available) == (33, 2)
            assert (await handle.plan_revision(2)).revision == 2
            reader = r.SQLiteRunReader(path)
            assert reader.plan_revisions(handle.ref.run_id, None, 2) == (
                latest,
                await handle.plan_revision(2),
            )
            with pytest.raises(NotFound):
                await handle.plan_revision(1)
            with pytest.raises(NotFound):
                reader.plan_revisions(handle.ref.run_id, None, 1)
            assert (await handle.plan_checkpoint(25)).source == "patch"
            assert (await handle.plan_checkpoint()).graph_state_status == "undeclared"
            with pytest.raises(NotFound):
                await handle.plan_checkpoint(24)
            assert (
                host.engine.diagnostics(handle.ref.run_id).workflow["revisions"][0]["plan_revision"]
                == 0
            )
            assert not calls

    asyncio.run(scenario())


async def verify_revisions(handle, original):
    first = await handle.plan_revision(0)
    second = await handle.plan_revision()
    assert first == original
    assert first.run_id == second.run_id == handle.ref.run_id
    assert first.revision == 0 and second.revision == 1
    assert first.oldest_available == second.oldest_available == 0
    assert first.proposal_digest == digest(_FIRST.to_dict())
    assert second.proposal_digest == digest(_SECOND.to_dict())
    assert first.nodes[0] == second.nodes[0]
    assert [(node.node_id, node.member, node.dependencies) for node in first.nodes] == [
        ("gate", "gate", ()),
        ("old_tail", "tail", ("gate",)),
    ]
    assert [(node.node_id, node.member, node.dependencies) for node in second.nodes] == [
        ("gate", "gate", ()),
        ("new_tail", "tail", ("gate",)),
    ]
    assert "private-task" not in json.dumps(first.to_dict())
    preview = r.preview_plan_revision(second, previous=first)
    assert preview["changes"]["added"] == ["new_tail"]
    assert preview["changes"]["removed"] == ["old_tail"]
    assert preview["changes"]["modified"] == []
    assert preview["changes"]["proposal_changed"] is True
    assert "new_tail" in r.preview_mermaid(preview)
    return first, second


def test_local_replaces_pending_node_and_preserves_adopted_plan_after_reopen(tmp_path):
    async def scenario():
        calls = []
        options = components(calls)
        path = tmp_path / "runs.sqlite"
        async with r.Runtime(r.LocalEngine(r.SQLiteStore(path), **options), owned=True) as host:
            handle = await host.submit(_SPEC, "example", budget=16, command_id="start")
            (control,) = (await handle.wait_for_control(wait_timeout=5)).controls
            original = await handle.plan_revision()
            patch = dict(expected_plan_revision=0, command_id="patch")
            receipt = host.engine.patch_plan(handle.ref.run_id, _SECOND, **patch)
            assert host.engine.patch_plan(handle.ref.run_id, _SECOND, **patch) == receipt
            with pytest.raises(ValidationError, match="revision"):
                host.engine.patch_plan(
                    handle.ref.run_id, _SECOND, expected_plan_revision=0, command_id="stale"
                )
            await verify_ref(handle, host)
            assert not calls
        async with r.Runtime(r.LocalEngine(r.SQLiteStore(path), **options), owned=True) as host:
            handle = await host.aattach(handle.ref)
            revisions = await verify_revisions(handle, original)
            assert not calls
            operator = await host.aattach(r.RunRef.from_dict(control["ref"]))
            await operator.approve(control["action_id"], control["digest"], command_id="approve")
            done = await handle.wait(wait_timeout=5, terminal_only=True)
            assert done.snapshot.state == "succeeded" and calls == ["record"]
            assert revisions == await verify_revisions(handle, original)

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_rebuilds_revision_view_after_worker_replacement(tmp_path):
    from temporalio.client import Client

    async def scenario():
        calls = []
        runtime = r.TemporalRuntime(**components(calls))
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "plan-revisions-" + uuid.uuid4().hex
        options = dict(
            task_queue=queue,
            release=runtime.orchestration_release,
            scope=r.Scope("plan-revisions", queue),
            activity_timeout=4,
        )
        engine = r.TemporalEngine(client, **options)
        async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
            async with r.Runtime.from_temporal(engine, owned=True) as host:
                handle = await host.submit(_SPEC, "example", budget=16, command_id="start")
                (control,) = (await handle.wait_for_control(wait_timeout=15)).controls
                original = await handle.plan_revision()
                patch = dict(expected_plan_revision=0, command_id="patch")
                receipt = await engine.patch_plan(handle.ref.run_id, _SECOND, **patch)
                assert await engine.patch_plan(handle.ref.run_id, _SECOND, **patch) == receipt
                with pytest.raises(ValidationError):
                    await engine.patch_plan(
                        handle.ref.run_id, _SECOND, expected_plan_revision=0, command_id="stale"
                    )
                await verify_ref(handle, host)
                foreign = r.TemporalEngine(
                    client, **{**options, "scope": r.Scope("other", "observer")}
                )
                try:
                    with pytest.raises(AuthorizationDenied):
                        await foreign.plan_revision(handle.ref.run_id, 0)
                finally:
                    await foreign.aclose()
                assert not calls
                ref = handle.ref
        engine = r.TemporalEngine(client, **options)
        async with r.build_temporal_worker(client, task_queue=queue, runtime=runtime):
            async with r.Runtime.from_temporal(engine, owned=True) as host:
                handle = await host.aattach(ref)
                revisions = await verify_revisions(handle, original)
                assert not calls
                operator = await host.aattach(r.RunRef.from_dict(control["ref"]))
                await operator.approve(
                    control["action_id"], control["digest"], command_id="approve"
                )
                done = await handle.wait(wait_timeout=15, terminal_only=True)
                assert done.snapshot.state == "succeeded" and calls == ["record"]
                assert revisions == await verify_revisions(handle, original)
                history = await client.get_workflow_handle(ref.run_id).fetch_history()
                (tmp_path / "plan-revisions.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(scenario(), 55))
