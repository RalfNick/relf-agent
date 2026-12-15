"""Parent gates verify the admitted result of a recovered branch."""

import asyncio
import json
import os
import uuid
from contextlib import aclosing

import pytest

import relf_agent as r

PUBLIC = {"verified": True}
FALLBACK_RAW = {**PUBLIC, "private": "synthetic-backup-receipt"}
PRIMARY_RAW = {"private": "synthetic-unaccepted-primary"}
FAILURE = {"node_id": "primary", "code": "validation_error"}


class Primary:
    def __init__(self, empty):
        self.empty = empty
        self.identity = {"kind": "recovered-evidence-primary", "empty": empty}

    async def complete(self, messages, tools):
        if not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=[r.ToolCall("preview", {}, "read")])
        return r.ModelResponse() if self.empty else r.ModelResponse(output="not an integer")


class Join:
    identity = {"kind": "recovered-evidence-join", "version": "1"}

    async def complete(self, messages, tools):
        assert not tools
        result = json.loads(messages[-1]["content"])
        assert result == {"rescue": PUBLIC}
        return r.ModelResponse(output=result["rescue"])


class Planner:
    identity = {"kind": "recovered-evidence-planner", "version": "1"}

    async def plan(self, request, caller):
        return r.DAGProposal(
            [
                r.DAGNode("primary", "primary", output_schema={"type": "integer"}),
                r.DAGNode(
                    "rescue",
                    "rescue",
                    depends_on=("primary",),
                    on_failure_of="primary",
                    input=r.ValueRef("$failure"),
                ),
            ],
            output=r.ValueRef("rescue"),
        )


class Gate:
    def __init__(self, path, seen):
        self.path, self.seen = path, seen
        self.identity = {"kind": "recovered-evidence-gate", "version": "1", "path": path}

    def verify(self, request):
        self.seen.append(request.to_dict())
        (receipt,) = request.receipts
        assert receipt["tool"] == "recover" and receipt["member_path"] == self.path
        assert receipt["arguments"] == FAILURE and receipt["result"] == PUBLIC
        assert receipt["receipt"] and receipt["effect_key"] and not receipt["consumed_by"]
        assert request.candidate == PUBLIC
        return r.ParentCompletionVerdict("accept", evidence_ids=[receipt["id"]])


def case(shape, calls, seen, entered):
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only")
    async def preview():
        calls.append("primary")
        entered.set()
        return PRIMARY_RAW

    @tools.tool(effect="read_only", requires_approval=True)
    async def recover(node_id: str, code: str):
        assert {"node_id": node_id, "code": code} == FAILURE
        calls.append("rescue")
        return FALLBACK_RAW

    tools.project_output(
        "recover",
        r.ToolOutputPolicy(projection=r.InputMap({"verified": r.ValueRef(path=("verified",))})),
    )
    primary = r.AgentSpec("primary", "Check the request.", tools=("preview",))
    options = {"providers": {"default": Primary(shape == "dynamic-team")}, "tools": tools}
    if shape == "quorum-team":
        options["providers"]["join"] = Join()
        graph = r.GraphWorkflowSpec(
            "business-quorum",
            [
                r.GraphNode("primary", agent=primary, output_schema={"type": "integer"}),
                r.GraphNode("rescue", tool="recover", input=r.Literal(FAILURE)),
                r.GraphNode(
                    "join",
                    agent=r.AgentSpec("join", "Return the adopted result.", provider="join"),
                    input=r.ValueRef("$join"),
                    depends_on=("primary", "rescue"),
                    min_successes=1,
                ),
            ],
            output=r.ValueRef("join"),
            max_concurrency=2,
        )
        definition = r.TeamSpec(
            "verify", {"business": graph}, completion_policy="guard", child_budget=12
        )
        path = ["business", "rescue"]
    elif shape == "static-team":
        graph = r.GraphWorkflowSpec(
            "business",
            [
                r.GraphNode("primary", agent=primary, output_schema={"type": "integer"}),
                r.GraphNode(
                    "rescue",
                    tool="recover",
                    depends_on=("primary",),
                    on_failure_of="primary",
                    input=r.ValueRef("$failure"),
                ),
            ],
            output=r.ValueRef("rescue"),
        )
        definition = r.TeamSpec(
            "verify", {"business": graph}, completion_policy="guard", child_budget=8
        )
        path = ["business", "rescue"]
    else:
        graph = r.GraphWorkflowSpec(
            "recovery",
            [r.GraphNode("read", tool="recover")],
            output=r.ValueRef("read"),
        )
        plan = r.DynamicWorkflowSpec(
            "business",
            {"primary": primary, "rescue": graph},
            plan_mode="dag",
            planner="fixture",
            child_budget=4,
            completion_policy="guard" if shape == "dynamic-root" else None,
        )
        definition = (
            plan
            if shape == "dynamic-root"
            else r.TeamSpec(
                "verify",
                {"business": plan},
                completion_policy="guard",
                child_budget=12,
            )
        )
        path = ["rescue", "read"] if shape == "dynamic-root" else ["business", "rescue", "read"]
        options["planners"] = {"fixture": Planner()}
    options["parent_completion_policies"] = {"guard": r.ParentCompletionPolicy(Gate(path, seen))}
    return definition, options


async def business_handle(host, handle, shape):
    if shape == "dynamic-root":
        return handle
    info = await handle.diagnostics()
    child = next(call for call in info.workflow["children"] if call["member"] == "business")
    return await host.aattach(await host.areference(child["run_id"]))


async def node_updates(handle, after=0):
    async with aclosing(handle.stream_updates(after=after, follow=False, page_size=3)) as stream:
        nodes = []
        async for event in stream:
            nodes.extend(event.workflow_nodes)
        return nodes, stream.cursor


async def start(host, definition, calls, entered, shape):
    handle = await host.submit(definition, {}, budget=32, command_id="go")
    waiting = await handle.wait_for_control(wait_timeout=14)
    assert len(waiting.controls) == 1, waiting.snapshot.error
    (pending,) = waiting.controls
    assert pending["arguments"] == FAILURE
    await asyncio.wait_for(entered.wait(), 10)
    assert calls == ["primary"]
    business = await business_handle(host, handle, shape)

    async def observed_approval():
        while True:
            progress = await business.workflow_progress()
            rescue = next(node for node in progress.nodes if node.node_id == "rescue")
            if rescue.state == "waiting_approval":
                return progress, rescue
            await asyncio.sleep(0.05)

    progress, rescue = await asyncio.wait_for(observed_approval(), 6)
    assert progress.kind == ("dynamic" if shape.startswith("dynamic") else "graph")
    assert progress.run_id == business.ref.run_id and progress.schema_version == 1
    assert rescue.owner_run_id is not None
    if not shape.startswith("dynamic"):
        assert rescue.owner_run_id == pending["ref"]["run_id"]
    assert calls == ["primary"]
    before, cursor = await node_updates(business)
    assert sum(node.node_id == "rescue" and node.state == "scheduled" for node in before) == 1
    assert not any(node.node_id == "rescue" and node.state == "completed" for node in before)
    return handle.ref, pending, before, cursor.token


async def finish(host, ref, pending, calls, seen, shape, prefix, cursor):
    handle = await host.aattach(ref)
    assert await handle.pending() == [pending]
    business = await business_handle(host, handle, shape)
    before = await business.workflow_progress()
    owner = await host.aattach(r.RunRef.from_dict(pending["ref"]))
    args = pending["action_id"], pending["digest"]
    receipt = await owner.approve(*args, command_id="approve-original")
    assert receipt == await owner.approve(*args, command_id="approve-original")
    done = (await handle.wait(wait_timeout=15, terminal_only=True)).snapshot
    assert (done.state, done.result) == ("succeeded", PUBLIC), done.error
    assert calls == ["primary", "rescue"] and len(seen) == 1
    (tool,) = seen[0]["receipts"]
    assert tool["action_id"] == args[0] and tool["result"] == PUBLIC
    after = await business.workflow_progress()
    nodes = {node.node_id: node for node in after.nodes}
    assert after.state == "succeeded" and after.state_revision > before.state_revision
    assert after.plan_revision == before.plan_revision
    assert nodes["primary"].state == "failed"
    assert nodes["rescue"].state == "completed"
    if shape == "quorum-team":
        assert nodes["join"].dependencies == ("primary", "rescue")
        assert nodes["join"].selected_dependencies == ("rescue",)
    else:
        assert nodes["rescue"].failure_source == "primary"
        assert nodes["rescue"].selected_dependencies == ("primary",)
    output = json.dumps(after.to_dict())
    assert PRIMARY_RAW["private"] not in output and FALLBACK_RAW["private"] not in output
    suffix, _ = await node_updates(business, r.EventCursor.from_token(cursor))
    full, _ = await node_updates(business)
    assert prefix + suffix == full
    for name, state in (("primary", "failed"), ("rescue", "completed")):
        rows = [row for row in full if row.node_id == name]
        assert [row.state for row in rows] == ["scheduled", state]
        assert all(row.plan_revision == after.plan_revision for row in rows)
        assert all(row.call_id == nodes[name].call_id for row in rows)
        if nodes[name].call_id is not None:
            assert all(row.child_run_id == nodes[name].owner_run_id for row in rows)
    return owner.ref


@pytest.mark.parametrize("shape", ["static-team", "dynamic-root", "dynamic-team", "quorum-team"])
def test_local_parent_completion_after_recovery_preserves_only_admitted_evidence(tmp_path, shape):
    async def run():
        calls, seen = [], []
        entered = asyncio.Event()
        definition, options = case(shape, calls, seen, entered)
        for first in (True, False):
            engine = r.LocalEngine(r.SQLiteStore(tmp_path / "run.sqlite"), **options)
            async with r.Runtime(engine, owned=True) as host:
                if first:
                    ref, pending, prefix, cursor = await start(
                        host, definition, calls, entered, shape
                    )
                else:
                    await finish(host, ref, pending, calls, seen, shape, prefix, cursor)

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("shape", ["static-team", "dynamic-root", "dynamic-team", "quorum-team"])
def test_temporal_parent_completion_after_recovery_preserves_only_admitted_evidence(
    tmp_path, shape
):
    from temporalio.client import Client

    async def run():
        calls, seen = [], []
        entered = asyncio.Event()
        definition, options = case(shape, calls, seen, entered)
        execution = r.TemporalRuntime(**options, enable_workflow_tools=True)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "recovered-parent-evidence-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("recovered-parent-evidence", queue),
            activity_timeout=4,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    ref, pending, prefix, cursor = await start(
                        host, definition, calls, entered, shape
                    )
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    owner = await finish(host, ref, pending, calls, seen, shape, prefix, cursor)
                    for label, run_ref in (("parent", ref), ("tool", owner)):
                        history = await client.get_workflow_handle(run_ref.run_id).fetch_history()
                        (tmp_path / f"recovered-evidence-{label}.json").write_text(
                            history.to_json()
                        )
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 48))


@pytest.mark.parametrize("fault", ["open", "unrelated", "invalid-code", "valid-output"])
def test_rejected_evidence_requires_the_original_settled_alternative(fault):
    from relf_agent.errors import ValidationError
    from relf_agent.parent_completion_sources import check_rejected, rejected_calls

    plan = {
        "schema_version": 6,
        "nodes": [
            {"id": "primary", "output_schema": {"type": "integer"}},
            {"id": "rescue", "on_failure_of": "primary"},
        ],
    }
    dag = {"plan": plan, "nodes": {"primary": {"state": "failed", "call_id": "original"}}}
    call = {
        "id": "original",
        "settled": fault != "open",
        "call_id": "rescue" if fault == "unrelated" else "primary",
    }
    with pytest.raises(ValidationError):
        node = rejected_calls(dag, [call])["original"]
        if fault == "valid-output":
            check_rejected(node, "succeeded", 7, None)
        else:
            check_rejected(node, "failed", None, {"code": "outcome_unknown"})


def test_workflow_progress_preserves_skip_and_scope(tmp_path):
    from relf_agent.errors import AuthorizationDenied

    async def run():
        graph = r.GraphWorkflowSpec(
            "skip",
            [
                r.GraphNode(
                    "optional",
                    transform="identity",
                    when=r.BranchCondition(r.ValueRef(), "allow"),
                ),
                r.GraphNode(
                    "join",
                    transform="identity",
                    depends_on=("optional",),
                    allow_skipped_dependencies=True,
                ),
            ],
        )
        scope = r.Scope("example", "owner")
        database = tmp_path / "progress.sqlite"
        options = {"providers": {}, "tools": r.ToolRegistry()}
        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(database), scope=scope, **options), owned=True
        ) as host:
            handle = await host.submit(graph, "skip", budget=3, command_id="skip")
            done = await handle.wait(wait_timeout=3, terminal_only=True)
            assert done.snapshot.state == "succeeded"
            progress = await handle.workflow_progress()
            skipped, join = progress.nodes
            assert skipped.state == "skipped"
            assert skipped.selected_dependencies is None and skipped.owner_run_id is None
            assert join.owner_run_id == handle.ref.run_id
            assert join.dependencies == ("optional",) and join.selected_dependencies == ()
            rows, _ = await node_updates(handle)
            assert [(row.node_id, row.state) for row in rows] == [
                ("optional", "skipped"),
                ("join", "scheduled"),
                ("join", "completed"),
            ]
        async with r.Runtime(
            r.LocalEngine(r.SQLiteStore(database), scope=r.Scope("example", "other"), **options),
            owned=True,
        ) as host:
            with pytest.raises(AuthorizationDenied):
                await r.AgentRun(host, handle.ref).workflow_progress()

    asyncio.run(run())
