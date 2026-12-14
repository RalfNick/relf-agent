"""Graph-level output Schema failures follow settled read-only alternatives."""

import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r

INVALID = "wrong output shape"
SCHEMA = {"type": "integer"}
FAILURE = {"node_id": "primary", "code": "validation_error"}
CASES = [
    ("static-fallback", 1),
    ("static-quorum", 1),
    ("dynamic-quorum", 1),
    ("static-quorum", 2),
    ("dynamic-quorum", 2),
]


class FixedProvider:
    def __init__(self, name, value, visits):
        self.identity = {"kind": "node-output-route-fixture", "name": name}
        self.value = value
        self.visits = visits

    async def complete(self, messages, tools):
        assert not tools
        self.visits.append(self.identity["name"])
        if self.identity["name"] == "join":
            return r.ModelResponse(output=json.loads(messages[-1]["content"]))
        return r.ModelResponse(output=self.value)


class FixedPlanner:
    def __init__(self, minimum):
        self.minimum = minimum
        self.identity = {"kind": "node-output-quorum-fixture", "version": "1", "minimum": minimum}

    async def plan(self, request, caller):
        return r.DAGProposal(
            [
                r.DAGNode("primary", "primary", output_schema=SCHEMA),
                r.DAGNode("alternate", "alternate", output_schema=SCHEMA),
                r.DAGNode(
                    "join",
                    "join",
                    depends_on=("primary", "alternate"),
                    min_successes=self.minimum,
                    input=r.ValueRef("$join"),
                ),
            ],
            output=r.ValueRef("join"),
        )


def case(shape, minimum):
    visits = []
    primary = r.AgentSpec("primary", "Produce invalid output", provider="primary")
    alternate = r.AgentSpec("alternate", "Produce valid output", provider="alternate")
    join = r.AgentSpec("join", "Return input", provider="join")
    providers = {
        name: FixedProvider(name, value, visits)
        for name, value in (("primary", INVALID), ("alternate", 7), ("join", None))
    }
    options = {"providers": providers, "tools": r.ToolRegistry()}
    if shape == "dynamic-quorum":
        options["planners"] = {"fixture": FixedPlanner(minimum)}
        return (
            r.DynamicWorkflowSpec(
                "quorum-dag",
                {"primary": primary, "alternate": alternate, "join": join},
                planner="fixture",
                plan_mode="dag",
                max_concurrency=2,
            ),
            options,
            visits,
            {"alternate": 7},
        )
    nodes = [r.GraphNode("primary", agent=primary, output_schema=SCHEMA)]
    if shape == "static-fallback":
        nodes.append(
            r.GraphNode(
                "join",
                agent=join,
                depends_on=("primary",),
                on_failure_of="primary",
                input=r.ValueRef("$failure"),
            )
        )
        result = FAILURE
    else:
        nodes.extend(
            [
                r.GraphNode("alternate", agent=alternate, output_schema=SCHEMA),
                r.GraphNode(
                    "join",
                    agent=join,
                    depends_on=("primary", "alternate"),
                    min_successes=minimum,
                    input=r.ValueRef("$join"),
                ),
            ]
        )
        result = {"alternate": 7}
    return (
        r.GraphWorkflowSpec(
            shape,
            nodes,
            output=r.ValueRef("join"),
            max_concurrency=1 if shape == "static-fallback" else 2,
        ),
        options,
        visits,
        result,
    )


def check(snapshot, visits, expected, minimum):
    if minimum == 2:
        assert snapshot.state == "failed" and snapshot.error["code"] == "validation_error"
        assert visits.count("primary") == 1 and "join" not in visits
        return
    assert snapshot.state == "succeeded" and snapshot.result == expected, snapshot.error
    assert visits.count("primary") == visits.count("join") == 1
    assert visits.count("alternate") == int(expected != FAILURE)


@pytest.mark.parametrize(("shape", "minimum"), CASES)
def test_local_invalid_node_output_is_rejected_before_fallback_or_quorum(tmp_path, shape, minimum):
    async def run():
        definition, options, visits, expected = case(shape, minimum)
        with r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **options) as engine:
            receipt = engine.submit(definition, {}, command_id="go")
            done = await engine.drive(receipt.run_id)
            check(done, visits, expected, minimum)
            if shape == "dynamic-quorum":
                state = engine.store.run(receipt.run_id)["orchestration"]
                assert state["dag"]["nodes"]["primary"]["state"] == "failed"
                assert INVALID not in state["results"].values()
                point = engine.node_checkpoint(receipt.run_id, "primary", plan_revision=0)
                assert point.transitions[0].state == "failed"
                assert "primary" not in point.result_digests
            else:
                point = engine.node_checkpoint(receipt.run_id, "primary")
                assert point.transitions[0].state == "failed"
                assert "primary" not in point.result_digests

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize(("shape", "minimum"), CASES)
def test_temporal_invalid_node_output_is_rejected_before_fallback_or_quorum(
    tmp_path, shape, minimum
):
    from temporalio.client import Client

    async def run():
        definition, options, visits, expected = case(shape, minimum)
        execution = r.TemporalRuntime(**options)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "output-route-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("output-route", queue),
            activity_timeout=4,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.submit(definition, {}, command_id="go")
                    done = (await handle.wait(wait_timeout=15, terminal_only=True)).snapshot
                    check(done, visits, expected, minimum)
                    info = (await handle.diagnostics()).workflow
                    assert info["dag"]["nodes"]["primary"]["state"] == "failed"
                    assert info["dag"]["nodes"]["primary"].get("result") is None
                    child = next(c for c in info["children"] if c["member"] == "primary")
                    assert child["state"] == "succeeded" and child["settled"]
                    assert (await engine.status(child["run_id"])).result == INVALID
                    if shape == "dynamic-quorum":
                        point = await handle.node_checkpoint("primary", plan_revision=0)
                        assert point.transitions[0].state == "failed"
                        assert point.transitions[0].child_run_id == child["run_id"]
                        assert "primary" not in point.result_digests
                    else:
                        point = await handle.node_checkpoint("primary")
                        assert point.transitions[0].state == "failed"
                        assert point.transitions[0].child_run_id == child["run_id"]
                        assert "primary" not in point.result_digests
                    for name, identity in (
                        ("parent", handle.ref.run_id),
                        ("child", child["run_id"]),
                    ):
                        history = await client.get_workflow_handle(identity).fetch_history()
                        (tmp_path / f"routed-schema-{name}.json").write_text(history.to_json())
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 35))
