"""Per-record graphs retain managed execution and the original sink checkpoint."""

import asyncio
import os

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_graph_shared_state import pause
from .test_record_stream import Sink, Source, approved, pending_count


class Normalize:
    identity = {"kind": "test-stream-normalize", "version": "1"}

    def __init__(self, observed):
        self.observed = observed

    async def execute(self, input, config, context):
        self.observed.append(("normalize", input["id"], context.effect_key))
        return input["value"] + config["offset"]


class Format:
    identity = {"kind": "test-stream-format", "version": "1"}

    def __init__(self, observed):
        self.observed = observed

    async def execute(self, input, config, context):
        self.observed.append(("format", input["id"], context.effect_key))
        return {"record": input["id"], "amount": input["value"] * 2}


def record_id():
    return r.ValueRef(path=("id",))


def operator_graph(*, final="format", id_binding=None, count=None):
    first = r.GraphNode("normalized", executor="normalize", config={"offset": 10})
    if count is None:
        nodes = (
            first,
            r.GraphNode(
                "formatted",
                executor=final,
                depends_on=("normalized",),
                input=r.InputMap({"id": record_id(), "value": r.ValueRef("normalized")}),
            ),
        )
    else:
        nodes = (first,) + tuple(
            r.GraphNode(f"step-{i}", executor="normalize", config={"offset": 10})
            for i in range(count - 1)
        )
    return r.GraphWorkflowSpec(
        "order-transform",
        nodes,
        output=r.InputMap(
            {
                "id": record_id() if id_binding is None else id_binding,
                "value": r.ValueRef(nodes[-1].id),
            }
        ),
    )


def assembly(
    reads,
    stages,
    writes,
    *,
    page_size=1,
    max_pages=2,
    max_windows=None,
    approval=True,
    operator=None,
    include_writer=False,
):
    registry = r.NodeExecutorRegistry()
    entries = [
        ("read", "read_only", 1, Source(reads)),
        ("normalize", "read_only", 2, Normalize(stages)),
        ("format", "read_only", 3, Format(stages)),
        ("apply", "read_only", 1, Sink(writes)),
    ]
    if include_writer:
        entries.append(("mutate", "idempotent_write", 1, Sink(writes)))
    for name, effect, cost, handler in entries:
        registry.register(
            r.NodeExecutorSpec(
                name, name, effect, cost=cost, requires_approval=name == "apply" and approval
            ),
            handler,
        )
    policy = r.RecordStreamPolicy(
        page_size=page_size, max_pages=max_pages, max_windows=max_windows, operator_graphs=True
    )
    flow = policy.workflow(
        "order-stream",
        registry,
        source="read",
        operator=operator_graph() if operator is None else operator,
        sink="apply",
    )
    return flow, {
        "providers": {},
        "tools": r.ToolRegistry(),
        "workflow_executors": registry,
        "planners": {"record-stream": policy},
        "plan_verifiers": {"record-stream": policy},
    }


@pytest.mark.parametrize(
    "graph,reason",
    [
        (operator_graph(final="mutate"), "read-only"),
        (operator_graph(id_binding=r.Literal("forged")), "original record ID"),
    ],
)
def test_operator_graph_refuses_write_nodes_and_reassigned_record_ids(graph, reason):
    with pytest.raises(ValidationError, match=reason):
        assembly([], [], [], operator=graph, include_writer=True)


def test_operator_graph_accounts_for_nested_runs_before_accepting_bounds():
    with pytest.raises(ValidationError, match="Run tree"):
        assembly([], [], [], page_size=32, max_pages=3, operator=operator_graph(count=64))


@pytest.mark.parametrize(
    "scenario,reason",
    [
        ("input_id", "original record ID"),
        ("budget", "child credit allowance"),
        ("effect", "read-only"),
        ("unselected", "requires operator_graphs"),
    ],
)
def test_original_authority_rejects_invalid_serialized_operator_graph(tmp_path, scenario, reason):
    flow, resources = assembly([], [], [], include_writer=True)
    value = flow.to_dict()
    if scenario == "input_id":
        value["members"]["operator"] = operator_graph(id_binding=r.Literal("forged")).to_dict()
    elif scenario == "budget":
        value["child_budget"] = 4
    elif scenario == "effect":
        value["members"]["operator"] = operator_graph(final="mutate").to_dict()
    else:
        policy = r.RecordStreamPolicy(page_size=1, max_pages=2)
        resources["planners"] = resources["plan_verifiers"] = {"record-stream": policy}

    with r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources) as engine:
        with pytest.raises(ValidationError, match=reason):
            engine.submit(
                r.DynamicWorkflowSpec.from_dict(value), {}, command_id="invalid", budget=20
            )


def test_operator_graph_policy_config_keeps_original_policy_identity():
    assert r.RecordStreamPolicy().identity == r.RecordStreamPolicy(operator_graphs=False).identity
    selected = r.RecordStreamPolicy(operator_graphs=True)
    assert selected.identity["operator_graphs"] is True
    for role in ("planners", "plan_verifiers"):
        factory, config = r.ComponentRegistry().prepare(
            role, {"adapter": "record-stream", "config": {"operator_graphs": True}}
        )
        assert factory(config, None)["record-stream"].identity == selected.identity
    with pytest.raises(ValidationError, match="boolean"):
        r.RecordStreamPolicy(operator_graphs=1)


def test_operator_graph_consumes_all_stages_and_preserves_cursor_on_reopen(tmp_path):
    reads, stages, writes = [], [], []
    flow, resources = assembly(reads, stages, writes, max_pages=1, max_windows=2)
    assert flow.child_budget == 15

    def host():
        return r.Runtime(
            r.LocalEngine(r.SQLiteStore(tmp_path / "stream.sqlite"), **resources),
            owned=True,
        )

    async def run():
        async with host() as runtime:
            original = await runtime.submit(flow, {}, command_id="stream", budget=30)
            item = await pause(original, 15)
            assert reads == [None] and writes == []
            assert [row[:2] for row in stages] == [("normalize", "a"), ("format", "a")]
        async with host() as runtime:
            resumed = await runtime.submit(flow, {}, command_id="stream", budget=30)
            assert (resumed.ref, resumed.receipt) == (original.ref, original.receipt)
            assert await resumed.pending() == [item]
            await approved(runtime, item)
            (next_item,) = await pending_count(resumed, 1, state="waiting_approval")
            await approved(runtime, next_item)
            done = (await resumed.wait(wait_timeout=15, terminal_only=True)).snapshot
            assert done.state == "succeeded", done
            assert done.result == {
                "windows": 2,
                "pages": 2,
                "records": 2,
                "closed": False,
                "next_cursor": "2",
            }
        assert reads == [None, "1"]
        assert [row[0] for row in writes] == [
            {"id": "a", "value": {"record": "a", "amount": 20}},
            {"id": "b", "value": {"record": "b", "amount": 22}},
        ]
        assert [row[:2] for row in stages] == [
            ("normalize", "a"),
            ("format", "a"),
            ("normalize", "b"),
            ("format", "b"),
        ]
        assert len({key for _, _, key in stages}) == len(stages)

    asyncio.run(asyncio.wait_for(run(), 70))


def test_temporal_operator_graph_resumes_original_sink_without_reprocessing(tmp_path):
    from .test_temporal_workflow_node_sessions import host

    if not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires an actual local Temporal service")
    reads, stages, writes = [], [], []
    definition, resources = assembly(reads, stages, writes, max_pages=1)

    async def run():
        async with host(tmp_path, "plain", resources) as (client, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                original = await runtime.submit(definition, {}, command_id="stream", budget=15)
                pending = await pause(original, 35)
                assert reads == [None] and not writes
                assert [row[:2] for row in stages] == [("normalize", "a"), ("format", "a")]
                before = tuple(stages)
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                resumed = await runtime.submit(definition, {}, command_id="stream", budget=15)
                assert (resumed.ref, resumed.receipt) == (original.ref, original.receipt)
                assert await resumed.pending() == [pending]
                await approved(runtime, pending)
                done = (await resumed.wait(wait_timeout=35, terminal_only=True)).snapshot
                assert done.state == "succeeded", done
                assert done.result == {
                    "pages": 1,
                    "records": 1,
                    "closed": False,
                    "next_cursor": "1",
                }
                assert tuple(stages) == before
                assert len(writes) == 1 and writes[0][0]["value"] == {"record": "a", "amount": 20}
                for name, workflow_ref in (
                    ("root", resumed.ref),
                    ("node", r.RunRef.from_dict(pending["ref"])),
                ):
                    history = await client.get_workflow_handle(workflow_ref.run_id).fetch_history()
                    (tmp_path / f"{name}.json").write_text(history.to_json(), encoding="utf-8")
                    await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 120))
