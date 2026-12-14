"""Ordered bindings compose the same way in static graphs and dynamic plans."""

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.workflow import decode_binding, encode_binding


def test_nested_array_bindings_round_trip_and_detach_from_original_items():
    source = [r.Literal(None), r.InputMap({"word": r.ValueRef(path=("text",))})]
    array = r.InputList(source)
    source.reverse()
    expected = {
        "kind": "array",
        "items": [encode_binding(r.Literal(None)), encode_binding(source[0])],
    }
    assert encode_binding(array) == expected
    assert decode_binding(expected) == array
    assert encode_binding(r.InputList(())) == {"kind": "array", "items": []}


def test_static_array_resolves_declared_order_null_and_optional_default():
    flow = r.GraphWorkflowSpec(
        "ordered",
        (r.GraphNode("left", transform="identity"), r.GraphNode("right", transform="identity")),
        output=r.InputList(
            (
                r.ValueRef("right"),
                r.InputMap({"result": r.ValueRef("left")}),
                r.ValueRef(path=("missing",), required=False, default=False),
                r.InputList(()),
            )
        ),
    )
    plan = r.StaticWorkflowCompiler().compile(flow)
    states = {
        "left": {"state": "completed", "result": None},
        "right": {"state": "completed", "result": [4]},
    }
    decision = r.StaticWorkflowInterpreter().select(plan, {}, states)
    assert decision.done and decision.result == [[4], {"result": None}, False, []]


def test_node_rejects_nonancestor_hidden_in_array():
    with pytest.raises(ValidationError):
        r.GraphWorkflowSpec(
            "invalid",
            (
                r.GraphNode("read", transform="identity"),
                r.GraphNode(
                    "join",
                    transform="identity",
                    input=r.InputList((r.InputMap({"nested": r.ValueRef("read")}),)),
                ),
            ),
        )


@pytest.mark.parametrize(
    "wire",
    [
        {"kind": "array", "items": None},
        {"kind": "array", "items": ()},
        {"kind": "array", "items": [], "unknown": True},
        {"kind": "array", "items": [{"kind": "literal", "value": 1}] * 257},
    ],
)
def test_wire_rejects_malformed_and_oversized_arrays(wire):
    with pytest.raises(ValidationError):
        decode_binding(wire)


def test_array_and_object_share_depth_and_cycle_checks():
    tree = {"kind": "literal", "value": 0}
    for _ in range(16):
        tree = {"kind": "array", "items": [{"kind": "object", "fields": {"child": tree}}]}
    assert isinstance(decode_binding(tree), r.InputList)
    with pytest.raises(ValidationError):
        decode_binding({"kind": "array", "items": [tree]})
    cycle = {"kind": "array", "items": []}
    cycle["items"].append(cycle)
    with pytest.raises(ValidationError):
        decode_binding(cycle)


def test_compensation_array_requires_the_complete_original_effect():
    from dataclasses import replace

    from .test_workflow_compensation import graph

    original, verify, release = graph().nodes
    complete = replace(release, input=r.InputList((r.ValueRef("$effect"),)))
    flow = r.GraphWorkflowSpec("complete-effect", (original, verify, complete))
    assert r.GraphWorkflowSpec.from_dict(flow.to_dict()).to_dict() == flow.to_dict()

    incomplete = replace(release, input=r.InputList((r.ValueRef("$effect", ("effect_key",)),)))
    with pytest.raises(ValidationError, match="complete confirmed effect"):
        r.GraphWorkflowSpec("incomplete-effect", (original, verify, incomplete))


def ordered_graph():
    return r.GraphWorkflowSpec(
        "ordered-approval",
        (
            r.GraphNode("left", executor="echo", input=r.ValueRef(path=("left",))),
            r.GraphNode("right", executor="echo", input=r.ValueRef(path=("right",))),
            r.GraphNode(
                "collect",
                executor="collect",
                depends_on=("left", "right"),
                input=r.InputList(
                    (r.ValueRef("right"), r.InputMap({"left": r.ValueRef("left")}), r.Literal(None))
                ),
            ),
        ),
        output=r.ValueRef("collect"),
        output_schema={"type": "array", "minItems": 3, "maxItems": 3},
    )


def registry():
    from relf_agent.workflow_executors import IdentityNodeExecutor

    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec("echo", "Echo a value", effect="read_only"), IdentityNodeExecutor()
    )
    nodes.register(
        r.NodeExecutorSpec(
            "collect",
            "Collect an array",
            effect="read_only",
            requires_approval=True,
            input_schema={"type": "array"},
        ),
        IdentityNodeExecutor(),
    )
    return nodes


def test_local_graph_preserves_array_binding_across_reopen(tmp_path):
    import asyncio

    def engine():
        return r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            providers={},
            tools=r.ToolRegistry(),
            workflow_executors=registry(),
        )

    flow = ordered_graph()
    data = {"left": {"answer": 1}, "right": False}
    with engine() as initial:
        receipt = initial.submit(flow, data, command_id="run", budget=4)
        first = asyncio.run(initial.drive(receipt.run_id))
        assert first.state == "waiting_approval", first
        pending = first.pending[0]

    with engine() as resumed:
        assert resumed.submit(flow, data, command_id="run", budget=4) == receipt
        args = receipt.run_id, pending["action_id"], pending["digest"]
        assert resumed.approve(*args, command_id="approve") == resumed.approve(
            *args, command_id="approve"
        )
        done = asyncio.run(resumed.drive(receipt.run_id))
        assert done.state == "succeeded" and done.result == [False, {"left": {"answer": 1}}, None]


def test_temporal_graph_worker_restart_preserves_ordered_approval(tmp_path):
    import asyncio
    import os

    from .test_graph_shared_state import pause
    from .test_temporal_workflow_node_sessions import host

    if not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires actual owned Temporal Service")

    async def run():
        options = {"providers": {}, "tools": r.ToolRegistry(), "workflow_executors": registry()}
        flow = ordered_graph()
        data = {"left": {"answer": 1}, "right": False}
        async with host(tmp_path, "plain", options) as (client, engine, worker, _):
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                original = await runtime.submit(flow, data, command_id="run", budget=4)
                pending = await pause(original, 35)
            async with worker(), r.Runtime.from_temporal(engine) as runtime:
                same = await runtime.submit(flow, data, command_id="run", budget=4)
                assert same.ref == original.ref and same.receipt == original.receipt
                assert await same.pending() == [pending]
                owner = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
                args = pending["action_id"], pending["digest"]
                assert await owner.approve(*args, command_id="approve") == await owner.approve(
                    *args, command_id="approve"
                )
                done = await same.wait(wait_timeout=35, terminal_only=True)
                assert done.snapshot.state == "succeeded" and done.snapshot.result == [
                    False,
                    {"left": {"answer": 1}},
                    None,
                ]
                for name, ref in (("root", same.ref), ("node", owner.ref)):
                    history = await client.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / (name + ".json")).write_text(history.to_json(), encoding="utf-8")
                    await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 120))
