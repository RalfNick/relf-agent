"""A rejected node input has durable, bounded evidence on its original Run."""

import asyncio
import json

import pytest

import relf_agent as r

from .test_node_input_schema import Planner, dynamic_definition, managed_graph


@pytest.mark.parametrize("concurrency", [1, 2])
@pytest.mark.parametrize(
    ("data", "stage"),
    [
        ({"unrelated": "not-told-to-clients"}, "binding"),
        ({"payload": {"amount": "not-told-to-clients"}}, "schema"),
    ],
)
def test_input_failure_survives_reopen_in_snapshot_event_trace_and_cli(
    tmp_path, concurrency, data, stage, capsys
):
    from relf_agent.cli import main

    path = tmp_path / "runs.sqlite"
    spec, nodes = managed_graph(concurrency)
    expected = {"node_id": "checked", "stage": stage}
    error = {"code": "validation_error", "node_input": expected}

    def runtime():
        return r.Runtime(
            r.LocalEngine(
                r.SQLiteStore(path), providers={}, tools=r.ToolRegistry(), workflow_executors=nodes
            ),
            owned=True,
        )

    async def exercise():
        async with runtime() as host:
            run = await host.submit(spec, data, command_id="bad")
            snapshot = (await run.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert snapshot.state == "failed" and not snapshot.pending and not snapshot.actions
            assert snapshot.error == error
            ref = run.ref
        async with runtime() as host:
            attached = await host.aattach(ref)
            assert (await attached.diagnostics()).snapshot.error == error
            (failed,) = await attached.failure_trace()
            assert failed.ref == ref and (failed.node_id, failed.stage) == ("checked", stage)
            assert failed.to_dict()["node_id"] == "checked"
            evidence = [
                event.data for event in await attached.events() if event.kind == "run_failed"
            ]
            assert evidence == [error]
        return ref

    ref = asyncio.run(exercise())
    assert main(["--db", str(path), "inspect", ref.run_id]) == 0
    report = capsys.readouterr().out
    assert json.loads(report)["error"] == error


def test_untyped_graph_preserves_binding_failure_location(tmp_path):
    node = r.GraphNode("read", transform="identity", input=r.ValueRef(path=("missing",)))
    spec = r.GraphWorkflowSpec("legacy", [node])
    with r.LocalEngine(
        r.SQLiteStore(tmp_path / "runs.sqlite"), providers={}, tools=r.ToolRegistry()
    ) as host:
        handle = host.submit(spec, None, command_id="missing")
        assert asyncio.run(host.drive(handle.run_id)).error == {
            "code": "validation_error",
            "node_input": {"node_id": "read", "stage": "binding"},
        }


def test_dynamic_failure_trace_locates_node_without_child_dispatch(tmp_path):
    from .test_workflow_input_schema import Provider

    provider = Provider()
    expected = {
        "code": "validation_error",
        "node_input": {"node_id": "work", "stage": "schema"},
    }

    async def exercise():
        async with r.Runtime(
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"),
                providers={"default": provider},
                tools=r.ToolRegistry(),
                planners={"typed": Planner()},
            ),
            owned=True,
        ) as host:
            run = await host.submit(
                dynamic_definition(), {"payload": {"amount": True}}, command_id="bad"
            )
            assert (await run.wait(wait_timeout=5, terminal_only=True)).snapshot.error == expected
            (error,) = await run.failure_trace()
            assert (error.node_id, error.stage) == ("work", "schema")
            assert (await run.diagnostics()).workflow["children"] == []
            assert provider.calls == 0

    asyncio.run(exercise())


def test_parent_failure_trace_includes_original_child_node_input(tmp_path):
    spec, nodes = managed_graph(1)
    team = r.TeamSpec("outer", {"checked": spec})

    async def exercise():
        async with r.Runtime(
            r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"),
                providers={},
                tools=r.ToolRegistry(),
                workflow_executors=nodes,
            ),
            owned=True,
        ) as host:
            run = await host.submit(team, {"not": "payload"}, command_id="outer")
            assert (await run.wait(wait_timeout=5, terminal_only=True)).snapshot.state == "failed"
            root, child = await run.failure_trace()
            assert root.code == "child_run_failed" and root.node_id is None
            assert "node_id" not in root.to_dict()
            assert child.member == "checked" and child.path == (root.ref.run_id, child.ref.run_id)
            assert (child.node_id, child.stage) == ("checked", "binding")

    asyncio.run(exercise())
