"""Scoped Temporal task pages derive their ordering from authoritative Workflow reads."""

import asyncio
import os
import uuid
from dataclasses import asdict
from types import SimpleNamespace

import pytest

from relf_agent import Scope
from relf_agent.errors import AuthorizationDenied, NotFound
from relf_agent.run_listing import RootRunQuery
from relf_agent.temporal import TemporalEngine
from relf_agent.temporal_run_listing_state import registry_catalog
from relf_agent.types import digest


@pytest.mark.parametrize("drift", [False, True])
def test_temporal_root_page_uses_catalog_and_detail_only_for_selected_tasks(drift):
    async def scenario():
        scope = Scope("listing", "owner")
        engine = object.__new__(TemporalEngine)
        engine.scope, engine.namespace = scope, "namespace"
        engine._closed, engine._release = False, {}
        registry_id = engine.command_registry_id
        ids = {
            name: "ralf-temporal-" + digest([asdict(scope), name])
            for name in ("new", "old", "missing")
        }
        operations = []
        current_revision = 1

        async def catalog(name, request):
            assert name == "view" and request["scope"] == asdict(scope)
            assert request["kind"] == "root_run_catalog"
            roots = list(ids.values()) if request["run_id"] is None else [request["run_id"]]
            return {
                "scope": asdict(scope),
                "registry_id": registry_id,
                "entries": [{"run_id": root, "execution_epoch": None} for root in roots],
            }

        def handle(workflow_id):
            assert workflow_id == registry_id
            return SimpleNamespace(query=catalog)

        engine.client = SimpleNamespace(namespace=engine.namespace, get_workflow_handle=handle)

        async def view(run_id, kind, *, _execution_epoch, **request):
            nonlocal current_revision
            assert kind == "root_run_listing"
            operations.append((run_id, request["projection"]))
            if run_id == ids["missing"]:
                raise NotFound()
            stamp = 20 if run_id == ids["new"] else 10
            head = {
                "run_id": run_id,
                "execution_epoch": "original-" + str(stamp),
                "revision": current_revision,
                "state": "succeeded",
                "timestamp": stamp,
            }
            if request["projection"] == "header":
                return head
            assert _execution_epoch == head["execution_epoch"]
            assert request["expected_revision"] == head["revision"]
            if drift and current_revision == 1:
                current_revision = 2
                return {"head": {**head, "revision": 2}}
            return {
                "head": head,
                "snapshot": {
                    "run_id": run_id,
                    "state": "succeeded",
                    "state_revision": current_revision,
                    "result": "original" if request["include_result"] else None,
                    "error": None,
                    "pending": [],
                    "actions": [],
                },
            }

        engine._view = view

        first = await engine.page_root_runs(RootRunQuery(1, include_result=True))
        assert first.scope == scope and first.total == 2
        assert [(stamp, item.run_id, item.result) for stamp, item in first.entries] == [
            (20, ids["new"], "original")
        ]
        assert [run_id for run_id, kind in operations if kind == "task"] == [ids["new"]] * (
            2 if drift else 1
        )

        operations.clear()
        second = await engine.page_root_runs(RootRunQuery(1, before=(20, ids["new"])))
        assert second.total == 2
        assert [(stamp, item.run_id, item.result) for stamp, item in second.entries] == [
            (10, ids["old"], None)
        ]
        target = await engine.page_root_runs(RootRunQuery(1, run_id=ids["old"]))
        assert target.total == 1

    asyncio.run(scenario())


def test_registry_catalog_excludes_foreign_and_unrelated_command_records():
    from relf_agent.temporal_state import TemporalCommandRegistryState

    scope = asdict(Scope("catalog", "owner"))
    state = TemporalCommandRegistryState(scope)
    registry_id = "ralf-temporal-commands-" + digest(scope)
    original = "ralf-temporal-" + digest([scope, "one"])
    state.identities = {
        "one": {"kind": "submit", "target": original},
        "child": {"kind": "submit", "target": "child registered under a different identity"},
        "advance": {"kind": "drive", "target": original},
    }
    info = SimpleNamespace(
        workflow_id=registry_id,
        run_id="catalog",
        first_execution_run_id="catalog",
        original_execution_run_id="catalog",
    )
    request = {"kind": "root_run_catalog", "scope": scope, "run_id": None}
    assert registry_catalog(state, request, info)["entries"] == [
        {"run_id": original, "execution_epoch": None}
    ]
    with pytest.raises(AuthorizationDenied):
        registry_catalog(state, {**request, "scope": asdict(Scope("catalog", "other"))}, info)


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_actual_scoped_registry_list_continues_with_a_fresh_temporal_facade(tmp_path):
    from temporalio.client import Client, WorkflowExecutionStatus
    from temporalio.service import RPCError, RPCStatusCode

    from relf_agent import (
        AgentSpec,
        ModelResponse,
        TemporalRuntime,
        ToolRegistry,
        build_temporal_worker,
        replay_temporal_history,
    )

    class Provider:
        identity = {"kind": "temporal-task-catalog", "version": "1"}

        async def complete(self, messages, tools):
            return ModelResponse(output="confirmed")

    async def scenario():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        runtime = TemporalRuntime(providers={"default": Provider()}, tools=ToolRegistry())
        queue = "task-catalog-" + uuid.uuid4().hex

        def facade(principal):
            return TemporalEngine(
                client,
                task_queue=queue,
                release=runtime.manifest,
                scope=Scope(queue, principal),
                drive_timeout=15,
            )

        original, foreign, fresh = (facade(name) for name in ("owner", "foreign", "owner"))
        owners = (original, foreign, fresh)
        targets = {owner.command_registry_id for owner in owners}
        spec = AgentSpec("catalog", "Confirm")

        async def submit(engine, command):
            targets.add("ralf-temporal-" + digest([asdict(engine.scope), command]))
            return (await engine.submit(spec, command, command_id=command)).run_id

        async with build_temporal_worker(client, task_queue=queue, runtime=runtime):
            try:
                empty = await original.page_root_runs(RootRunQuery(1))
                assert empty.total == 0
                first = await submit(original, "first")
                second = await submit(original, "second")
                excluded = await submit(foreign, "foreign")
                accepted = await original.timing(first)
                assert (await original.drive(first, wait_seconds=10)).state == "succeeded"
                finished = await fresh.timing(first)
                assert finished.accepted_at_ns == accepted.accepted_at_ns
                assert finished.terminal_at_ns >= finished.accepted_at_ns
                page = await original.page_root_runs(RootRunQuery(1, include_result=True))
                assert page.total == 2
                ((stamp, entry),) = page.entries
                assert entry.run_id == first and entry.result == "confirmed"
                rest = await fresh.page_root_runs(RootRunQuery(1, before=(stamp, first)))
                assert rest.total == 2 and [item.run_id for _, item in rest.entries] == [second]
                scoped = await foreign.page_root_runs(RootRunQuery(1))
                assert scoped.total == 1
                assert [item.run_id for _, item in scoped.entries] == [excluded]
                assert (await foreign.page_root_runs(RootRunQuery(1, run_id=first))).total == 0
                history = await client.get_workflow_handle(first).fetch_history()
                await replay_temporal_history(history, namespace=client.namespace)
                (tmp_path / "scoped-root-history.json").write_text(history.to_json())
            finally:
                for run_id in targets:
                    handle = client.get_workflow_handle(run_id)
                    try:
                        if (await handle.describe()).status == WorkflowExecutionStatus.RUNNING:
                            await handle.terminate(reason="task catalog probe cleanup")
                    except RPCError as error:
                        if error.status != RPCStatusCode.NOT_FOUND:
                            raise
                for owner in owners:
                    await owner.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 60))
