"""Source page evidence is bound to the original member and real dataset."""

import asyncio
import os
import uuid
from contextlib import AsyncExitStack
from dataclasses import asdict, replace

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.memory import memory_call
from relf_agent.recall import RecallQuery
from relf_agent.temporal_member_session_fork import _accept, _pages, validate_recall
from relf_agent.temporal_session_data_state import expected_read, references
from relf_agent.temporal_session_topology import CompositeSessionTopology
from relf_agent.temporal_session_tree_reads import adopt
from relf_agent.types import canonical, digest, submission_request

from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_external_session_checkpoint_fork import postgres_checkpoint_store
from .test_temporal_session_members import child


def member_page(*, revision=1):
    state, owner, session = child()
    _, request = state.next_operation()
    expected = expected_read(state.step_manifest, request)
    store = r.InMemoryMemory()
    for seq in range(revision):
        store.append(
            r.Scope(**state.scope),
            expected["address"],
            {"role": "assistant", "content": f"checkpoint-data-{seq}"},
            expected_revision=seq,
            message_id=f"example-{seq}",
        )
    page = store.read_page(
        r.Scope(**state.scope), expected["address"], RecallQuery(**expected["query"])
    )
    evidence = {**expected, "page": asdict(page), "revision": revision}
    adopt(state, {"session_data": evidence, "session_data_references": references(evidence)})
    (entry,) = _pages(state, state.request["session_lineage"])
    return entry, owner, session


@pytest.mark.parametrize(
    "damage", ["sibling", "address", "dataset", "scope", "revision", "duplicate"]
)
def test_private_page_requires_original_lineage_path_and_dataset(damage):
    entry, owner, session = member_page()
    key = replace(session.key, session_id="destination")
    path = entry["path"]
    validate_recall([entry], owner.manifest, owner.scope, key, path)
    entries = [entry]
    if damage == "sibling":
        path = ["team", "members", "reader"]
    elif damage == "address":
        entry["evidence"]["address"] = key.storage_key
    elif damage == "dataset":
        entry["dataset_id"] = "0" * 64
    elif damage == "scope":
        entry["evidence"]["scope"] = {**owner.scope, "principal": "another-owner"}
    elif damage == "revision":
        entry["evidence"]["revision"] += 1
    else:
        entries.append(entry)
    with pytest.raises((DefinitionMismatch, ValidationError)):
        validate_recall(entries, owner.manifest, owner.scope, key, path)


def test_earliest_member_snapshot_wins_after_repeated_runs_with_same_address():
    page, _, _ = member_page()
    # Hold topology, address and dataset fixed and vary the observed revision.
    cold = {**page, "evidence": {**page["evidence"], "revision": 0, "page": {"items": []}}}
    pages = {}
    _accept(pages, page)
    _accept(pages, cold)
    _accept(pages, page)
    assert list(pages.values()) == [cold]


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)
@pytest.mark.parametrize(
    ("backend", "legacy_marker"),
    [("sqlite", False), ("sqlite", True), ("postgres", False)],
    ids=["member-recall", "legacy-marker", "postgres-member-recall"],
)
def test_branch_keeps_private_datasets_separate_with_history_only_root(
    tmp_path, monkeypatch, backend, legacy_marker
):
    from temporalio.client import Client

    class Model:
        identity = {"kind": "private-dataset-checkpoint", "version": "1"}

        def __init__(self):
            self.inputs = []

        async def complete(self, messages, tools):
            self.inputs.append(canonical(messages))
            return r.ModelResponse("verified")

    async def scenario(stores):
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "private-dataset-fork-" + uuid.uuid4().hex
        scope = r.Scope("member-data-fork", queue)
        model, catalog = Model(), r.BindingCatalog(scope=scope)
        for name, store in stores.items():
            catalog.register(
                "session",
                name,
                "1",
                r.SessionBindingResource(store, namespaces=(name,), default_namespace=name),
            )
        agents = {name: r.AgentSpec(name, "Work as " + name) for name in stores}
        graph = r.BoundDefinition(
            r.GraphWorkflowSpec(
                "members",
                [
                    r.GraphNode("one", agent=agents["one"]),
                    r.GraphNode("two", agent=agents["two"], depends_on=("one",)),
                ],
                output=r.ValueRef("two"),
            ),
            {
                "graph/nodes/" + name: r.AgentBindingDescriptor(
                    session=r.BindingSelection.ref(name, "1")
                )
                for name in stores
            },
        )
        runtime = r.TemporalRuntime(
            providers={"default": model},
            tools=r.ToolRegistry(),
            enable_sessions=True,
            session_writes=True,
            binding_catalog=catalog,
            session_topology=CompositeSessionTopology(),
        )
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=runtime.orchestration_release,
            scope=scope,
            activity_timeout=10,
        )

        def address(ref, name):
            definition = submission_request(agents[name], None)["definition"]["steps"][0]
            return CompositeSessionTopology().member_address(
                ref, ["graph", "nodes", name], digest(definition), namespace=name
            )

        async def wait(run, session):
            result = await run.wait(wait_timeout=30, terminal_only=True)
            assert result.snapshot.state == "succeeded", result
            await _eventually(session.status, lambda view: not view.busy)

        try:
            async with (
                r.build_temporal_worker(client, task_queue=queue, runtime=runtime),
                r.Runtime.from_temporal(engine) as host,
            ):
                original = await host.open_session(graph, "original", command_id="open")
                for name, store in stores.items():
                    await memory_call(
                        store.append,
                        scope,
                        address(original.ref, name),
                        {"role": "assistant", "content": "private-dataset-" + name},
                        expected_revision=0,
                        message_id="seed",
                    )
                source = await original.submit("source", command_id="source")
                await wait(source, original)
                from relf_agent import temporal_session_checkpoint_fork as checkpoint

                current = checkpoint.read_capsule

                async def legacy_read(*args, **kwargs):
                    if "epoch" in kwargs:
                        assert kwargs.get("include_members") is False
                    else:
                        kwargs["include_members"] = False
                    return await current(*args, **kwargs)

                with monkeypatch.context() as patch:
                    if legacy_marker:
                        patch.setattr(checkpoint, "read_capsule", legacy_read)
                    branch = await source.fork_from_checkpoint(
                        "one", session_id="branch", command_id="fork"
                    )
                session = await host.aattach_session(branch.turn.session)
                await wait(branch, session)
                assert ("private-dataset-two" in model.inputs[-1]) is not legacy_marker
                assert "private-dataset-one" not in model.inputs[-1]
                for name, store in stores.items():
                    assert (await memory_call(store.read, scope, address(original.ref, name)))[
                        0
                    ] == 2
                    assert (await memory_call(store.read, scope, address(session.ref, name)))[
                        0
                    ] == (name == "two")
        finally:
            await runtime.close_session_execution(wait_timeout=10)
            await engine.aclose()

    async def run():
        async with AsyncExitStack() as stack:
            stores = {}
            for name in ("one", "two"):
                if backend == "postgres":
                    stores[name] = await stack.enter_async_context(postgres_checkpoint_store())
                else:
                    store = r.SQLiteMemory(tmp_path / f"{name}.sqlite")
                    stack.callback(store.store.close)
                    stores[name] = store
            if backend == "postgres":
                assert stores["one"].session_dataset_id != stores["two"].session_dataset_id
            await scenario(stores)

    asyncio.run(asyncio.wait_for(run(), 90))


@pytest.mark.parametrize("damage", ["parent-epoch", "root", "request", "replaced-execution"])
def test_private_snapshot_query_requires_exact_original_child(damage):
    from types import SimpleNamespace

    from relf_agent.temporal_member_session_fork import QUERY, project

    state, owner, _ = child()
    state.state = "succeeded"
    info = SimpleNamespace(
        workflow_id=state.run_id,
        run_id=state.epoch,
        first_execution_run_id=state.epoch,
        original_execution_run_id=state.epoch,
        parent=SimpleNamespace(workflow_id=owner.run_id, run_id=owner.epoch),
    )
    selector = {
        "scope": state.scope,
        "kind": QUERY,
        "root_run_id": owner.run_id,
        "manifest_digest": digest(state.manifest),
        "parent": [owner.run_id, owner.epoch],
        "request_digest": digest(state.request),
    }
    assert isinstance(project(state, selector, info), bytes)
    if damage == "parent-epoch":
        info.parent.run_id = "replacement"
    elif damage == "root":
        selector["root_run_id"] = "another-root"
    elif damage == "request":
        selector["request_digest"] = "1" * 64
    else:
        info.first_execution_run_id = "replacement"
    with pytest.raises(DefinitionMismatch):
        project(state, selector, info)
