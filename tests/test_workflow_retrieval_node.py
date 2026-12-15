"""A managed retrieval node publishes original source evidence."""

import asyncio
import os
import uuid

import pytest

import relf_agent as r


class CountingRetriever:
    def __init__(self, store, calls, *, replace=False):
        self.original = r.LexicalRetriever(store)
        self.store, self.calls, self.replace = store, calls, replace

    @property
    def identity(self):
        return {
            "kind": "test-retriever",
            "backend": self.original.identity,
            "replace": self.replace,
        }

    async def retrieve(self, scope, namespace, query):
        self.calls.append("retrieve")
        result = await self.original.retrieve(scope, namespace, query)
        if self.replace:
            self.store.put(
                scope, namespace, r.Document("guide", "Replacement content"), expected_version=1
            )
        return result

    async def validate(self, scope, namespace, items):
        self.calls.append("validate")
        await self.original.validate(scope, namespace, items)


def graph():
    return r.GraphWorkflowSpec(
        "lookup",
        [r.GraphNode("search", executor="retrieve")],
        output=r.ValueRef("search"),
    )


def seed(store, scope):
    store.put(
        scope, "manual", r.Document("guide", "backup procedure", "kb://guide"), expected_version=0
    )
    store.put(
        scope, "other", r.Document("wrong", "backup procedure", "kb://other"), expected_version=0
    )
    store.put(
        r.Scope("other", "operator"),
        "manual",
        r.Document("foreign", "backup procedure"),
        expected_version=0,
    )


def nodes(store, calls, *, replace=False, approval=True):
    registry = r.NodeExecutorRegistry()
    r.register_retrieval_node(
        registry,
        r.KnowledgeContext(CountingRetriever(store, calls, replace=replace), namespace="manual"),
        requires_approval=approval,
    )
    return registry


def assert_references(result, scope):
    assert isinstance(result, list) and len(result) == 1
    row = result[0]
    assert row["value"]["text"] == "backup procedure"
    assert row["value"]["source_uri"] == "kb://guide"
    assert row["_knowledge"]["scope"] == {
        "workspace": scope.workspace,
        "principal": scope.principal,
    }
    assert row["_knowledge"]["namespace"] == "manual"
    assert row["_knowledge"]["version"] == 1 and row["_knowledge"]["document_id"] == "guide"
    assert row["key"] == "knowledge:" + row["_knowledge"]["chunk_id"]


def test_local_retrieval_after_original_approval_and_sqlite_reopen(tmp_path):
    async def scenario():
        scope = r.Scope("retrieval", "operator")
        knowledge = r.InMemoryKnowledgeStore()
        seed(knowledge, scope)
        calls = []

        def engine():
            return r.LocalEngine(
                r.SQLiteStore(tmp_path / "runs.sqlite"),
                providers={},
                tools=r.ToolRegistry(),
                scope=scope,
                workflow_executors=nodes(knowledge, calls),
            )

        with engine() as local:
            handle = local.submit(graph(), "backup", command_id="go", budget=4)
            pending = (await local.drive(handle.run_id)).pending[0]
            assert not calls
        with engine() as local:
            args = handle.run_id, pending["action_id"], pending["digest"]
            approval = local.approve(*args, command_id="approve")
            assert local.approve(*args, command_id="approve") == approval
            done = await local.drive(handle.run_id)
            assert done.state == "succeeded"
            assert_references(done.result, scope)
            assert (await local.drive(handle.run_id)).result == done.result
            assert calls == ["retrieve", "validate"]

    asyncio.run(scenario())


def test_retrieval_node_rejects_a_withdrawn_source_before_publication(tmp_path):
    async def scenario():
        scope = r.Scope("retrieval", "operator")
        knowledge = r.InMemoryKnowledgeStore()
        seed(knowledge, scope)
        calls = []
        with r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            providers={},
            tools=r.ToolRegistry(),
            scope=scope,
            workflow_executors=nodes(knowledge, calls, replace=True, approval=False),
        ) as local:
            handle = local.submit(graph(), "backup", command_id="go", budget=4)
            done = await local.drive(handle.run_id)
            assert done.state == "failed" and done.result is None
            assert done.error["code"] == "validation_error"
            assert done.actions[0]["result"] == {"code": "knowledge_reference_rejected"}
            assert local.diagnostics(handle.run_id).budget["held"] == 0
            assert calls == ["retrieve", "validate"]

    asyncio.run(scenario())


def test_profile_default_lexical_retrieval(tmp_path):
    async def scenario():
        path = tmp_path / "knowledge.sqlite"
        scope = r.Scope("retrieval", "operator")
        store = r.SQLiteKnowledgeStore(path)
        try:
            seed(store, scope)
        finally:
            store.close()
        profile = r.RuntimeProfile(
            "lookup",
            "1",
            {},
            {
                "workflow_executors": {
                    "adapter": "knowledge-retrieval",
                    "config": {
                        "knowledge": {
                            "adapter": "sqlite-lexical",
                            "config": {
                                "path": str(path),
                                "namespace": "manual",
                            },
                        },
                    },
                }
            },
        )
        runtime = r.RuntimeBuilder().build(profile, db_path=tmp_path / "runs.sqlite", scope=scope)
        try:
            handle = runtime.submit(graph(), "backup", command_id="go", budget=4)
            done = await runtime.drive(handle.run_id)
            assert done.state == "succeeded"
            assert_references(done.result, scope)
        finally:
            await runtime.aclose()

    asyncio.run(scenario())


def test_profile_retrieval_composes_a_replaced_async_knowledge_factory(tmp_path):
    async def scenario():
        scope = r.Scope("retrieval", "operator")
        registry = r.ComponentRegistry()
        builds = []

        async def knowledge(config, context):
            builds.append(config["namespace"])
            store = r.InMemoryKnowledgeStore(backend_id="fixture-knowledge")
            seed(store, scope)
            return r.KnowledgeContext(r.LexicalRetriever(store), namespace=config["namespace"])

        registry.register_async("knowledge", "fixture", knowledge)
        components = {
            "workflow_executors": {
                "adapter": "knowledge-retrieval",
                "config": {"knowledge": {"adapter": "fixture", "config": {"namespace": "manual"}}},
            }
        }
        runtime = await r.RuntimeBuilder(registry).abuild(
            r.RuntimeProfile("async", "1", {}, components),
            db_path=tmp_path / "runs.sqlite",
            scope=scope,
        )
        try:
            handle = runtime.submit(graph(), "backup", command_id="go", budget=4)
            assert_references((await runtime.drive(handle.run_id)).result, scope)
        finally:
            await runtime.aclose()
        assembly = await r.TemporalRuntimeBuilder(registry).abuild(
            r.TemporalProfile("async", "1", {}, components), scope=scope
        )
        try:
            assert assembly.release["workflow_node_protocol"] == 1
            assert builds == ["manual", "manual"]
        finally:
            await assembly.aclose()

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("stale", [False, True])
def test_temporal_retrieval_keeps_original_tool_receipt_after_worker_replacement(tmp_path, stale):
    from temporalio.client import Client

    async def scenario():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "knowledge-retrieval-" + uuid.uuid4().hex
        scope = r.Scope("knowledge", queue)
        store, calls = r.InMemoryKnowledgeStore(), []
        seed(store, scope)
        worker = r.TemporalRuntime(
            providers={},
            tools=r.ToolRegistry(),
            workflow_executors=nodes(store, calls, replace=stale),
        )
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=scope,
            release=worker.orchestration_release,
            activity_timeout=4,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.submit(graph(), "backup", command_id="go", budget=4)
                    waiting = await handle.wait_for_control(wait_timeout=12)
                    (control,) = waiting.controls
                    ref = handle.ref
                    assert not calls
            async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    child = await host.aattach(r.RunRef.from_dict(control["ref"]))
                    args = control["action_id"], control["digest"]
                    receipt = await child.approve(*args, command_id="approve")
                    assert receipt == await child.approve(*args, command_id="approve")
                    done = await handle.wait(wait_timeout=16, terminal_only=True)
                    if stale:
                        assert done.snapshot.state == "failed" and done.snapshot.result is None
                        evidence = await child.diagnostics()
                        assert evidence.snapshot.actions[0]["result"] == {
                            "code": "knowledge_reference_rejected"
                        }
                        assert evidence.budget["unknown"] == 0
                    else:
                        assert done.snapshot.state == "succeeded", done.snapshot.error
                        assert_references(done.snapshot.result, scope)
                    assert calls == ["retrieve", "validate"]
                    for label, original in (("parent", ref), ("tool", child.ref)):
                        history = await client.get_workflow_handle(original.run_id).fetch_history()
                        (tmp_path / f"retrieval-{label}.json").write_text(history.to_json())
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(scenario(), 45))
