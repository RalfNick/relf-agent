"""Combine source catalogs without changing their original node contracts."""

import asyncio
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.workflow_executors import alias_name

from .test_workflow_retrieval_node import seed


class Publish:
    identity = {"kind": "test-publish-references", "version": "1"}

    def __init__(self, calls):
        self.calls = calls

    async def execute(self, input, config, context):
        self.calls.append(context.action_id)
        (row,) = input
        return {"version": row["version"], "uri": row["value"]["source_uri"], "raw": row}


def publication_nodes(registry, calls):
    def factory(config, context):
        nodes = r.NodeExecutorRegistry()
        nodes.register(
            r.NodeExecutorSpec(
                "publish", "Publish original reference", "read_only", requires_approval=True
            ),
            Publish(calls),
            output_policy=r.ToolOutputPolicy(
                projection=r.InputMap(
                    {
                        "version": r.ValueRef(path=("version",)),
                        "uri": r.ValueRef(path=("uri",)),
                    }
                )
            ),
        )
        return nodes

    registry.register("workflow_executors", "publication-fixture", factory)


def bundle(*sources):
    return {"adapter": "bundle", "config": {"sources": list(sources)}}


def components(path):
    return {
        "workflow_executors": bundle(
            {"adapter": "identity"},
            {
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
            },
            {"adapter": "publication-fixture"},
        )
    }


def definition():
    return r.GraphWorkflowSpec(
        "publish-reference",
        [
            r.GraphNode("prepare", executor="identity"),
            r.GraphNode(
                "search", executor="retrieve", depends_on=("prepare",), input=r.ValueRef("prepare")
            ),
            r.GraphNode(
                "review", executor="publish", depends_on=("search",), input=r.ValueRef("search")
            ),
        ],
        output=r.ValueRef("review"),
    )


def replace_source(path, scope):
    with r.SQLiteKnowledgeStore(path) as store:
        store.put(
            scope,
            "manual",
            r.Document("guide", "backup updated", "kb://updated"),
            expected_version=1,
        )


def test_combined_registry_keeps_original_tools_and_detaches_names():
    first, second = r.NodeExecutorRegistry(), r.NodeExecutorRegistry()
    first.register(r.NodeExecutorSpec("first", "First", "read_only"), r.IdentityNodeExecutor())
    second.register(
        r.NodeExecutorSpec("second", "Second", "read_only"),
        Publish([]),
        output_policy=r.ToolOutputPolicy(projection=r.ValueRef(path=("version",))),
    )
    combined = r.NodeExecutorRegistry.combine(first, second)
    assert combined.get("second").component is second.get("second").component
    assert combined.get("second").manifest == second.get("second").manifest
    alias = alias_name("second")
    assert combined.tool(alias).handler is second.tool(alias).handler
    assert combined.tool(alias).manifest == second.tool(alias).manifest
    second.register(r.NodeExecutorSpec("later", "Later", "read_only"), r.IdentityNodeExecutor())
    with pytest.raises(DefinitionMismatch, match="later"):
        combined.get("later")
    with pytest.raises(DefinitionMismatch, match="first"):
        r.NodeExecutorRegistry.combine(first, second, first)

    class WithDifferentValidation(r.NodeExecutorRegistry):
        def validate_output(self, alias, result):
            raise ValidationError("Custom constraint")

    with pytest.raises(ValidationError, match="registry methods"):
        r.NodeExecutorRegistry.combine(WithDifferentValidation())


def test_known_bundle_collision_precedes_resource_construction(tmp_path):
    profile = r.RuntimeProfile(
        "duplicate",
        "1",
        {},
        {
            "workflow_executors": bundle(
                {"adapter": "identity"},
                {"adapter": "knowledge-retrieval", "config": {"name": "identity"}},
            )
        },
    )
    run_path = tmp_path / "runs.sqlite"
    with pytest.raises(DefinitionMismatch, match="identity"):
        r.RuntimeBuilder().build(profile, run_path)
    assert not run_path.exists()


@pytest.mark.parametrize("temporal", [False, True], ids=["local", "temporal"])
def test_discovered_collision_closes_owned_async_factory_resources(tmp_path, temporal):
    async def scenario():
        registry, events = r.ComponentRegistry(), []

        class Owner:
            def __init__(self, name):
                self.name = name

            async def aclose(self):
                events.append(("close", self.name))

        async def factory(config, context):
            name = config["label"]
            context.own_async(Owner(name))
            events.append(("open", name))
            nodes = r.NodeExecutorRegistry()
            nodes.register(
                r.NodeExecutorSpec("copy", "Copy", "read_only"), r.IdentityNodeExecutor()
            )
            return nodes

        registry.register_async("workflow_executors", "owned-fixture", factory)
        configured = {
            "workflow_executors": bundle(
                {"adapter": "owned-fixture", "config": {"label": "a"}},
                {"adapter": "owned-fixture", "config": {"label": "b"}},
            )
        }
        with pytest.raises(DefinitionMismatch, match="copy"):
            if temporal:
                await r.TemporalRuntimeBuilder(registry).abuild(
                    r.TemporalProfile(
                        "collision",
                        "1",
                        {},
                        configured,
                    )
                )
            else:
                await r.RuntimeBuilder(registry).abuild(
                    r.RuntimeProfile("collision", "1", {}, configured),
                    tmp_path / "runs.sqlite",
                )
        assert events == [("open", "a"), ("open", "b"), ("close", "b"), ("close", "a")]

    asyncio.run(scenario())


def test_mixed_profile_recovers_the_original_retrieval_and_output_policy(tmp_path):
    async def scenario():
        scope = r.Scope("bundle", "operator")
        data = tmp_path / "manual.sqlite"
        with r.SQLiteKnowledgeStore(data) as store:
            seed(store, scope)
        registry, calls = r.ComponentRegistry(), []
        publication_nodes(registry, calls)
        builder = r.RuntimeBuilder(registry)
        profile = r.RuntimeProfile("bundle", "1", {}, components(data))
        path = tmp_path / "runs.sqlite"
        runtime = builder.build(profile, path, scope=scope)
        try:
            handle = runtime.submit(definition(), "backup", budget=8, command_id="go")
            pending = (await runtime.drive(handle.run_id)).pending[0]
            assert not calls
        finally:
            await runtime.aclose()
        replace_source(data, scope)
        runtime = builder.build(profile, path, scope=scope)
        try:
            args = handle.run_id, pending["action_id"], pending["digest"]
            receipt = runtime.approve(*args, command_id="approve")
            assert runtime.approve(*args, command_id="approve") == receipt
            done = await runtime.drive(handle.run_id)
            assert done.state == "succeeded", done.error
            assert done.result == {"version": 1, "uri": "kb://guide"}
            assert calls == [pending["action_id"]]
            assert len([action for action in done.actions if action["kind"] == "tool"]) == 3
        finally:
            await runtime.aclose()

    asyncio.run(scenario())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_mixed_profile_has_the_same_release_after_worker_replacement(tmp_path):
    from temporalio.client import Client

    async def scenario():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "node-bundle-" + uuid.uuid4().hex
        scope = r.Scope("bundle", queue)
        data = tmp_path / "manual.sqlite"
        with r.SQLiteKnowledgeStore(data) as store:
            seed(store, scope)
        registry, calls = r.ComponentRegistry(), []
        publication_nodes(registry, calls)
        builder = r.TemporalRuntimeBuilder(registry)
        profile = r.TemporalProfile("bundle", "1", {}, components(data))

        for first in (True, False):
            assembly = await builder.abuild(profile, scope=scope)
            try:
                await assembly.start_worker(client, task_queue=queue)
                engine = assembly.create_engine(client, task_queue=queue, activity_timeout=4)
                async with r.Runtime.from_temporal(engine) as host:
                    if first:
                        release = assembly.release
                        handle = await host.submit(
                            definition(), "backup", budget=8, command_id="go"
                        )
                        (control,) = (await handle.wait_for_control(wait_timeout=15)).controls
                        ref = handle.ref
                        assert not calls
                    else:
                        assert assembly.release == release
                        handle = await host.aattach(ref)
                        operator = await host.aattach(r.RunRef.from_dict(control["ref"]))
                        args = control["action_id"], control["digest"]
                        receipt = await operator.approve(*args, command_id="approve")
                        assert await operator.approve(*args, command_id="approve") == receipt
                        done = await handle.wait(wait_timeout=17, terminal_only=True)
                        assert done.snapshot.result == {"version": 1, "uri": "kb://guide"}
                        assert calls == [control["action_id"]]
                        for label, original in (("parent", ref), ("tool", operator.ref)):
                            history = await client.get_workflow_handle(
                                original.run_id
                            ).fetch_history()
                            (tmp_path / f"bundle-{label}.json").write_text(history.to_json())
            finally:
                await assembly.aclose(wait_timeout=12)
            if first:
                replace_source(data, scope)

    asyncio.run(asyncio.wait_for(scenario(), 60))
