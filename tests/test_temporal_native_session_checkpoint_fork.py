"""Forked native frames preserve signed episodes and branch-owned storage."""

import asyncio
import os

import pytest

import relf_agent as r
from relf_agent.memory import memory_call
from relf_agent.runtime_builder import EchoProvider
from relf_agent.temporal_session_state import workflow_id
from relf_agent.workflow_executors import IdentityNodeExecutor

from .test_graph_shared_state import pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_external_session_checkpoint_fork import postgres_checkpoint_store
from .test_temporal_session_model_history import SignedTools, one, two
from .test_temporal_workflow_node_external_sessions import external
from .test_temporal_workflow_node_sessions import host


class NativeDAGPlanner:
    identity = {"kind": "native-checkpoint-dag", "version": "1"}

    async def plan(self, request, caller):
        return r.DAGProposal(
            [r.DAGNode("seed", "seed"), r.DAGNode("answer", "answer", depends_on=("seed",))],
            output=r.ValueRef("answer"),
        )


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)
@pytest.mark.parametrize("backend", ["history", "sqlite", "deployment", "dynamic", "postgres"])
def test_native_checkpoint_reuses_complete_original_episodes(tmp_path, monkeypatch, backend):
    from relf_agent import temporal_session_checkpoint_fork as checkpoint

    async def scenario(postgres_store=None):
        store = postgres_store
        if backend in {"sqlite", "deployment"}:
            store = r.SQLiteMemory(tmp_path / "native.sqlite")
        provider, tools, nodes = SignedTools(), r.ToolRegistry(), r.NodeExecutorRegistry()
        tools.register_function(one, effect="read_only", requires_approval=True)
        tools.register_function(two, effect="read_only")
        nodes.register(
            r.NodeExecutorSpec("seed", "Adopt the seed", effect="read_only"), IdentityNodeExecutor()
        )
        options = {
            "providers": {"default": provider},
            "tools": tools,
            "workflow_executors": nodes,
            "enable_sessions": True,
            "enable_workflow_node_sessions": True,
            "model_continuation": True,
            "model_history": r.CompleteModelHistory(scope="session"),
            **(external(store) if store is not None else {}),
        }
        if backend in {"sqlite", "postgres"}:
            options["context_builder"] = r.ManagedContextPipeline()
        answer = r.AgentSpec(
            "answer", "Answer with the original signed tools.", tools=("one", "two")
        )
        location = {}
        if backend == "dynamic":
            options["providers"]["seed"] = EchoProvider("seed")
            options["planners"] = {"native-dag": NativeDAGPlanner()}
            graph = r.DynamicWorkflowSpec(
                "signed-checkpoint",
                {
                    "seed": r.AgentSpec("seed", "Return the input.", provider="seed"),
                    "answer": answer,
                },
                plan_mode="dag",
                planner="native-dag",
                max_concurrency=1,
            )
            location = {"plan_revision": 0}
        else:
            graph = r.GraphWorkflowSpec(
                "signed-checkpoint",
                [
                    r.GraphNode("seed", executor="seed"),
                    r.GraphNode("answer", depends_on=("seed",), agent=answer),
                ],
                output=r.ValueRef("answer"),
            )
        try:
            async with host(
                tmp_path, "deployment" if backend == "deployment" else "ordinary", options
            ) as (client, engine, worker, system):

                def targets(*identities):
                    if system is not None:
                        system.targets.update(identities)

                async def finish(runtime, session, run, item=None):
                    item = await pause(run, 45) if item is None else item
                    owner = await runtime.aattach(r.RunRef.from_dict(item["ref"]))
                    assert owner.ref.run_id != run.ref.run_id
                    control = "approve-" + run.ref.run_id
                    args = item["action_id"], item["digest"]
                    receipt = await owner.approve(*args, command_id=control)
                    assert receipt == await owner.approve(*args, command_id=control)
                    final = (await run.wait(wait_timeout=55, terminal_only=True)).snapshot
                    assert final.state == "succeeded", (final.error, await run.diagnostics())
                    await _eventually(session.status, lambda status: not status.busy, seconds=45)
                    if system is not None:
                        await system.count(0)
                    proof = await engine._view(owner.ref.run_id, "session_proof")
                    (episode,) = proof["native_history_episodes"]
                    return episode, owner.ref.run_id

                async with worker(), r.Runtime.from_temporal(engine) as runtime:
                    session = await runtime.open_session(graph, "origin", command_id="open")
                    targets(workflow_id(session.ref.key))
                    prior = await session.submit("prior-signed-task", command_id="prior", budget=48)
                    targets(prior.ref.run_id)
                    prior_episode, prior_member = await finish(runtime, session, prior)
                    source = await session.submit(
                        "source-checkpoint-task", command_id="source", budget=48
                    )
                    targets(source.ref.run_id)
                    source_episode, source_member = await finish(runtime, session, source)
                    assert source_episode["stream"] == prior_episode["stream"]
                    offset = len(provider.calls)
                    branch = await source.fork_from_checkpoint(
                        "seed",
                        session_id="branch",
                        command_id="fork",
                        input="branch-task",
                        budget=48,
                        **location,
                    )
                    targets(branch.ref.run_id, workflow_id(branch.turn.session.key))
                    item = await pause(branch, 45)
                    assert len(provider.calls) == offset + 1
                    assert (
                        provider.calls[offset][: len(prior_episode["history"])]
                        == prior_episode["history"]
                    )
                    assert provider.calls[offset][-1] == {"role": "user", "content": "branch-task"}

                async with worker(), r.Runtime.from_temporal(engine) as runtime:
                    original = await runtime.aattach(source.ref)

                    async def unavailable(*args, **kwargs):
                        raise AssertionError(
                            "An accepted branch should use its recorded original frame"
                        )

                    with monkeypatch.context() as patch:
                        patch.setattr(checkpoint, "read_capsule", unavailable)
                        retry = await original.fork_from_checkpoint(
                            "seed",
                            session_id="branch",
                            command_id="fork",
                            input="branch-task",
                            budget=48,
                            **location,
                        )
                    assert retry.receipt == branch.receipt and retry.turn == branch.turn
                    assert await retry.pending() == [item]
                    session = await runtime.aattach_session(retry.turn.session)
                    branch_episode, branch_member = await finish(runtime, session, retry, item)
                    assert branch_episode["stream"] != source_episode["stream"]
                    assert branch_episode["source"]["root_run_id"] == branch.ref.run_id
                    offset = len(provider.calls)
                    follow = await session.submit(
                        "branch-follow-up", command_id="follow", budget=48
                    )
                    targets(follow.ref.run_id)
                    following, follow_member = await finish(runtime, session, follow)
                    expected = [*prior_episode["history"], *branch_episode["history"][1:]]
                    assert provider.calls[offset][: len(expected)] == expected
                    assert provider.calls[offset][-1] == {
                        "role": "user",
                        "content": "branch-follow-up",
                    }
                    assert following["stream"] == branch_episode["stream"]
                    if store is not None:
                        from relf_agent.session_model_history import native_history_address
                        from relf_agent.temporal_session_data_state import session_storage_key

                        def address(episode):
                            return session_storage_key(
                                "chat", native_history_address(episode["stream"])
                            )

                        assert await memory_call(
                            store.read, engine.scope, address(source_episode)
                        ) == (
                            2,
                            [prior_episode, source_episode],
                        )
                        assert await memory_call(
                            store.read, engine.scope, address(branch_episode)
                        ) == (
                            2,
                            [branch_episode, following],
                        )
                    for name, identity in (
                        ("prior", prior.ref.run_id),
                        ("prior-member", prior_member),
                        ("source", source.ref.run_id),
                        ("source-member", source_member),
                        ("branch", branch.ref.run_id),
                        ("branch-member", branch_member),
                        ("follow", follow.ref.run_id),
                        ("follow-member", follow_member),
                        ("coordinator", workflow_id(branch.turn.session.key)),
                    ):
                        history = await client.get_workflow_handle(identity).fetch_history()
                        (tmp_path / f"{name}.json").write_text(history.to_json())
                        await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            if store is not None and postgres_store is None:
                store.store.close()

    async def run():
        if backend == "postgres":
            async with postgres_checkpoint_store() as store:
                await scenario(store)
        else:
            await scenario()

    asyncio.run(asyncio.wait_for(run(), 360))


def test_native_checkpoint_recall_requires_distinct_matching_session_ownership():
    from dataclasses import replace

    from relf_agent.errors import DefinitionMismatch
    from relf_agent.session_types import SessionKey, SessionRef
    from relf_agent.temporal_native_session_fork import validate_recall

    from .test_session_model_history import envelope

    target = SessionRef(SessionKey("ws", "owner", "1" * 64, "chat", "fork"), "2" * 64, 1, "3" * 64)
    manifest = {
        "session_protocol": 1,
        "model_history_protocol": 2,
        "model_history": {"identity": {"scope": "session"}},
    }
    source = replace(target, key=replace(target.key, session_id="origin"))
    record = envelope()
    recall = {"session_ref": source.to_dict(), "published": {record["stream"]: [record]}}
    validate_recall([recall], manifest, target)
    with pytest.raises(DefinitionMismatch):
        validate_recall([recall, recall], manifest, target)
    for changed in (
        replace(source, key=replace(source.key, principal="another-owner")),
        replace(source, key=replace(source.key, namespace="another-namespace")),
        replace(source, key=replace(source.key, resource_id="9" * 64)),
        replace(source, definition_digest="9" * 64),
        target,
    ):
        with pytest.raises(DefinitionMismatch):
            validate_recall([{**recall, "session_ref": changed.to_dict()}], manifest, target)
