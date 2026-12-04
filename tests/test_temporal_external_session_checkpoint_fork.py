"""A branch retains the original external root recall and writes at its own address."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.temporal_session_state import workflow_id
from relf_agent.temporal_session_topology import CompositeSessionTopology
from relf_agent.types import canonical, digest, submission_request

from .test_graph_shared_state import pause
from .test_temporal_deployment_dispatch_service import _eventually
from .test_temporal_workflow_node_external_sessions import external
from .test_temporal_workflow_node_sessions import host


class Provider:
    identity = {"kind": "checkpoint-root-recall-fixture", "version": "1"}

    def __init__(self):
        self.calls = []
        self.outputs = []

    async def complete(self, messages, tools):
        self.calls.append(canonical(messages))
        if tools and not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=(r.ToolCall("confirm", {}, "confirm"),))
        output = "record-" + str(len(self.outputs) + 1)
        self.outputs.append(output)
        return r.ModelResponse(output)


class Planner:
    identity = {"kind": "checkpoint-root-recall-planner", "version": "1"}

    async def plan(self, request, caller):
        return r.DAGProposal(
            [
                r.DAGNode("reuse", "first"),
                r.DAGNode("answer", "second", depends_on=("reuse",), input=r.ValueRef("reuse")),
            ],
            output=r.ValueRef("answer"),
        )


@asynccontextmanager
async def postgres_checkpoint_store():
    dsn = os.getenv("RALF_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a task-owned PostgreSQL service")
    psycopg = pytest.importorskip("psycopg")
    from psycopg import sql

    schema = sql.Identifier("checkpoint_" + uuid.uuid4().hex)
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as connection:
        await connection.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            await connection.execute(sql.SQL("SET search_path TO {}").format(schema))
            async with r.PostgresMemory(connection, backend_id="checkpoint") as store:
                await store.initialize()
                await store.initialize_session_identity()
                yield store
        finally:
            await connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)
@pytest.mark.parametrize(
    ("backend", "dynamic"),
    [
        ("ordinary", False),
        ("deployment", False),
        ("redis", False),
        ("redis", True),
        ("postgres", False),
        ("postgres", True),
        ("postgres-deployment", False),
    ],
    ids=[
        "ordinary",
        "deployment",
        "redis",
        "redis-dag",
        "postgres",
        "postgres-dag",
        "postgres-deployment",
    ],
)
def test_external_checkpoint_uses_original_page_and_preserves_independent_revisions(
    tmp_path, monkeypatch, backend, dynamic
):
    from relf_agent import temporal_session_checkpoint_fork as checkpoint

    async def confirm():
        return "confirmed"

    async def scenario(postgres_store=None):
        from relf_agent.memory import memory_call

        redis = None
        if postgres_store is not None:
            store = postgres_store
        elif backend == "redis":
            address = os.getenv("RALF_TEST_CHECKPOINT_REDIS_URL")
            if not address:
                pytest.skip("requires a task-owned Redis service")
            from redis.asyncio import Redis

            redis = Redis.from_url(address, socket_timeout=5)
            identity = "external-checkpoint-" + uuid.uuid4().hex
            store = r.RedisMemory(redis, prefix=identity, backend_id=identity)
            await store.initialize_session_identity()
        else:
            store = r.SQLiteMemory(tmp_path / "session.sqlite")
        provider = Provider()
        tools = r.ToolRegistry()
        tools.register_function(confirm, effect="read_only", requires_approval=True)
        first = r.AgentSpec("first", "Answer as the first member.")
        second = r.AgentSpec("second", "Answer as the second member.", tools=("confirm",))
        if dynamic:
            definition = r.DynamicWorkflowSpec(
                "checkpoint",
                {"first": first, "second": second},
                planner="checkpoint-planner",
                plan_mode="dag",
            )
        else:
            definition = r.GraphWorkflowSpec(
                "checkpoint",
                [
                    r.GraphNode("reuse", agent=first),
                    r.GraphNode(
                        "answer", agent=second, depends_on=("reuse",), input=r.ValueRef("reuse")
                    ),
                ],
                output=r.ValueRef("answer"),
            )
        options = external(store)
        del options["enable_workflow_node_sessions"]
        if dynamic:
            options["planners"] = {"checkpoint-planner": Planner()}
        location = {"plan_revision": 0} if dynamic else {}

        def member_address(ref, node_id, agent):
            path = (
                ["dynamic", "nodes", node_id, "members", agent.name]
                if dynamic
                else ["graph", "nodes", node_id]
            )
            return CompositeSessionTopology().member_address(
                ref,
                path,
                digest(submission_request(agent, None)["definition"]["steps"][0]),
                namespace="chat",
            )

        try:
            async with host(
                tmp_path,
                "deployment" if backend in {"deployment", "postgres-deployment"} else "ordinary",
                {"providers": {"default": provider}, "tools": tools, **options},
            ) as (client, engine, worker, system):

                def targets(*ids):
                    if system is not None:
                        system.targets.update(ids)

                async def settle(runtime, turn, session, item=None):
                    item = await pause(turn, 40) if item is None else item
                    owner = await runtime.aattach(r.RunRef.from_dict(item["ref"]))
                    command_id = "approve-" + turn.ref.run_id
                    args = (item["action_id"], item["digest"])
                    receipt = await owner.approve(*args, command_id=command_id)
                    assert receipt == await owner.approve(*args, command_id=command_id)
                    result = (await turn.wait(wait_timeout=55, terminal_only=True)).snapshot
                    if result.state != "succeeded":
                        history = await client.get_workflow_handle(turn.ref.run_id).fetch_history()
                        (tmp_path / "failed-turn.json").write_text(history.to_json())
                    assert result.state == "succeeded", (result.error, await turn.diagnostics())
                    await _eventually(session.status, lambda value: not value.busy, seconds=40)
                    if system is not None:
                        await system.count(0)
                    return result.result

                async with worker(), r.Runtime.from_temporal(engine) as runtime:
                    original = await runtime.open_session(definition, "source", command_id="open")
                    targets(workflow_id(original.ref.key))
                    source_address = original.ref.key.storage_key
                    assert (
                        await memory_call(
                            store.append,
                            engine.scope,
                            source_address,
                            {"role": "assistant", "content": "root-before-checkpoint"},
                            expected_revision=0,
                            message_id="before",
                        )
                        == 1
                    )
                    members = {
                        "first": member_address(original.ref, "reuse", first),
                        "second": member_address(original.ref, "answer", second),
                    }
                    for name, address in members.items():
                        assert (
                            await memory_call(
                                store.append,
                                engine.scope,
                                address,
                                {"role": "assistant", "content": "private-before-" + name},
                                expected_revision=0,
                                message_id="private-before",
                            )
                            == 1
                        )
                    source = await original.submit("source input", command_id="source", budget=64)
                    targets(source.ref.run_id)
                    assert await settle(runtime, source, original) == "record-2"
                    assert len(provider.outputs) == 2
                    assert "root-before-checkpoint" in provider.calls[-1]
                    assert (
                        await memory_call(
                            store.append,
                            engine.scope,
                            source_address,
                            {"role": "assistant", "content": "root-after-checkpoint"},
                            expected_revision=2,
                            message_id="later",
                        )
                        == 3
                    )
                    retained = await memory_call(store.read, engine.scope, source_address)
                    assert (
                        await memory_call(
                            store.append,
                            engine.scope,
                            members["second"],
                            {"role": "assistant", "content": "private-after-second"},
                            expected_revision=2,
                            message_id="private-after",
                        )
                        == 3
                    )
                    retained_members = {
                        name: await memory_call(store.read, engine.scope, address)
                        for name, address in members.items()
                    }
                    branch = await source.fork_from_checkpoint(
                        "reuse",
                        command_id="fork",
                        session_id="branch",
                        budget=64,
                        input="branch input",
                        **location,
                    )
                    targets(branch.ref.run_id, workflow_id(branch.turn.session.key))
                    target_address = branch.turn.session.key.storage_key
                    assert target_address != source_address
                    pending = await pause(branch, 40)
                async with worker(), r.Runtime.from_temporal(engine) as runtime:
                    original = await runtime.aattach(source.ref)

                    async def no_source_reads(*args, **kwargs):
                        raise AssertionError(
                            "Accepted fork must recover from its recorded snapshot"
                        )

                    with monkeypatch.context() as patch:
                        patch.setattr(checkpoint, "read_capsule", no_source_reads)
                        retry = await original.fork_from_checkpoint(
                            "reuse",
                            command_id="fork",
                            session_id="branch",
                            budget=64,
                            input="branch input",
                            **location,
                        )
                    assert (retry.ref, retry.receipt, retry.turn) == (
                        branch.ref,
                        branch.receipt,
                        branch.turn,
                    )
                    session = await runtime.aattach_session(branch.turn.session)
                    assert await retry.pending() == [pending]
                    assert await settle(runtime, retry, session, pending) == "record-3"
                    assert "root-before-checkpoint" in provider.calls[-1]
                    assert "root-after-checkpoint" not in provider.calls[-1]
                    assert "private-before-second" in provider.calls[-1]
                    assert "private-before-first" not in provider.calls[-1]
                    assert "private-after-second" not in provider.calls[-1]
                    assert (await memory_call(store.read, engine.scope, target_address))[0] == 1
                    assert await memory_call(store.read, engine.scope, source_address) == retained
                    before_follow = len(provider.calls)
                    follow = await session.submit("own follow-up", command_id="follow", budget=64)
                    targets(follow.ref.run_id)
                    assert await settle(runtime, follow, session) == "record-5"
                    for request in provider.calls[before_follow:]:
                        assert "root-before-checkpoint" in request
                        assert "root-after-checkpoint" not in request
                        assert "branch input" in request
                    follow_calls = provider.calls[before_follow:]
                    for name, other in (("first", "second"), ("second", "first")):
                        calls = [call for call in follow_calls if f"the {name} member" in call]
                        assert calls
                        assert all(
                            "private-before-" + name in call
                            and "private-before-" + other not in call
                            and "private-after-second" not in call
                            for call in calls
                        )
                    for node_id, agent, expected in (("reuse", first, 1), ("answer", second, 2)):
                        original_address = members[agent.name]
                        branch_address = member_address(branch.turn.session, node_id, agent)
                        assert branch_address != original_address
                        assert (
                            await memory_call(store.read, engine.scope, original_address)
                            == retained_members[agent.name]
                        )
                        assert (await memory_call(store.read, engine.scope, branch_address))[
                            0
                        ] == expected
                    revision, messages = await memory_call(store.read, engine.scope, target_address)
                    assert revision == 2
                    assert [item["task"] for item in messages] == ["branch input", "own follow-up"]
                    assert await memory_call(store.read, engine.scope, source_address) == retained
                    for name, identity in (
                        ("source", source.ref.run_id),
                        ("branch", branch.ref.run_id),
                        ("follow", follow.ref.run_id),
                        ("coordinator", workflow_id(branch.turn.session.key)),
                    ):
                        history = await client.get_workflow_handle(identity).fetch_history()
                        (tmp_path / (name + ".json")).write_text(history.to_json())
                        await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            if redis is not None:
                await store.aclose()
                await redis.aclose()
            elif postgres_store is None:
                store.store.close()

    async def run():
        if backend.startswith("postgres"):
            async with postgres_checkpoint_store() as store:
                await scenario(store)
        else:
            await scenario()

    asyncio.run(asyncio.wait_for(run(), 220))


@pytest.mark.parametrize("damage", ["scope", "address", "revision", "destination", "resource"])
def test_inherited_root_recall_refuses_changed_physical_or_page_identity(damage):
    from relf_agent.errors import DefinitionMismatch, ValidationError
    from relf_agent.temporal_external_session_fork import project, validate_recall
    from relf_agent.temporal_session_data_state import references

    from .test_temporal_parent_session import parent, read_response

    original, session, store = parent()
    scope = r.Scope(**session.scope)
    store.append(
        scope,
        session.key.storage_key,
        {"role": "assistant", "content": "bounded original"},
        expected_revision=0,
        message_id="source",
    )
    action, request = original.next_session_operation()
    snapshot = read_response(original, session, store, request)
    snapshot["session_data"]["revision"] = 1
    snapshot["session_data_references"] = references(snapshot["session_data"])
    original.accept_session_root(action["id"], snapshot)
    inherited = project(original)
    destination = replace(session.key, session_id="destination")
    kwargs = {"namespace_id": session.namespace_id, "destination": destination}
    validate_recall(inherited, original.manifest, session.scope, **kwargs)

    evidence = inherited[0]["evidence"]
    if damage == "scope":
        evidence["scope"] = {**evidence["scope"], "principal": "elsewhere"}
    elif damage == "address":
        evidence["address"] = destination.storage_key
    elif damage == "revision":
        evidence["revision"] += 1
    elif damage == "destination":
        kwargs["destination"] = session.key
    else:
        kwargs["destination"] = replace(destination, resource_id="f" * 64)
    with pytest.raises((DefinitionMismatch, ValidationError)):
        validate_recall(inherited, original.manifest, session.scope, **kwargs)
