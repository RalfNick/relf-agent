import asyncio

import pytest

import relf_agent as r
from relf_agent.errors import IdempotencyConflict, ValidationError

from .helpers import wait_for_completed_turn


@pytest.mark.parametrize("namespace", [None, "support"])
def test_graph_turn_checkpoint_creates_independent_session_and_recovers_approval(
    tmp_path, namespace
):
    async def scenario():
        writes = []
        tools = r.ToolRegistry()

        @tools.tool(effect="idempotent_write", requires_approval=True)
        async def seed():
            writes.append("seed")
            return "saved"

        @tools.tool(effect="idempotent_write", requires_approval=True)
        async def finish(label: str):
            writes.append(label)
            return label

        graph = r.GraphWorkflowSpec(
            "session-fork",
            [
                r.GraphNode("seed", tool="seed", input=r.Literal({})),
                r.GraphNode(
                    "finish",
                    tool="finish",
                    depends_on=("seed",),
                    input=r.InputMap({"label": r.ValueRef(path=("label",))}),
                ),
            ],
            output=r.ValueRef("finish"),
            input_schema={"type": "object", "required": ["label"]},
        )

        def host():
            store = r.SQLiteStore(tmp_path / "runs.sqlite")
            memory = r.SQLiteMemory(store)
            options = (
                {}
                if namespace is None
                else {
                    "conversation_resource": r.SessionBindingResource(
                        memory, namespaces=(namespace,), default_namespace=namespace
                    )
                }
            )
            return r.Runtime(
                r.LocalEngine(store, providers={}, tools=tools, session_store=memory, **options),
                owned=True,
            )

        async def approval(run):
            waiting = await run.wait_for_control(wait_timeout=5)
            assert waiting.wait_reason == "control_available"
            (item,) = waiting.controls
            return item

        async def apply(run, item, command_id):
            return await run.approve(item["action_id"], item["digest"], command_id=command_id)

        async def complete(session, run, label, *, count=2):
            for index in range(count):
                await apply(run, await approval(run), f"approve-{label}-{index}")
            result = await wait_for_completed_turn(session, run, wait_timeout=5)
            assert result.snapshot.result == label

        def conversation(runtime, session):
            _, messages = runtime.engine.sessions.read(
                runtime.engine.scope, session.key.storage_key
            )
            return [message["content"] for message in messages if message["agent"] == graph.name]

        async with host() as runtime:
            original = await runtime.open_session(graph, "customer", command_id="open")
            prior = await original.submit({"label": "prior"}, command_id="prior")
            await complete(original, prior, "prior")
            source = await original.submit({"label": "source"}, command_id="source")
            await complete(original, source, "source")
            later = await original.submit({"label": "later"}, command_id="later")
            await complete(original, later, "later")
            with pytest.raises(ValidationError, match="unused"):
                await source.fork_from_checkpoint("seed", session_id="customer", command_id="same")
            with pytest.raises(ValidationError, match="input"):
                await source.fork_from_checkpoint(
                    "seed", session_id="branch", command_id="invalid", input={}
                )
            fork = await source.fork_from_checkpoint(
                "seed", session_id="branch", command_id="fork", input={"label": "new"}
            )
            controls = await approval(fork)
            assert fork.turn.turn_seq == 1
            assert fork.turn.session.key.namespace == original.ref.key.namespace == namespace
            assert conversation(runtime, original.ref) == ["prior", "source", "later"]
            assert conversation(runtime, fork.turn.session) == ["prior"]
            assert writes == ["seed", "prior", "seed", "source", "seed", "later"]

        async with host() as runtime:
            source = await runtime.aattach(source.ref)
            retry = await source.fork_from_checkpoint(
                "seed", session_id="branch", command_id="fork", input={"label": "new"}
            )
            assert (retry.ref, retry.receipt, retry.turn) == (fork.ref, fork.receipt, fork.turn)
            with pytest.raises(IdempotencyConflict):
                await source.fork_from_checkpoint(
                    "seed", session_id="different", command_id="fork", input={"label": "new"}
                )
            assert await retry.pending() == [controls]
            first = await apply(retry, controls, "approve-branch")
            assert first == await apply(retry, controls, "approve-branch")
            branch = runtime.attach_session(retry.turn.session)
            result = await wait_for_completed_turn(branch, retry, wait_timeout=5)
            assert result.snapshot.result == "new"
            follow = await branch.submit({"label": "follow"}, command_id="follow")
            await complete(branch, follow, "follow")
            assert follow.turn.turn_seq == 2
            assert conversation(runtime, branch.ref) == ["prior", "new", "follow"]
            assert conversation(runtime, original.ref) == ["prior", "source", "later"]
            nested = await follow.fork_from_checkpoint(
                "seed", session_id="second-branch", command_id="second-fork"
            )
            await approval(nested)
            assert conversation(runtime, nested.turn.session) == ["prior", "new"]
            assert writes == [
                "seed",
                "prior",
                "seed",
                "source",
                "seed",
                "later",
                "new",
                "seed",
                "follow",
            ]

    asyncio.run(scenario())
