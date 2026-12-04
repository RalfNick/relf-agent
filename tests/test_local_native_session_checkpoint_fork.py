"""Local checkpoint branches isolate native model publications across SQLite recovery."""

import asyncio

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.local_native_history_publication import completed_episodes
from relf_agent.runtime_builder import EchoProvider
from relf_agent.session_model_history import native_history_address

from .test_local_session_history_compositions import MemberProvider


class NativeForkPlanner:
    identity = {"kind": "native-fork-dag", "version": "1"}

    async def plan(self, request, caller):
        return r.DAGProposal(
            [
                r.DAGNode("seed", "seed"),
                r.DAGNode("answer", "answer", depends_on=("seed",)),
            ],
            output=r.ValueRef("answer"),
        )


@pytest.mark.parametrize("kind", ["serial", "parallel", "dynamic"])
def test_local_native_branch_recovers_and_publishes_to_its_own_stream(tmp_path, monkeypatch, kind):
    from relf_agent import local_native_session_fork

    async def scenario():
        requests, effects = [], []
        tools = r.ToolRegistry()

        @tools.tool(effect="read_only", requires_approval=True)
        async def lookup():
            effects.append("lookup")
            return {"evidence": "exact lookup result"}

        seed = r.AgentSpec("seed", "Seed marker.", provider="seed")
        answer = r.AgentSpec("answer", "member-answer", tools=("lookup",))
        members = {"seed": seed, "answer": answer}
        if kind == "dynamic":
            graph = r.DynamicWorkflowSpec(
                "native-fork",
                members,
                plan_mode="dag",
                planner="native-fork",
                child_budget=32,
                input_schema={"type": "string"},
            )
            location = {"plan_revision": 0}
        else:
            graph = r.GraphWorkflowSpec(
                "native-fork",
                [
                    r.GraphNode("seed", agent=seed),
                    r.GraphNode("answer", agent=answer, depends_on=("seed",)),
                ],
                max_concurrency=2 if kind == "parallel" else 1,
                output=r.ValueRef("answer"),
                input_schema={"type": "string"},
            )
            location = {}

        def host():
            store = r.SQLiteStore(tmp_path / "native.sqlite")
            return r.Runtime(
                r.LocalEngine(
                    store,
                    providers={"default": MemberProvider(requests), "seed": EchoProvider("seed")},
                    tools=tools,
                    model_continuation=True,
                    model_history=r.CompleteModelHistory(scope="session"),
                    planners={"native-fork": NativeForkPlanner()},
                    session_store=r.SQLiteMemory(store),
                ),
                owned=True,
            )

        def database_schema(runtime):
            return runtime.engine.store.conn.execute(
                "SELECT value FROM metadata WHERE key='schema_version'"
            ).fetchone()[0]

        async def waiting(run):
            outcome = await run.wait_for_control(wait_timeout=5)
            assert outcome.wait_reason == "control_available", outcome
            (item,) = outcome.controls
            return item

        async def finish(runtime, session, run, item=None):
            item = await waiting(run) if item is None else item
            owner = await runtime.aattach(r.RunRef.from_dict(item["ref"]))
            args = item["action_id"], item["digest"]
            command = "approve-" + run.ref.run_id
            receipt = await owner.approve(*args, command_id=command)
            assert await owner.approve(*args, command_id=command) == receipt
            snapshot = (await run.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert snapshot.state == "succeeded", (snapshot.error, await run.diagnostics())
            async with asyncio.timeout(3):
                while (await session.status()).busy:  # noqa: ASYNC110 - observe Session quiescence
                    await asyncio.sleep(0.01)
            root = runtime.engine.store.run(run.ref.run_id)
            (episode,) = [
                record["envelope"]
                for _, _, record in completed_episodes(runtime.engine, root)
                if record["envelope"]["history"][0]["content"] == "member-answer"
            ]
            return episode

        async with host() as runtime:
            session = await runtime.open_session(graph, "origin", command_id="open")
            prior = await session.submit("prior-task", command_id="prior", budget=80)
            earlier = await finish(runtime, session, prior)
            source = await session.submit("source-task", command_id="source", budget=80)
            source_episode = await finish(runtime, session, source)
            later = await session.submit("later-task", command_id="later", budget=80)
            later_episode = await finish(runtime, session, later)
            initial = len(requests)
            options = dict(session_id="branch", command_id="fork", input="branch-task", budget=80)
            assert database_schema(runtime) == "13"
            with pytest.raises(ValidationError, match="input"):
                await source.fork_from_checkpoint("seed", **{**options, "input": {}}, **location)
            assert database_schema(runtime) == "13"
            assert runtime.engine.sessions.read(runtime.engine.scope, "branch") == (0, [])
            branch = await source.fork_from_checkpoint("seed", **options, **location)
            assert database_schema(runtime) == "17"
            item = await waiting(branch)
            assert len(requests) == initial + 1
            assert requests[initial][: len(earlier["history"])] == earlier["history"]
            assert requests[initial][len(earlier["history"])] == {
                "role": "user",
                "content": "branch-task",
            }

        async with host() as runtime:
            source = await runtime.aattach(source.ref)

            def cannot_capture(*args, **kwargs):
                raise AssertionError("Duplicate submission must reuse the original native snapshot")

            with monkeypatch.context() as patch:
                patch.setattr(local_native_session_fork, "capture", cannot_capture)
                retry = await source.fork_from_checkpoint("seed", **options, **location)
            assert (retry.ref, retry.turn, retry.receipt) == (
                branch.ref,
                branch.turn,
                branch.receipt,
            )
            assert await retry.pending() == [item]
            session = runtime.attach_session(retry.turn.session)
            branched = await finish(runtime, session, retry, item)
            assert branched["stream"] != earlier["stream"]
            index = len(requests)
            follow = await session.submit("follow-task", command_id="follow", budget=80)
            followed = await finish(runtime, session, follow)
            expected = [*earlier["history"], *branched["history"][1:]]
            assert requests[index][: len(expected)] == expected
            assert followed["stream"] == branched["stream"]
            assert effects == ["lookup"] * 5
            backend = runtime.engine.sessions
            scope = runtime.engine.scope
            assert backend.read(scope, native_history_address(earlier["stream"])) == (
                3,
                [earlier, source_episode, later_episode],
            )
            assert backend.read(scope, native_history_address(branched["stream"])) == (
                2,
                [branched, followed],
            )
            index = len(requests)
            nested = await follow.fork_from_checkpoint(
                "seed",
                session_id="nested",
                command_id="fork-again",
                input="nested-task",
                budget=80,
                **location,
            )
            await waiting(nested)
            assert requests[index][: len(expected)] == expected
            assert requests[index][len(expected)] == {"role": "user", "content": "nested-task"}
            await nested.cancel(command_id="cancel-nested")
            assert (
                await nested.wait(wait_timeout=5, terminal_only=True)
            ).snapshot.state == "cancelled"
            assert effects == ["lookup"] * 5

            if kind == "serial":
                from relf_agent.local_sessions import LocalSessionAuthority

                authority = LocalSessionAuthority(runtime.engine, follow.ref.authority_locator)
                state = authority.validate(session.ref)
                with runtime.engine.store.transaction():
                    state["fork_native_history"] = []
                    authority.store.save(state, expected_revision=state["revision"])
                with pytest.raises(DefinitionMismatch, match="recall changed"):
                    await follow.fork_from_checkpoint(
                        "seed", session_id="damaged", command_id="damaged-fork", budget=80
                    )
                assert backend.read(scope, "damaged") == (0, [])

    asyncio.run(scenario())
