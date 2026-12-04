import asyncio
from contextlib import aclosing

import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, ValidationError


class Provider:
    identity = {"kind": "tree-stream-fixture", "version": "1"}

    def __init__(self, release=None):
        self.release = release

    async def complete(self, messages, tools):
        raise AssertionError("The fixture must use streaming")

    async def stream(self, messages, tools):
        yield r.ModelStreamEvent("text", text="child")
        if self.release is not None:
            await self.release.wait()
        yield r.ModelStreamEvent("response", response=r.ModelResponse("done"))


def definition():
    review = r.TeamSpec("review", {"lookup": r.AgentSpec("lookup", "Look up the record")})
    return r.TeamSpec("team", {"reviewer": review}, child_budget=16)


def open_local(path, provider):
    engine = r.LocalEngine(
        r.SQLiteStore(path),
        providers={"default": r.StreamedModelProvider(provider, chunk_chars=1)},
        tools=r.ToolRegistry(),
        stream_updates=r.StreamUpdatePolicy(),
    )
    return r.Runtime(engine, owned=True)


async def collect(stream):
    async with aclosing(stream):
        return [row async for row in stream]


def key(row):
    return (row.path, row.event.cursor.after)


def test_nested_stream_reconnects_without_duplicates_after_reopen(tmp_path):
    async def run():
        path = tmp_path / "tree.sqlite"
        async with open_local(path, Provider()) as runtime:
            handle = await runtime.create_agent(definition()).submit("q", command_id="one")
            assert (
                await handle.wait(wait_timeout=5, terminal_only=True)
            ).snapshot.state == "succeeded"
            async with aclosing(handle.stream_tree_updates(follow=False)) as stream:
                prefix = []
                async for row in stream:
                    prefix.append(row)
                    if row.event.kind == "model_delta":
                        break
                checkpoint = stream.cursor.to_dict()
                assert checkpoint == prefix[-1].cursor.to_dict()
                assert len(prefix[-1].path) == 3
                assert checkpoint["positions"][-1]["after"] > 0
            ref = handle.ref
        async with open_local(path, Provider()) as runtime:
            handle = runtime.attach(ref)
            after = r.RunTreeCursor.from_dict(checkpoint)
            rest = await collect(handle.stream_tree_updates(after=after, follow=False))
            full = await collect(handle.stream_tree_updates(follow=False))
            assert {key(row) for row in prefix + rest} == {key(row) for row in full}
            assert len(prefix + rest) == len(full)
            for row in full:
                assert row.path[0] == ref.run_id
                assert row.path[-1] == row.event.cursor.run_id
                assert row.to_dict()["path"] == list(row.path)
            assert {row.event.kind for row in full if len(row.path) == 3} >= {
                "model_delta",
                "model_end",
            }
            checkpoint["positions"][-1]["run_id"] = "unrelated"
            bad = r.RunTreeCursor.from_dict(checkpoint)
            with pytest.raises(AuthorizationDenied, match="parent event"):
                await collect(handle.stream_tree_updates(after=bad, follow=False))

    asyncio.run(run())


def test_cancelling_pending_tree_read_keeps_execution_and_cursor(tmp_path):
    async def run():
        release = asyncio.Event()
        async with open_local(tmp_path / "live.sqlite", Provider(release)) as runtime:
            handle = await runtime.create_agent(definition()).submit("q", command_id="one")
            try:
                initial = handle.stream_tree_updates(poll_interval=0.01)
                async with aclosing(initial):
                    async with asyncio.timeout(3):
                        async for row in initial:
                            if row.event.kind == "model_delta":
                                break
                paused = handle.stream_tree_updates(follow=False, after=initial.cursor)
                await collect(paused)
                observer = handle.stream_tree_updates(after=paused.cursor, poll_interval=0.01)
                async with aclosing(observer):
                    reading = asyncio.create_task(anext(observer))
                    await asyncio.sleep(0.04)
                    assert not reading.done()
                    with pytest.raises(ValidationError, match="one consumer"):
                        await anext(observer)
                    reading.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await reading
                    assert observer.cursor == paused.cursor
                assert (await handle.status()).state == "running"
                release.set()
                async with asyncio.timeout(5):
                    rows = await collect(handle.stream_tree_updates(after=paused.cursor))
                assert any(row.event.kind == "model_end" for row in rows)
                assert (await handle.status()).state == "succeeded"
            finally:
                release.set()

    asyncio.run(run())


def test_cancelling_after_tree_read_completion_replays_undelivered_child_link(
    tmp_path, monkeypatch
):
    async def run():
        async with open_local(tmp_path / "handoff.sqlite", Provider()) as runtime:
            handle = await runtime.create_agent(definition()).submit("q", command_id="one")
            await handle.wait(wait_timeout=5, terminal_only=True)
            full = await collect(handle.stream_tree_updates(follow=False))
            index = next(
                i for i, row in enumerate(full) if row.event.source_kind == "child_submitted"
            )
            checkpoint, child_link = full[index - 1].cursor, full[index]
            stream = handle.stream_tree_updates(after=checkpoint, follow=False)
            read_next = stream._next

            async def cancel_before_handoff():
                row = await read_next()
                # Queue cancellation before the shield can wake the consumer.
                asyncio.get_running_loop().call_soon(reading.cancel)
                return row

            monkeypatch.setattr(stream, "_next", cancel_before_handoff)
            async with aclosing(stream):
                reading = asyncio.create_task(anext(stream))
                with pytest.raises(asyncio.CancelledError):
                    await reading
            assert stream.cursor == checkpoint
            resumed = await collect(handle.stream_tree_updates(after=stream.cursor, follow=False))
            assert resumed[0] == child_link
            assert {key(row) for row in resumed} == {key(row) for row in full[index:]}

    asyncio.run(run())


def test_parallel_tree_keeps_run_sequences_and_approval_authority(tmp_path):
    class ToolProvider(Provider):
        identity = {"kind": "tree-tool-fixture", "version": "1"}

        async def stream(self, messages, tools):
            yield r.ModelStreamEvent("text", text="child")
            if tools and not any(m["role"] == "tool" for m in messages):
                result = r.ModelResponse(tool_calls=[r.ToolCall("change", {}, "one")])
            else:
                result = r.ModelResponse("done")
            yield r.ModelStreamEvent("response", response=result)

    async def run():
        registry, effects = r.ToolRegistry(), []

        @registry.tool(
            effect="idempotent_write", requires_approval=True, context_parameter="context"
        )
        async def change(*, context):
            effects.append(context.effect_key)
            await r.emit_tool_delta({"applied": True})
            return True

        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "parallel.sqlite"),
            providers={"default": r.StreamedModelProvider(ToolProvider(), chunk_chars=1)},
            tools=registry,
            stream_updates=r.StreamUpdatePolicy(),
        )
        async with r.Runtime(engine, owned=True) as runtime:
            plan = r.GraphWorkflowSpec(
                "parallel",
                [
                    r.GraphNode("left", agent=r.AgentSpec("left", "Change", ("change",))),
                    r.GraphNode("right", agent=r.AgentSpec("right", "Read")),
                ],
                max_concurrency=2,
            )
            handle = await runtime.create_agent(plan).submit("q", command_id="p")
            async with asyncio.timeout(5):
                pending = []
                while not pending:
                    pending = await handle.pending()
                    if not pending:
                        await asyncio.sleep(0.01)
            before = await collect(handle.stream_tree_updates(follow=False))
            assert not effects and all(row.event.kind != "tool_delta" for row in before)
            approval = pending[0]
            approved = await handle.approve(
                approval["action_id"], approval["digest"], command_id="approve"
            )
            assert approved == await handle.approve(
                approval["action_id"], approval["digest"], command_id="approve"
            )
            async with asyncio.timeout(5):
                after = await collect(handle.stream_tree_updates(after=before[-1].cursor))
            assert len(effects) == 1
            assert {
                row.event.workflow_node for row in before + after if row.event.kind == "model_delta"
            } == {"left", "right"}
            assert all(row.path == (handle.ref.run_id,) for row in before + after)
            assert [row.event.data for row in after if row.event.kind == "tool_delta"] == [
                {"applied": True}
            ]
            assert len({key(row) for row in before + after}) == len(before + after)
            assert (await handle.status()).state == "succeeded"

    asyncio.run(run())


def test_topology_allowance_preserves_checkpoint_before_undiscovered_child(tmp_path):
    async def run():
        async with open_local(tmp_path / "limited.sqlite", Provider()) as runtime:
            handle = await runtime.create_agent(definition()).submit("q", command_id="one")
            assert (
                await handle.wait(wait_timeout=5, terminal_only=True)
            ).snapshot.state == "succeeded"
            limited = handle.stream_tree_updates(follow=False, max_runs=2)
            prefix = []
            with pytest.raises(ValidationError, match="topology allowance"):
                async with aclosing(limited):
                    async for row in limited:
                        prefix.append(row)
            assert limited.cursor == prefix[-1].cursor
            rest = await collect(handle.stream_tree_updates(after=limited.cursor, follow=False))
            full = await collect(handle.stream_tree_updates(follow=False))
            assert set(map(key, prefix + rest)) == set(map(key, full))
            other = await runtime.create_agent(r.AgentSpec("other", "Other")).submit(
                "q", command_id="two"
            )
            with pytest.raises(AuthorizationDenied, match="another root"):
                other.stream_tree_updates(after=limited.cursor)
            await other.wait(wait_timeout=5, terminal_only=True)
            pinned = handle.stream_tree_updates(follow=False, max_events=1)
            original = handle.ref
            handle.ref = other.ref
            first = (await collect(pinned))[0]
            assert first.path == (original.run_id,)
            assert first.event.cursor.run_id == original.run_id

    asyncio.run(run())
