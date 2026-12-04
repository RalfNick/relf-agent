"""The declined original Action remains undispatched while the model can respond."""

import asyncio
import json

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

FEEDBACK = {"error": {"code": "approval_rejected"}, "executed": False}


class Provider:
    identity = {"kind": "approval-feedback-fixture", "version": "1"}

    def __init__(self, seen, *, propose_again=False):
        self.seen, self.propose_again = seen, propose_again

    async def complete(self, messages, tools):
        outputs = [
            (m["tool_call_id"], json.loads(m["content"])) for m in messages if m["role"] == "tool"
        ]
        self.seen.append(outputs)
        if not outputs or self.propose_again and len(outputs) == 1:
            return r.ModelResponse(tool_calls=[r.ToolCall("write", {}, f"request-{len(outputs)}")])
        return r.ModelResponse(output=outputs[-1][1])


def register(effects, *, feedback):
    tools = r.ToolRegistry()

    @tools.tool(
        name="write",
        effect="idempotent_write",
        requires_approval=True,
        cost=3,
        **({"approval_rejection": "model_feedback"} if feedback else {}),
    )
    async def write() -> dict:
        effects.append("executed")
        return {"written": True}

    return tools


@pytest.mark.parametrize("feedback", [False, True])
def test_local_approval_rejection_feedback_keeps_original_action_closed(tmp_path, feedback):
    async def run():
        path = tmp_path / "feedback.sqlite"
        seen, effects = [], []

        def runtime():
            return r.Runtime(
                r.LocalEngine(
                    r.SQLiteStore(path),
                    providers={"default": Provider(seen, propose_again=feedback)},
                    tools=register(effects, feedback=feedback),
                ),
                owned=True,
            )

        async with runtime() as host:
            handle = await host.create_agent(r.AgentSpec("agent", "Use write", ("write",))).submit(
                "task", command_id="submit"
            )
            assert (await handle.wait(wait_timeout=5)).snapshot.state == "waiting_approval"
            (pending,) = await handle.pending()
            ref = handle.ref
        async with runtime() as host:
            handle = await host.aattach(ref)
            target = (pending["action_id"], pending["digest"])
            denial = await handle.approve(*target, command_id="deny", approved=False)
            assert await handle.approve(*target, command_id="deny", approved=False) == denial
            result = (await handle.wait(wait_timeout=5)).snapshot
            original = next(action for action in result.actions if action["id"] == target[0])
            assert original["status"] == "failed" and original["approved"] is False
            assert original["attempts"] == [] and original.get("receipt") is None
            assert not effects
            if not feedback:
                assert result.state == "failed" and result.error == {"code": "approval_rejected"}
                assert seen == [[]]
                return
            assert result.state == "waiting_approval"
            assert seen == [[], [("request-0", FEEDBACK)]]
            (new,) = await handle.pending()
            assert new["action_id"] != pending["action_id"]
            with pytest.raises(ValidationError, match="does not match"):
                await handle.approve(*target, command_id="try-old")
            assert not effects
            await handle.approve(new["action_id"], new["digest"], command_id="approve-new")
            done = (await handle.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert done.state == "succeeded" and done.result == {"written": True}
            assert effects == ["executed"]
            assert (await handle.diagnostics()).budget["spent"] == 6

    asyncio.run(asyncio.wait_for(run(), 20))


def test_feedback_requires_an_approval_gate():
    with pytest.raises(ValidationError, match="approval"):
        r.ToolSpec("write", "Write", {"type": "object"}, approval_rejection="model_feedback")
    assert "approval_rejection" not in register([], feedback=False).get("write").manifest
    assert (
        register([], feedback=True).get("write").manifest["approval_rejection"] == "model_feedback"
    )


@pytest.mark.parametrize("mode", ["parallel", "direct"])
def test_feedback_only_flows_to_original_model_frame(tmp_path, mode):
    async def run():
        seen, effects = [], []
        tools = register(effects, feedback=True)
        agent = r.AgentSpec("writer", "Request approval", ("write",))
        writer = (
            r.GraphNode("writer", agent=agent)
            if mode == "parallel"
            else r.GraphNode("writer", tool="write")
        )
        graph = r.GraphWorkflowSpec(
            "graph",
            [writer],
            output=r.ValueRef("writer"),
            **({"max_concurrency": 2} if mode == "parallel" else {}),
        )
        engine = r.LocalEngine(
            r.SQLiteStore(tmp_path / "feedback-graph.sqlite"),
            providers={"default": Provider(seen)},
            tools=tools,
        )
        async with r.Runtime(engine, owned=True) as host:
            handle = await host.create_agent(graph).submit({}, command_id="submit")
            assert (await handle.wait(wait_timeout=5)).snapshot.state == "waiting_approval"
            (target,) = await handle.pending()
            await handle.approve(
                target["action_id"], target["digest"], command_id="deny", approved=False
            )
            result = (await handle.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert not effects, result
            if mode == "parallel":
                assert result.state == "succeeded" and result.result == FEEDBACK
                assert seen == [[], [("request-0", FEEDBACK)]]
            else:
                assert result.state == "failed" and result.error == {"code": "approval_rejected"}
                assert not seen

    asyncio.run(asyncio.wait_for(run(), 20))


def test_local_feedback_commits_before_resume_and_preserves_the_tool_group(tmp_path):
    class BatchProvider:
        identity = {"kind": "approval-feedback-batch-fixture", "version": "1"}

        async def complete(self, messages, tools):
            replies = [
                (message["tool_call_id"], json.loads(message["content"]))
                for message in messages
                if message["role"] == "tool"
            ]
            seen.append(replies)
            if not replies:
                return r.ModelResponse(
                    tool_calls=[
                        r.ToolCall("write", {}, "first"),
                        r.ToolCall("read", {}, "second"),
                    ]
                )
            return r.ModelResponse(output="explained")

    seen, writes, reads = [], [], []
    tools = register(writes, feedback=True)

    @tools.tool(name="read", effect="read_only")
    async def lookup():
        reads.append("read")
        return {"available": True}

    def engine():
        return r.LocalEngine(
            r.SQLiteStore(tmp_path / "commit.sqlite"),
            providers={"default": BatchProvider()},
            tools=tools,
        )

    with engine() as original:
        spec = r.AgentSpec("agent", "Check after approval", ("read", "write"))
        handle = original.submit(spec, "task", command_id="submit")
        paused = asyncio.run(original.drive(handle.run_id))
        assert paused.state == "waiting_approval"
        (target,) = paused.pending
        args = (handle.run_id, target["action_id"], target["digest"])
        receipt = original.approve(*args, command_id="deny", approved=False)
        assert seen == [[]] and not writes and not reads
    with engine() as restored:
        assert restored.approve(*args, command_id="deny", approved=False) == receipt
        done = asyncio.run(restored.drive(handle.run_id))
        assert done.state == "succeeded" and done.result == "explained"
        assert seen == [[], [("first", FEEDBACK), ("second", {"available": True})]]
        assert reads == ["read"] and not writes
        assert restored.diagnostics(handle.run_id).budget["spent"] == 3
