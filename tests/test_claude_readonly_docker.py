"""Opt-in real Docker, SDK and CLI acceptance with a loopback-only model fixture."""

import asyncio
import os

import pytest

from relf_agent import AgentSpec, DockerSandbox, LocalEngine, ModelResponse, ToolCall, ToolRegistry
from relf_agent.claude_readonly_runner import ClaudeReadOnlyRunner
from relf_agent.delegated_coding import register_coding_tool
from relf_agent.docker_sandbox_transport import decode_logs
from relf_agent.storage import SQLiteStore

from .fixtures.claude_offline_backend import FINAL_TEXT, MODEL, TOOL, response
from .helpers import ScriptedProvider


def test_loopback_fixture_checks_the_tool_inventory_and_both_read_outcomes():
    request = {"model": MODEL, "tools": [{"name": TOOL}], "messages": []}
    verdict, call = response(request)
    assert verdict == "tool_use" and call["input"] == {"path": "notes.txt"}
    content = [
        {
            "type": "tool_result",
            "tool_use_id": call["id"],
            "content": [{"type": "text", "text": "visible fixture"}],
        }
    ]
    request["messages"].append({"content": content})
    verdict, call = response(request)
    assert verdict == "tool_use" and call["input"] == {"path": "../private.txt"}
    content.append(
        {
            "type": "tool_result",
            "tool_use_id": call["id"],
            "content": [{"type": "text", "text": "Snapshot file denied"}],
        }
    )
    assert response(request) == ("end_turn", {"type": "text", "text": FINAL_TEXT})
    request["tools"].append({"name": "Write"})
    with pytest.raises(AssertionError):
        response(request)


def _reached_fixture(sandbox, scope, identity, native):
    sandbox._inspect(scope, identity, native)
    _, logs = sandbox._control.request("GET", f"containers/{native}/logs?stdout=1&stderr=1")
    _, stderr, truncated = decode_logs(logs, max_bytes=1048576)
    assert not truncated
    assert "RELF_OFFLINE_CLAUDE_CONTRACT_MISMATCH" not in stderr
    return "RELF_OFFLINE_CLAUDE_REQUEST" in stderr


@pytest.mark.parametrize("cancel", [False, True])
def test_fixed_claude_sdk_cli_and_docker_end_to_end(tmp_path, cancel):
    image = os.getenv("RELF_CLAUDE_OFFLINE_IMAGE")
    socket = os.getenv("RELF_CLAUDE_OFFLINE_SOCKET")
    if not image or not socket:
        pytest.skip("requires the fixed local offline Claude image and Docker socket")

    async def scenario():
        sandbox = DockerSandbox(
            socket,
            image,
            version="claude-offline-0.2.189-2.1.332",
            memory_bytes=1073741824,
            lease_root_path=str(tmp_path / "leases"),
        )
        await sandbox.aopen()
        runner = ClaudeReadOnlyRunner(
            sandbox,
            documents={"notes.txt": "visible fixture"},
            model=MODEL,
            cli_version="2.1.332",
            timeout=90,
        )
        task = "wait for offline cancellation" if cancel else "inspect offline snapshot"
        tools = ToolRegistry()
        register_coding_tool(tools, runner, name="inspect_snapshot")
        provider = ScriptedProvider(
            [
                ModelResponse(tool_calls=(ToolCall("inspect_snapshot", {"task": task}),)),
                ModelResponse(output="outer task finished"),
            ]
        )
        engine = LocalEngine(
            SQLiteStore(tmp_path / "runs.sqlite"), tools=tools, providers={"default": provider}
        )
        work = None
        try:
            handle = engine.submit(
                AgentSpec("offline", "Inspect", tools=("inspect_snapshot",)),
                {},
                command_id="original",
            )
            waiting = await engine.drive(handle.run_id)
            (approval,) = waiting.pending
            engine.approve(
                handle.run_id, approval["action_id"], approval["digest"], command_id="approve"
            )
            work = asyncio.create_task(engine.drive(handle.run_id))
            if cancel:
                async with asyncio.timeout(65):
                    while not work.done():
                        if runner._active is not None:
                            envelope, key, _ = runner._active
                            scope = envelope.context.scope
                            observed = await sandbox.observe(scope, key)
                            if observed.state == "running" and await sandbox._tracked(
                                _reached_fixture, sandbox, scope, key, observed.native_id
                            ):
                                break
                        await asyncio.sleep(0.05)
                    else:
                        pytest.fail("Run exited before the real CLI reached loopback")
                receipt = engine.cancel(handle.run_id, command_id="cancel")
                assert engine.cancel(handle.run_id, command_id="cancel") == receipt
            result = await asyncio.wait_for(asyncio.shield(work), 100)
            assert result.state == ("cancelled" if cancel else "succeeded"), result.error
            action = next(a for a in result.actions if a["kind"] == "tool")
            proof = action["delegated_execution"]["stop"]
            assert proof["fenced"] and proof["retired"] and runner.active_operations == 0
            assert (
                await sandbox.observe(engine.scope, proof["invocation_id"])
            ).state == "not_found"
            if cancel:
                assert "result_candidate" not in action["delegated_execution"]
            else:
                assert action["result"] == {"text": FINAL_TEXT, "reads": 1, "denials": 1}
        finally:
            if work is not None and not work.done():
                await runner.aclose(wait_timeout=30)
                await asyncio.wait_for(asyncio.shield(work), 30)
            await runner.aclose()
            engine.close()
            await sandbox.aclose()

    asyncio.run(scenario())
