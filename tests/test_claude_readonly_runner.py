"""Offline SDK and Docker control fixtures using the original Local Action."""

import asyncio
import json
import socket
import tempfile

import pytest

from relf_agent import (
    AgentSpec,
    DockerSandbox,
    InvocationContext,
    LocalEngine,
    ModelResponse,
    ToolCall,
    ToolRegistry,
)
from relf_agent.delegated_coding import register_coding_tool
from relf_agent.errors import CloseIncomplete, ValidationError
from relf_agent.executors import DispatchEnvelope
from relf_agent.local_delegated_coding import LocalCodingAuthority, _initial_state
from relf_agent.storage import SQLiteStore

from .helpers import ScriptedProvider


class OfflineSDK:
    def __init__(self, *, disconnect=False):
        self.disconnect = disconnect
        self.disconnected = False

    class ResultMessage:
        subtype = "success"
        is_error = False
        result = "diagnosis"

    def ClaudeAgentOptions(self, **options):
        assert options["tools"] == [] and options["setting_sources"] == []
        assert options["strict_mcp_config"] is True
        assert options["permission_mode"] == "dontAsk"
        assert options["extra_args"] == {"bare": None, "no-session-persistence": None}
        assert options["settings"] == '{"disableAllHooks":true}'
        return options

    def tool(self, name, description, schema):
        assert name == "read"
        return lambda handler: handler

    def create_sdk_mcp_server(self, *, name, tools):
        assert name == "relf_snapshot"
        return tools[0]

    def ClaudeSDKClient(self, *, options):
        sdk = self

        class Client:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                sdk.disconnected = True

            async def query(self, task):
                assert task == "inspect fixture"

            async def receive_response(self):
                if sdk.disconnect:
                    raise ConnectionError("offline SDK pipe closed")
                read = options["mcp_servers"]["relf_snapshot"]
                assert (await read({"path": "notes.txt"}))["content"][0]["text"] == "visible data"
                denied = await read({"path": "../private.txt"})
                assert denied["isError"] is True and "private" not in str(denied)
                yield OfflineSDK.ResultMessage()

        return Client()


@pytest.fixture
def native_control(monkeypatch):
    from relf_agent import docker_sandbox

    class Control:
        state = None
        launches = 0
        mode = "completed"
        hold_stop = False
        calls = []
        disconnected = False

        def __init__(self, *args):
            self.client = object()

        def json(self, method, path, **options):

            cls = type(self)
            if path == "info":
                return {
                    "ID": "fixture",
                    "OSType": "linux",
                    "ServerVersion": "fixture",
                    "SecurityOptions": ["name=seccomp,profile=builtin"],
                }
            if path.startswith("images/"):
                return {"Id": path.split("/")[1], "Os": "linux", "Config": {}}
            if path.startswith("containers/create?"):
                config = options["body"]
                assert config["NetworkDisabled"] and config["HostConfig"]["ReadonlyRootfs"]
                assert not config["HostConfig"].get("Binds")
                cls.launches += 1
                cls.state = {
                    "Id": "a" * 64,
                    "Config": {"Labels": config["Labels"]},
                    "State": {"Running": False, "Status": "created"},
                }
                cls.payload = json.loads(config["Cmd"][-1])
                return {"Id": cls.state["Id"]}
            if path.endswith("/json"):
                return cls.state
            raise AssertionError(path)

        def request(self, method, path, **options):
            from relf_agent.claude_readonly_worker import run_readonly

            cls = type(self)
            cls.calls.append(path.rsplit("/", 1)[-1])
            if path.endswith("/start"):
                cls.state["State"].update(Running=True, Status="running")
                if cls.mode in {"completed", "disconnected"}:
                    sdk = OfflineSDK(disconnect=cls.mode == "disconnected")
                    code = 0
                    try:
                        cls.output = json.dumps(asyncio.run(run_readonly(cls.payload, sdk)))
                    except ConnectionError:
                        code = 1
                    cls.disconnected = sdk.disconnected
                    cls.state["State"].update(Running=False, Status="exited", ExitCode=code)
            elif "/logs?" in path:
                data = getattr(cls, "output", "").encode()
                return 200, b"\1\0\0\0" + len(data).to_bytes(4, "big") + data if data else b""
            elif path.endswith("/kill"):
                if not cls.hold_stop:
                    cls.state["State"].update(Running=False, Status="exited", ExitCode=137)
            elif method == "DELETE":
                assert not cls.state["State"]["Running"]
                cls.state = None
            else:
                raise AssertionError(path)
            return 204, b""

        def close(self):
            pass

    monkeypatch.setattr(docker_sandbox, "DockerControl", Control)
    with tempfile.TemporaryDirectory(prefix="relf-claude-", dir="/tmp") as directory:
        listener = socket.socket(socket.AF_UNIX)
        try:
            path = directory + "/docker.sock"
            listener.bind(path)
            yield Control, path
        finally:
            listener.close()


@pytest.mark.parametrize("mode", ["completed", "disconnected", "cancel", "denied", "cold"])
def test_claude_uses_original_action_and_stops_before_settlement(tmp_path, native_control, mode):
    from relf_agent.claude_readonly_runner import ClaudeReadOnlyRunner

    control, path = native_control
    control.mode = mode

    async def scenario():
        sandbox = DockerSandbox(
            path,
            "sha256:" + "a" * 64,
            version="1",
            lease_root_path=str(tmp_path / "leases"),
        )
        await sandbox.aopen()
        runner = ClaudeReadOnlyRunner(
            sandbox,
            documents={"notes.txt": "visible data"},
            model="fixture",
            cli_version="2.1.321",
        )
        tools = ToolRegistry()
        register_coding_tool(tools, runner, name="diagnose")
        engine = LocalEngine(
            SQLiteStore(tmp_path / "runs.sqlite"),
            tools=tools,
            providers={
                "default": ScriptedProvider(
                    [
                        ModelResponse(
                            tool_calls=(ToolCall("diagnose", {"task": "inspect fixture"}),)
                        ),
                        ModelResponse(output="fixture complete"),
                    ]
                )
            },
        )
        try:
            handle = engine.submit(
                AgentSpec("fixture", "fixture", tools=("diagnose",)), {}, command_id="original"
            )
            waiting = await engine.drive(handle.run_id)
            assert waiting.state == "waiting_approval" and control.launches == 0
            (approval,) = waiting.pending
            if mode == "denied":
                engine.approve(
                    handle.run_id,
                    approval["action_id"],
                    approval["digest"],
                    command_id="reject",
                    approved=False,
                )
                assert (await engine.drive(handle.run_id)).state == "failed"
                assert control.launches == 0
                return
            engine.approve(
                handle.run_id, approval["action_id"], approval["digest"], command_id="approve"
            )
            if mode == "cold":
                await recover_cold(engine, sandbox, runner, control, handle.run_id, tmp_path)
                return
            work = asyncio.create_task(engine.drive(handle.run_id))
            if mode == "cancel":
                control.hold_stop = True
                for _ in range(100):
                    if control.state is not None and control.state["State"]["Running"]:
                        break
                    await asyncio.sleep(0.025)
                else:
                    pytest.fail("Fixture container never ran")
                original = engine.cancel(handle.run_id, command_id="cancel")
                assert engine.cancel(handle.run_id, command_id="cancel") == original
                assert engine.status(handle.run_id).state == "cancelling"
                assert not work.done() and control.state["State"]["Running"]
                try:
                    with pytest.raises(CloseIncomplete) as close:
                        await runner.aclose(wait_timeout=0.05)
                    assert close.value.report == "Original Claude Sandbox execution is still owned"
                    assert runner.active_operations == 1 and control.state["State"]["Running"]
                finally:
                    control.hold_stop = False
            result = await asyncio.wait_for(work, 8)
            assert (
                result.state
                == {
                    "completed": "succeeded",
                    "disconnected": "waiting_reconciliation",
                    "cancel": "cancelled",
                }[mode]
            )
            assert control.state is None and control.launches == 1 and runner.active_operations == 0
            action = next(a for a in result.actions if a["kind"] == "tool")
            assert action["delegated_execution"]["stop"]["fenced"] is True
            if mode in {"completed", "disconnected"}:
                assert control.disconnected
            if mode == "completed":
                assert action["result"] == {"text": "diagnosis", "reads": 1, "denials": 1}
            else:
                assert "result_candidate" not in action["delegated_execution"]
                await engine.drive(handle.run_id)
                assert control.launches == 1
        finally:
            control.hold_stop = False
            await runner.aclose()
            engine.close()
            await sandbox.aclose()

    asyncio.run(scenario())


async def recover_cold(engine, sandbox, runner, control, run_id, tmp_path):
    """Emulate owner loss after the original CREATE, before any stop record."""
    with engine.store.transaction():
        run = engine.store.run(run_id)
        action = run["actions"][-1]
        tool = engine.tools.get("diagnose")
        attempt = action["id"] + ":1"
        envelope = DispatchEnvelope(
            InvocationContext(
                engine.scope, run_id, action["id"], attempt, action["effect_key"], engine.owner
            ),
            tool.manifest,
            action["arguments"],
            action["digest"],
        )
        engine.store.reserve(run_id, attempt, tool.spec.cost)
        action["attempts"].append({"id": attempt, "status": "executing"})
        action["status"] = "executing"
        state = _initial_state(engine, run, action, envelope, tool.handler)
        action["delegated_execution"] = state
        engine.store.save_run(run)
    authority = LocalCodingAuthority(engine, run_id, action["id"])
    request = runner._request(envelope)
    locator = runner._locator(envelope, request)
    binding = {
        "runner": runner.identity,
        "request": state["request"],
        "dispatch": state["request"]["dispatch"],
    }
    engine._active.add(run_id)
    try:
        assert authority.authorize("claude/start", locator, binding)["execute"]
        assert not authority.authorize("claude/start", locator, binding)["execute"]
    finally:
        engine._active.remove(run_id)
    key = locator["invocation_id"]
    container = sandbox._container_config(engine.scope, key, request)
    sandbox._control.json(
        "POST", "containers/create?name=" + sandbox._name(engine.scope, key), body=container
    )
    sandbox._control.request("POST", "containers/" + "a" * 64 + "/start")
    assert control.state["State"]["Running"]
    cancel = engine.cancel(run_id, command_id="cold-cancel")
    with pytest.raises(ValidationError, match="Stop pending delegated native work"):
        engine.close()
    engine.store.close()
    engine.coordinator.release()
    # Simulated process loss is only a fixture. Avoid re-closing the dead owner.
    engine._lifecycle = "closed"
    cold = LocalEngine(
        SQLiteStore(tmp_path / "runs.sqlite"), tools=engine.tools, providers=engine.providers
    )
    existing = control.state
    control.state = None
    try:
        assert cold.cancel(run_id, command_id="cold-cancel") == cancel
        assert (await cold.drive(run_id)).state == "cancelling"
        assert "stop" not in cold.store.run(run_id)["actions"][-1]["delegated_execution"]
        control.state = existing
        labels = existing["Config"]["Labels"]
        labels["ralf.sandbox.request"] = "different"
        assert (await cold.drive(run_id)).state == "cancelling"
        assert control.state["State"]["Running"]
        labels["ralf.sandbox.request"] = locator["request_digest"]
        assert (await cold.drive(run_id)).state == "cancelled"
        saved = cold.store.run(run_id)["actions"][-1]["delegated_execution"]
        assert saved["stop"]["invocation_id"] == key and saved["stop"]["native_id"] == "a" * 64
        assert saved["effect_case"] == "unknown"
        assert control.state is None and control.launches == 1
    finally:
        cold.close()
