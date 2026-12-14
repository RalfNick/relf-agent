import ast
import asyncio
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
from contextlib import aclosing, closing, contextmanager
from pathlib import Path

import httpx
import pytest

from relf_agent.starter import create_starter

from .test_starter import installed_wheel as _installed_wheel

installed_wheel = _installed_wheel


def test_default_a2a_starter_is_installed_and_authentication_is_explicit(tmp_path):
    project = create_starter(tmp_path / "service", template="a2a")
    assert project.template == "a2a"
    source = (tmp_path / "service/agent_app/runtime.py").read_text()
    assert "RALF_A2A_TOKEN" in source
    assert "LocalA2AService" in source
    assert "OPENAI_API_KEY" not in source
    ast.parse(source)


def test_a2a_starter_serves_rest_only_when_requested(tmp_path):
    pytest.importorskip("uvicorn")
    project = tmp_path / "rest-service"
    create_starter(project, template="a2a")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    headers = {"A2A-Version": "1.0", "Authorization": "Bearer local-test-owner"}
    source = Path(__file__).resolve().parents[1] / "src"
    source = source if source.is_dir() else None
    with serve(project, sys.executable, port, source=source):
        with httpx.Client(trust_env=False, headers=headers) as http:
            assert http.get(origin + "/a2a/tasks").status_code == 404
    with serve(project, sys.executable, port, "--rest", source=source):
        with httpx.Client(trust_env=False, headers=headers) as http:
            card = http.get(origin + "/.well-known/agent-card.json").json()
            assert {
                "url": origin + "/a2a",
                "protocolBinding": "HTTP+JSON",
                "protocolVersion": "1.0",
            } in card["supportedInterfaces"]
            response = http.post(
                origin + "/a2a/message:send",
                json={
                    "message": {
                        "messageId": "rest-starter",
                        "role": "ROLE_USER",
                        "parts": [{"text": "hello"}],
                    },
                },
            )
            response.raise_for_status()
            task = response.json()["task"]
            assert task["status"]["state"] == "TASK_STATE_COMPLETED"
            listing = http.get(origin + "/a2a/tasks", params={"includeArtifacts": "true"}).json()
            assert listing["tasks"][0]["id"] == task["id"]
            assert listing["tasks"][0]["artifacts"] == task["artifacts"]


@contextmanager
def serve(project, python, port, *options, source=None):
    env = {"PATH": os.environ.get("PATH", ""), "RALF_A2A_TOKEN": "local-test-owner"}
    if source is not None:
        env["PYTHONPATH"] = str(source)
    with (project / "service.log").open("w") as log:
        process = subprocess.Popen(
            [str(python), "-m", "agent_app", "serve", "--port", str(port), *options],
            cwd=project,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    try:
        deadline = time.monotonic() + 10
        with httpx.Client(trust_env=False) as client:
            while time.monotonic() < deadline and process.poll() is None:
                try:
                    if (
                        client.get(
                            f"http://127.0.0.1:{port}/.well-known/agent-card.json", timeout=0.2
                        ).status_code
                        == 200
                    ):
                        break
                except httpx.HTTPError:
                    time.sleep(0.01)
            else:
                pytest.fail("Starter startup failed: " + (project / "service.log").read_text())
        yield
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


@pytest.mark.parametrize("installed", [False, True])
def test_real_source_and_installed_starter_run_replay_restart_and_explicit_auth(
    tmp_path, installed_wheel, installed
):
    pytest.importorskip("uvicorn")
    from relf_agent import A2AClient, SQLiteStore

    python = installed_wheel[0] if installed else sys.executable
    project = tmp_path / "service"
    create_starter(project, template="a2a")
    rejected = subprocess.run(
        [str(python), "-m", "agent_app", "serve"],
        cwd=project,
        env={"PATH": os.environ.get("PATH", "")},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert rejected.returncode == 2
    assert "RALF_A2A_TOKEN" in rejected.stderr
    assert not (project / ".ralf").exists()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]

    async def request():
        client = A2AClient(
            f"http://127.0.0.1:{port}/rpc", headers={"Authorization": "Bearer local-test-owner"}
        )
        try:
            task = await client.send_message("first", "hello")
            async with asyncio.timeout(5):
                while task["status"]["state"] != "completed":  # noqa: ASYNC110 -- remote polling
                    await asyncio.sleep(0.01)
                    task = await client.get_task(task["id"])
            assert task["artifacts"][0]["parts"][0]["data"]["result"] == {"echo": "hello"}
            assert (await client.send_message("first", "hello"))["id"] == task["id"]
            return task
        finally:
            await client.aclose()

    source = None if installed else Path(__file__).resolve().parents[1] / "src"
    if source is not None and not source.is_dir():
        source = None
    with serve(project, python, port, source=source):
        first = asyncio.run(request())
    with serve(project, python, port, source=source):
        second = asyncio.run(request())
        assert first == second
    with SQLiteStore(project / ".ralf/runs.sqlite", readonly=True) as store:
        assert store.conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
        assert store.budget(first["id"])["spent"] == 1


def test_installed_approval_demo_recovers_original_checkpoint_and_effect(tmp_path, installed_wheel):
    pytest.importorskip("uvicorn")
    from relf_agent import A2AClient

    python, relf = installed_wheel
    project = tmp_path / "approval-demo"
    subprocess.run(
        [relf, "init", project, "--template", "a2a"], cwd=tmp_path, check=True, timeout=10
    )
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    url = f"http://127.0.0.1:{port}/rpc"
    auth = {"Authorization": "Bearer local-test-owner"}

    def invoke(*arguments):
        result = subprocess.run(
            [python, "-m", "agent_app", "client", "--url", url, *arguments],
            cwd=project,
            env={"PATH": os.environ.get("PATH", ""), "RALF_A2A_TOKEN": "local-test-owner"},
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    async def wait_for(task_id, state):
        async with aclosing(A2AClient(url, headers=auth)) as client, asyncio.timeout(5):
            while True:
                task = await client.get_task(task_id)
                actual = task["metadata"]["ralf"]["state"]
                if actual == state:
                    return task
                assert actual not in {"failed", "cancelled", "succeeded"}, task
                await asyncio.sleep(0.02)

    with serve(project, python, port, "--approval-demo"):
        task_id = invoke("--input", "ORDER-7", "--command-id", "submit")["id"]
        asyncio.run(wait_for(task_id, "waiting_approval"))
        checkpoint = invoke("--task", task_id, "--checkpoint", "prepare")
        assert checkpoint["run_id"] == task_id
        assert set(checkpoint["result_digests"]) == {"prepare"}
        before = invoke("--task", task_id, "--controls")
        (target,) = before["controls"]
        assert target["kind"] == "approval"
        ledger = project / ".ralf/runs.sqlite.orders.sqlite"
        assert not ledger.exists()

    approval = (
        "--task",
        target["ownerTaskId"],
        "--decision",
        "approve",
        "--action",
        target["actionId"],
        "--digest",
        target["targetDigest"],
        "--command-id",
        "decision",
    )
    with serve(project, python, port, "--approval-demo"):
        assert invoke("--task", task_id, "--controls") == before
        assert invoke("--task", task_id, "--checkpoint", "prepare") == checkpoint
        receipt = invoke(*approval)
        assert receipt["receipt"]["record_state"] == "durably_recorded"
        task = asyncio.run(wait_for(task_id, "succeeded"))
        assert task["artifacts"][0]["parts"][0]["data"]["result"] == {"order_id": "ORDER-7"}
        assert invoke(*approval) == receipt
        assert invoke("--input", "ORDER-7", "--command-id", "submit")["id"] == task_id

    with closing(sqlite3.connect(ledger)) as db:
        assert db.execute("SELECT order_id FROM orders").fetchall() == [("ORDER-7",)]
