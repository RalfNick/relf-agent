"""Real Web/SDK/SQLite/git integration with a scripted native peer and optional Docker tests."""

import os
import shutil
import time
from contextlib import asynccontextmanager
from unittest.mock import patch
from uuid import uuid4

from apps.web import repository, server
from apps.web.repository import git
from tests.connected_coding_fixture import connected_native_fixture
from tests.test_web_app_http import finish, serve, web_cli


class FixtureWorkflow(repository.RepositoryWorkflow):
    @asynccontextmanager
    async def register(self, directory, model, tools, executors):
        original = repository.ConnectedCodexCodingRunner

        def with_peer(root, **kwargs):
            peer = connected_native_fixture(directory, kwargs["connection"])
            # The first edit adds a failing test. The second edit fixes production code.
            edit = """test = workspace / 'test_encoding.py'
    if test.exists():
     (workspace / 'encoding.py').write_text("CODEC = 'utf-8-sig'\\n")
    else:
     test.write_text("from encoding import CODEC\\ndef test_bom():\\n    assert CODEC == 'utf-8-sig'\\n")"""
            code = peer.read_text()
            old = "if mode!='empty':(workspace/'answer.txt').write_text('fixture artifact\\n')"
            assert old in code
            peer.write_text(code.replace(old, edit))
            kwargs.update(docker_executable=str(peer), docker_host="unix:///fixture/docker.sock")
            return original(root, **kwargs)

        with patch.object(repository, "ConnectedCodexCodingRunner", with_peer):
            async with super().register(directory, "fixture", tools, executors) as dispatch:
                yield dispatch


async def offline_verdict(self, stage, command):
    assert command == "python -m pytest -q"
    assert (stage / "test_encoding.py").is_file()
    if "utf-8-sig" in (stage / "encoding.py").read_text():
        return 0, "1 passed"
    return 1, "FAILED test_encoding.py::test_bom - AssertionError"


def create_app(path):
    # Only called inside the isolated test server process.
    os.environ["OPENAI_API_KEY"] = "synthetic-fixture-only-0123456789"
    image = os.getenv("RELF_WEB_TEST_IMAGE")
    if not image:
        repository.RunRepositoryTests.run = offline_verdict
    workflow = FixtureWorkflow(
        [path.parent / "source"],
        path.parent / "worktrees",
        shutil.which("docker") if image else "fixture",
        os.getenv("DOCKER_HOST", "unix:///var/run/docker.sock"),
        image or "fixture",
    )
    return server.create_app(path, repository_workflow=workflow)


def test_web_repair_requires_new_approval_and_preserves_both_rounds(tmp_path):
    source, data = tmp_path / "source", tmp_path / "workspace"
    data.mkdir()
    git("init", "-b", "main", source)
    original = "CODEC = 'utf-8'\n"
    (source / "encoding.py").write_text(original)
    git("-C", source, "add", "encoding.py")
    git(
        "-C",
        source,
        "-c",
        "user.name=Example",
        "-c",
        "user.email=test@example.org",
        "commit",
        "-qm",
        "Initial",
    )
    session_id = uuid4().hex
    path = "/api/sessions/" + session_id
    with serve(data, factory="tests.test_web_repository_flow", timeout=30) as client:
        index = client.get("/api/sessions").raise_for_status().json()
        repo = index["repositories"][0]["id"]
        client.post(
            "/api/sessions", json={"id": session_id, "mode": "repository"}
        ).raise_for_status()
        base = {"repository": repo, "test_command": "python -m pytest -q"}
        for seq in (1, 2):
            body = {**base, "text": f"Change {seq}", "id": uuid4().hex}
            if seq == 2:
                body["previous_seq"] = 1
            turn = client.post(path + "/turns", json=body).raise_for_status().json()
            assert turn["seq"] == seq
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                current = client.get(path).raise_for_status().json()["turns"][-1]
                if current.get("approval") or current["state"] == "failed":
                    break
                time.sleep(0.05)
            assert current.get("approval"), current
            assert len(list((tmp_path / "worktrees").glob("web-repo-*"))) == seq - 1
            client.post(path + f"/turns/{seq}/approve", json=current["approval"]).raise_for_status()
            completed = finish(client, path, seq)
            assert completed["state"] == "succeeded", completed
            if seq == 1:
                assert completed["verification"]["failed_tests"] == ["test_encoding.py::test_bom"]
            else:
                assert completed["verification"]["test_exit"] == 0
            replay = client.post(path + "/turns", json=body).raise_for_status().json()
            assert replay["run_id"] == turn["run_id"]
        assert (source / "encoding.py").read_text() == original
        stale = {**body, "id": uuid4().hex}
        assert client.post(path + "/turns", json=stale).status_code == 409
        first, second = client.get(path).raise_for_status().json()["turns"]
        assert first["worktree"] == second["worktree"] and first["superseded"]
        assert "+def test_bom" not in second["increment"] and "+def test_bom" in second["diff"]
        assert "+CODEC = 'utf-8-sig'" in second["increment"]
        assert len((data / "native-submissions.jsonl").read_text().splitlines()) == 4
    backup = tmp_path / "snapshot"
    saved = web_cli(data, "--backup-to", backup)
    assert saved.returncode == 0, saved.stderr
    data.rename(tmp_path / "original")
    restored = web_cli(data, "--restore-from", backup)
    assert restored.returncode == 0, restored.stderr
    with serve(data) as client:
        history = client.get(path).raise_for_status().json()
        assert history["read_only"] and len(history["turns"]) == 2
        rejected = client.post(path + "/turns", json=stale)
        assert rejected.status_code == 409 and rejected.json()["error"] == "read_only"
        for seq, prior in enumerate((first, second), 1):
            assert history["turns"][seq - 1]["run_id"] == prior["run_id"]
            files = path + f"/turns/{seq}/artifacts/"
            assert client.get(files + "changes.patch").raise_for_status().text == prior["diff"]
            assert client.get(files + "CHANGELOG.md").raise_for_status().text == prior["result"]
            assert (
                f"Exit status: {2 - seq}" in client.get(files + "tests.txt").raise_for_status().text
            )
        assert client.get(files + "increment.patch").raise_for_status().text == second["increment"]
