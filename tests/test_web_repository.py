import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from apps.web.repository import Repository, WorkspaceTasks
from apps.web.worktree import GIT_ENV
from relf_agent.errors import ValidationError


def git(path, *args):
    return subprocess.check_output(["git", "-C", str(path), *args], text=True, env=GIT_ENV).strip()


def test_concurrent_request_id_is_bound_to_exactly_one_task(tmp_path):
    gate = Barrier(2)

    class Checkout:
        id = "one"
        path = tmp_path / "repo"

        def git(self, *args):
            gate.wait(timeout=5)
            return b"a" * 40

    tasks = WorkspaceTasks(tmp_path / "tasks", tmp_path / "trees", [Checkout()])
    key = "a" * 32

    def admit(prompt):
        try:
            return tasks.admit(key, "one", prompt, "pytest")
        except ValidationError:
            return None

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(admit, ("first", "second")))
    assert [item for item in results if item] == [tasks.load(key)]


def test_only_failed_test_identifiers_are_suggested_for_a_repair():
    from apps.web.repository import failure_hints

    log = """$ pytest
FAILED ../outside.py::test_foo
\x1b[31mFAILED tests/test_utils.py::test_add[user-value]\x1b[0m - AssertionError: private
FAILED tests/test_utils.py::test_add[other]
ERROR tests/test_parser.py::Parser::test_bom - invalid
FAILED tests/test_parser.py::test_read;unexpected
FAILED http://example.org
Exit status: 1
"""
    assert failure_hints(log) == [
        "tests/test_utils.py::test_add",
        "tests/test_parser.py::Parser::test_bom",
    ]
    assert failure_hints("No tests were collected") == []
    assert len(failure_hints("\n".join(f"FAILED a.py::test_{i}" for i in range(18)))) == 8


def test_repository_task_stages_committed_source_and_exports_a_real_git_patch(tmp_path):
    repo = tmp_path / "source"
    repo.mkdir()
    git(repo, "init", "-q")
    (repo / "main.py").write_text("print('before')\n")
    (repo / "old.py").write_text("print('old')\n")
    (repo / "docs").mkdir()
    (repo / "docs" / "L4-unread.md").touch()
    git(repo, "add", ".")
    git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "seed")
    (repo / "main.py").write_text("print('uncommitted')\n")
    other = tmp_path / "other-repo"
    other.mkdir()
    git(other, "init", "-q")
    catalog, alternate = Repository(repo), Repository(other)
    tasks = WorkspaceTasks(tmp_path / "jobs", tmp_path / "worktrees", [alternate, catalog])
    choices = tasks.public_repositories()
    assert [choice["name"] for choice in choices] == ["other-repo", "source"]
    with pytest.raises(ValidationError, match="configured repository"):
        tasks.admit("0" * 32, "unregistered", "Fix print", "python main.py")
    item = tasks.admit("0" * 32, choices[1]["id"], "Fix print", "python main.py")
    # A retry is pinned to the originally admitted revision and inputs.
    assert tasks.admit("0" * 32, catalog.id, "Fix print", "python main.py") == item
    with pytest.raises(ValidationError, match="different"):
        tasks.admit("0" * 32, catalog.id, "Fix print", "python old.py")
    workspace = tmp_path / "container"
    workspace.mkdir()
    tasks.seed(workspace, item["id"])
    assert (workspace / "main.py").read_text() == "print('before')\n"
    assert not (workspace / "docs").exists()
    (workspace / "main.py").write_text("print('fixed')\n")
    (workspace / "old.py").unlink()
    (workspace / "new.py").write_text("print('new')\n")
    artifact = tasks.collect(workspace, item["id"])[0]
    manifest = tasks.checked_patch(item["id"], artifact)
    target = Path(manifest["worktree"])
    tasks.apply(item["id"], manifest["diff"])
    tasks.apply(item["id"], manifest["diff"])
    assert (target / "main.py").read_text() == "print('fixed')\n"
    assert (target / "new.py").exists() and not (target / "old.py").exists()
    assert (repo / "main.py").read_text() == "print('uncommitted')\n"

    (workspace / "link.py").symlink_to("main.py")
    with pytest.raises(ValidationError, match="regular"):
        tasks.collect(workspace, item["id"])
