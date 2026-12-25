import asyncio
import os
import shutil
from pathlib import Path

import httpx
import pytest

from apps.web.publication import GitHubPublication, Publication, PublicationError
from apps.web.repository import Repository, RunRepositoryTests, WorkspaceTasks, git


class GitHubFixture:
    def __init__(self, bare):
        self.bare = bare
        self.created = None
        self.pushes = 0
        self.creates = 0
        self.drop_create_response = True

    def target(self, repo, revision):
        assert repo == "example/project"
        return {"repository": repo, "base": "main", "visibility": "public"}

    def head(self, repo, branch):
        return (
            git(
                "--git-dir=" + str(self.bare),
                "rev-parse",
                "--verify",
                f"refs/heads/{branch}",
                check=False,
            )
            .stdout.decode()
            .strip()
            or None
        )

    def push(self, checkout, repo, branch, commit):
        self.pushes += 1
        git("-C", checkout, "push", self.bare, f"{commit}:refs/heads/{branch}")

    def existing(self, repo, base, branch, commit):
        return self.created

    def create(self, repo, base, branch, commit, title, body):
        assert "##" in body and title == "Fix leading UTF-8 BOM"
        self.creates += 1
        self.created = {
            "url": "https://github.com/example/project/pull/1",
            "number": 1,
            "draft": True,
        }
        if self.drop_create_response:
            raise PublicationError("github_unavailable")
        return self.created


@pytest.fixture
def ready_task(tmp_path):
    origin, checkout = tmp_path / "origin.git", tmp_path / "source"
    git("init", "--bare", origin)
    git("init", "-b", "main", checkout)
    git("-C", checkout, "config", "user.name", "Review Fixture")
    git("-C", checkout, "config", "user.email", "fixture@example.com")
    (checkout / "parser.py").write_text("ENCODING = 'utf-8'\n")
    git("-C", checkout, "add", "parser.py")
    git("-C", checkout, "commit", "-qm", "Base")
    git("-C", checkout, "push", origin, "HEAD:refs/heads/main")
    git("-C", checkout, "remote", "add", "origin", "https://github.com/example/project.git")
    repository = Repository(checkout)
    tasks = WorkspaceTasks(tmp_path / "jobs", tmp_path / "worktrees", [repository])
    task = tasks.admit("a" * 32, repository.id, "Fix leading UTF-8 BOM", "python -m pytest")
    staged = tmp_path / "staged"
    staged.mkdir()
    tasks.seed(staged, task["id"])
    (staged / "parser.py").write_text("ENCODING = 'utf-8-sig'\n")
    (staged / "test_parser.py").write_text("assert True\n")
    artifact = tasks.collect(staged, task["id"])[0]
    result = tasks.checked_patch(task["id"], artifact)
    tasks.apply(task["id"], result["diff"])
    github = GitHubFixture(origin)
    publication = Publication(tasks, github, task["id"], result["diff"], "## Changes\nFix BOM.\n")
    return task, publication, github


def test_review_is_read_only_and_confirm_resumes_without_duplicate_push_or_draft(ready_task):
    task, publisher, github = ready_task
    git("-C", task["worktree"], "config", "core.abbrev", "12")
    review = publisher.review()
    assert review["state"] == "review" and review["files"] == ["parser.py", "test_parser.py"]
    before = git("-C", task["worktree"], "rev-parse", "HEAD").stdout.decode().strip()
    assert before == task["revision"] and not github.pushes and not github.creates
    assert not git("-C", task["worktree"], "diff", "--cached").stdout

    confirmation = {
        "review_id": review["review_id"],
        "title": "Fix leading UTF-8 BOM",
        "message": "Cover plain text and Markdown.",
    }
    with pytest.raises(PublicationError, match="github_unavailable"):
        publisher.confirm(confirmation)

    finished = publisher.confirm(confirmation)
    assert finished["state"] == "published" and finished["pr"]["draft"] is True
    assert publisher.review()["pr"] == finished["pr"]
    assert publisher.confirm(confirmation) == finished
    assert github.pushes == github.creates == 1
    committed = git("-C", task["worktree"], "log", "-1", "--format=%B").stdout.decode()
    assert committed.strip() == "Fix leading UTF-8 BOM\n\nCover plain text and Markdown."


def test_rejects_changed_diff_even_if_it_touches_the_same_file(ready_task):
    task, publisher, github = ready_task
    review = publisher.review()
    (Path(task["worktree"]) / "parser.py").write_text("ENCODING = 'ascii'\n")
    with pytest.raises(PublicationError, match="review_changed"):
        publisher.confirm(
            {"review_id": review["review_id"], "title": "Fix leading UTF-8 BOM", "message": ""}
        )
    assert not github.pushes and not github.creates


@pytest.mark.parametrize("change", [{"visibility": "private"}, {"base": "release"}])
def test_publication_retry_rechecks_destination_before_push(ready_task, monkeypatch, change):
    _, publisher, github = ready_task
    review = publisher.review()
    confirmation = {
        "review_id": review["review_id"],
        "title": "Fix leading UTF-8 BOM",
        "message": "",
    }

    def unavailable(*args):
        raise PublicationError("github_unavailable")

    with monkeypatch.context() as offline:
        offline.setattr(github, "head", unavailable)
        with pytest.raises(PublicationError, match="github_unavailable"):
            publisher.confirm(confirmation)
    assert publisher.view()["state"] == "committed" and not github.pushes
    previous = github.target
    monkeypatch.setattr(github, "target", lambda *args: {**previous(*args), **change})
    github.drop_create_response = False
    with pytest.raises(PublicationError, match="review_changed"):
        publisher.confirm(confirmation)
    assert not github.pushes and not github.creates


def test_github_create_always_uses_draft_with_the_confirmed_branches(monkeypatch):
    def request(method, url, **options):
        assert method == "POST" and url == "https://api.github.com/repos/example/project/pulls"
        assert options["json"] == {
            "title": "Fix BOM",
            "head": "codex/work",
            "base": "main",
            "body": "## Changes",
            "draft": True,
        }
        return httpx.Response(
            201,
            json={
                "draft": True,
                "state": "open",
                "number": 17,
                "head": {"sha": "commit"},
                "base": {"repo": {"full_name": "example/project"}},
            },
        )

    monkeypatch.setattr(httpx, "request", request)
    result = GitHubPublication("fixture").create(
        "example/project", "main", "codex/work", "commit", "Fix BOM", "## Changes"
    )
    assert result == {
        "number": 17,
        "draft": True,
        "url": "https://github.com/example/project/pull/17",
    }


def test_failed_tests_require_explicit_acknowledgment_before_any_git_change(ready_task):
    task, publisher, github = ready_task
    publisher.test_exit = 1
    review = publisher.review()
    confirmation = {
        "review_id": review["review_id"],
        "title": "Fix leading UTF-8 BOM",
        "message": "",
    }
    for value in (None, False, "yes", 1):
        with pytest.raises(PublicationError, match="failed_tests_confirmation_required"):
            publisher.confirm({**confirmation, "accept_failed_tests": value})
    assert not publisher.journal.exists()
    assert (
        git("-C", task["worktree"], "rev-parse", "HEAD").stdout.decode().strip() == task["revision"]
    )
    assert not github.pushes
    assert review["test_exit"] == 1
    assert "测试未通过" in review["body"] and "退出码 1" in review["body"]
    github.drop_create_response = False
    confirmed = {**confirmation, "accept_failed_tests": True}
    assert publisher.confirm(confirmed)["state"] == "published"
    assert publisher.confirm(confirmed)["state"] == "published"
    assert github.creates == github.pushes == 1


def test_test_outcome_is_part_of_the_review(ready_task):
    _, publisher, _ = ready_task
    original = publisher.review()
    publisher.test_exit = 124
    assert publisher.review()["review_id"] != original["review_id"]


def next_edit(publisher, tmp_path, task_id):
    tasks = publisher.tasks
    parent = publisher.request
    task = tasks.admit(
        task_id,
        parent["repo"],
        "Improve the same change",
        "pytest",
        previous=parent["id"],
        previous_diff=publisher.patch.decode(),
    )
    workspace = tmp_path / task_id
    workspace.mkdir()
    tasks.seed(workspace, task_id)
    return task, workspace


def collect_revision(publisher, task, workspace):
    tasks = publisher.tasks
    artifact = tasks.collect(workspace, task["id"])[0]
    change = tasks.checked_patch(task["id"], artifact)
    return Publication(
        tasks, publisher.github, task["id"], change["diff"], "## Changes\nFix BOM.\n"
    )


def test_iterate_on_same_checkout_and_publish_only_the_latest_cumulative_diff(ready_task, tmp_path):
    original, first, github = ready_task
    old_review = first.review()
    second_task, workspace = next_edit(first, tmp_path, "b" * 32)
    assert second_task["worktree"] == original["worktree"]
    assert (workspace / "parser.py").read_text() == "ENCODING = 'utf-8-sig'\n"
    assert (workspace / "test_parser.py").read_text() == "assert True\n"
    (workspace / "test_parser.py").write_text("assert 2 > 1\n")
    second = collect_revision(first, second_task, workspace)
    second.tasks.apply(second_task["id"], second.patch.decode())
    second.tasks.apply(second_task["id"], second.patch.decode())
    assert (second.checkout / "test_parser.py").read_text() == "assert 2 > 1\n"
    with pytest.raises(PublicationError, match="review_changed"):
        first.confirm({"review_id": old_review["review_id"], "title": "Bad", "message": ""})
    assert not github.pushes
    third_task, last = next_edit(second, tmp_path, "c" * 32)
    (last / "extra.py").write_text("extra = 3\n")
    third = collect_revision(second, third_task, last)
    third.tasks.apply(third_task["id"], third.patch.decode())
    review = third.review()
    assert review["files"] == ["extra.py", "parser.py", "test_parser.py"]
    assert review["target"]["head"] == old_review["target"]["head"]
    assert "utf-8-sig" in third.patch.decode() and "extra = 3" in third.patch.decode()
    assert (third.directory / "increment.patch").read_text().count("diff --git") == 1
    assert "parser.py" not in (third.directory / "increment.patch").read_text()
    github.drop_create_response = False
    assert (
        third.confirm(
            {"review_id": review["review_id"], "title": "Fix leading UTF-8 BOM", "message": ""}
        )["state"]
        == "published"
    )
    assert github.pushes == 1
    assert (
        git("-C", original["worktree"], "rev-parse", "HEAD^").stdout.decode().strip()
        == original["revision"]
    )


def test_intervening_edits_block_reusing_the_checkout(ready_task, tmp_path):
    from relf_agent.errors import ValidationError

    _, first, _ = ready_task
    task, workspace = next_edit(first, tmp_path, "b" * 32)
    (workspace / "new.py").write_text("x=1\n")
    second = collect_revision(first, task, workspace)
    (first.checkout / "parser.py").write_text("user change\n")
    with pytest.raises(ValidationError, match="worktree"):
        second.tasks.apply(task["id"], second.patch.decode())
    assert (first.checkout / "parser.py").read_text() == "user change\n"
    assert not (first.checkout / "new.py").exists()
    with pytest.raises(ValidationError, match="worktree"):
        next_edit(first, tmp_path, "c" * 32)


def test_reversion_on_same_checkout_produces_empty_cumulative_diff(ready_task, tmp_path):
    _, first, _ = ready_task
    task, workspace = next_edit(first, tmp_path, "b" * 32)
    (workspace / "test_parser.py").unlink()
    (workspace / "parser.py").write_text("ENCODING = 'utf-8'\n")
    second = collect_revision(first, task, workspace)
    assert second.patch == b""
    second.tasks.apply(task["id"], "")
    assert not git("-C", first.checkout, "status", "--porcelain").stdout


def test_active_publication_cannot_be_overtaken_even_for_noop_edit(ready_task, tmp_path):
    from relf_agent.errors import ValidationError

    _, first, _ = ready_task
    task, workspace = next_edit(first, tmp_path, "b" * 32)
    second = collect_revision(first, task, workspace)
    first.save({"state": "confirmed"})
    with pytest.raises(ValidationError, match="worktree"):
        second.tasks.apply(task["id"], second.patch.decode())


def test_stale_sibling_cannot_update_newer_worktree(ready_task, tmp_path):
    from relf_agent.errors import ValidationError

    _, first, _ = ready_task
    request, stage = next_edit(first, tmp_path, "b" * 32)
    stale, old = next_edit(first, tmp_path, "c" * 32)
    (stage / "test_parser.py").write_text("assert 'latest'\n")
    later = collect_revision(first, request, stage)
    lost = collect_revision(first, stale, old)
    later.tasks.apply(request["id"], later.patch.decode())
    with pytest.raises(ValidationError, match="newer"):
        lost.tasks.apply(stale["id"], lost.patch.decode())
    assert (first.checkout / "test_parser.py").read_text() == "assert 'latest'\n"


def test_staged_human_edit_is_preserved_even_when_working_copy_matches(ready_task, tmp_path):
    from relf_agent.errors import ValidationError

    _, first, _ = ready_task
    task, workspace = next_edit(first, tmp_path, "b" * 32)
    second = collect_revision(first, task, workspace)
    file = first.checkout / "parser.py"
    original = file.read_bytes()
    file.write_text("human = 1\n")
    git("-C", first.checkout, "add", "--sparse", "parser.py")
    file.write_bytes(original)
    with pytest.raises(ValidationError, match="worktree"):
        next_edit(first, tmp_path, "c" * 32)
    with pytest.raises(ValidationError, match="worktree"):
        second.tasks.apply(task["id"], second.patch.decode())
    with pytest.raises(PublicationError, match="review_changed"):
        first.review()
    assert git("-C", first.checkout, "show", ":parser.py").stdout == b"human = 1\n"


@pytest.mark.skipif(not os.getenv("RELF_WEB_TEST_IMAGE"), reason="Local Docker image not selected")
def test_docker_executes_current_candidate_after_failed_tests(ready_task, tmp_path):
    original, first, _ = ready_task
    runner = RunRepositoryTests(
        first.tasks,
        shutil.which("docker"),
        os.environ.get("DOCKER_HOST", "unix:///var/run/docker.sock"),
        os.environ["RELF_WEB_TEST_IMAGE"],
    )

    def revise(parent, key, encoding):
        task, stage = next_edit(parent, tmp_path, key * 32)
        (stage / "test_parser.py").write_text(
            "from parser import ENCODING\n\ndef test_bom():\n    assert ENCODING == 'utf-8-sig'\n"
        )
        (stage / "parser.py").write_text(f"ENCODING = '{encoding}'\n")
        updated = collect_revision(parent, task, stage)
        patch = updated.patch.decode()
        first.tasks.apply(task["id"], patch)
        inputs = {"id": task["id"], "worktree": task["worktree"], "diff": patch, "native": {}}
        return updated, asyncio.run(runner.execute(inputs, {}, None))

    second, failed = revise(first, "b", "ascii")
    assert failed["test_exit"] == 1 and "FAILED test_parser.py::test_bom" in failed["test_log"], (
        failed["test_log"]
    )
    third, fixed = revise(second, "c", "utf-8-sig")
    assert fixed["test_exit"] == 0 and "1 passed" in fixed["test_log"], fixed["test_log"]
    assert original["worktree"] == failed["worktree"] == fixed["worktree"]
    assert "test_bom" in fixed["diff"] and "ascii" not in fixed["diff"]
    assert "ascii" in (third.directory / "increment.patch").read_text()


@pytest.mark.skipif(not os.getenv("RELF_WEB_TEST_IMAGE"), reason="Local Docker image not selected")
def test_native_fixture_mount_is_separate_and_opt_in(ready_task, tmp_path):
    _, first, _ = ready_task
    args = (
        first.tasks,
        shutil.which("docker"),
        os.environ.get("DOCKER_HOST", "unix:///var/run/docker.sock"),
        os.environ["RELF_WEB_TEST_IMAGE"],
    )
    stage = tmp_path / "empty"
    stage.mkdir()
    standard = RunRepositoryTests(*args)
    fixtures = RunRepositoryTests(*args, executable_fixtures=True)
    assert standard.identity != fixtures.identity
    probe = """set -eu
! test -w /fixtures || exit 12
"""
    assert asyncio.run(standard.run(stage, probe))[0] == 0
    check = """set -eu
for dir in /tmp /repo; do
  printf '#!/bin/sh\\nexit 0\\n' > "$dir/probe"
  chmod +x "$dir/probe"
  if "$dir/probe"; then exit 13; fi
done
cp /tmp/probe /fixtures/probe
/fixtures/probe
"""
    code, log = asyncio.run(fixtures.run(stage, check))
    assert code == 0, log
