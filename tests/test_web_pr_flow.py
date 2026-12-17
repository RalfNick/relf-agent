"""End-to-end PR repair using an actual Git remote on disk and HTTP/SSE."""

import json
import sqlite3
import time
from contextlib import closing

from apps.web import pull_request_checks as checks
from apps.web import records
from apps.web.publication import GitHubPublication
from apps.web.worktree import git
from relf_agent import SQLiteStore
from tests.test_web_app_http import finish, serve
from tests.test_web_pull_request_checks import CHECK, REPO
from tests.test_web_repository_flow import create_app as repository_app

OLD = "1" * 32
NEW = "2" * 32


class Remote(GitHubPublication):
    def __init__(self, path):
        super().__init__("fixture")
        self.bare = path.parent / "origin.git"

    def head(self, repo, branch):
        assert repo == REPO
        return (
            git("--git-dir=" + str(self.bare), "rev-parse", "refs/heads/" + branch)
            .stdout.decode()
            .strip()
        )

    def transfer(self, checkout, repo, *operation, refspec):
        assert repo == REPO and operation[0] == "push" and refspec.endswith(":refs/heads/work")
        assert f"--force-with-lease=refs/heads/work:{self.head(repo, 'work')}" in operation
        git("-C", checkout, *operation, self.bare, refspec)

    def api(self, method, path, **kw):
        assert method == "GET"
        head = self.head(REPO, "work")
        if path == "/repos/" + REPO:
            return {"full_name": REPO, "permissions": {"push": True}, "default_branch": "main"}
        if path.endswith("/pulls/1"):
            return {
                "number": 1,
                "state": "open",
                "draft": not (self.bare.parent / "ready").exists(),
                "head": {"sha": head, "ref": "work", "repo": {"full_name": REPO}},
                "base": {"ref": "main", "repo": {"full_name": REPO}},
            }
        if path.endswith("/check-runs"):
            failed = head == self.head(REPO, "original")
            item = {
                **CHECK,
                "output": {},
                "id": 42 if failed else 43,
                "conclusion": "failure" if failed else "success",
            }
            return {"check_runs": [item], "total_count": 1}
        if path.endswith("/status"):
            return {"statuses": []}
        if path.endswith("/actions/jobs/42"):
            return {
                "id": 42,
                "head_sha": head,
                "check_run_url": f"https://api.github.com/repos/{REPO}/check-runs/42",
                "steps": [
                    {"name": "pytest", "status": "completed", "conclusion": "failure", "number": 2}
                ],
            }
        raise AssertionError(path)


def create_app(path):
    def fake_log(repo, job, headers, evidence):
        evidence.feed(b"FAILED test_encoding.py::test_bom[fixture_secret] - arbitrary text\n")
        evidence.finish(False)
        return {"text": "arbitrary log", "truncated": False}

    checks.action_log = fake_log
    app = repository_app(path)
    app.github_publication = Remote(path)
    return app


def test_repair_http_confirm_and_follow_same_pr_after_restart(tmp_path):
    repo, bare, data = tmp_path / "source", tmp_path / "origin.git", tmp_path / "workspace"
    data.mkdir()
    git("init", "-b", "main", repo)
    git("init", "--bare", bare)
    git("-C", repo, "config", "user.name", "Test")
    git("-C", repo, "config", "user.email", "test@example.org")
    git("-C", repo, "remote", "add", "origin", f"https://github.com/{REPO}.git")
    (repo / "encoding.py").write_text("CODEC = 'utf-8-sig'\n")
    git("-C", repo, "add", "encoding.py")
    git("-C", repo, "commit", "-qm", "Original")
    git("-C", repo, "push", bare, "HEAD:main", "HEAD:work", "HEAD:original")
    gh = Remote(data)
    original = gh.head(REPO, "work")
    pr = {"number": 1, "url": f"https://github.com/{REPO}/pull/1", "draft": True}
    published = {
        "state": "published",
        "target": {"repository": REPO, "base": "main", "head": "work"},
        "pr": pr,
        "commit": original,
    }
    with (
        closing(SQLiteStore(data / "runs.sqlite")),
        closing(sqlite3.connect(data / "web.sqlite")) as db,
        db,
    ):
        records.initialize(db)
        db.execute(
            "INSERT INTO recovered VALUES (?,?,?)",
            (
                OLD,
                json.dumps(
                    {
                        "id": OLD,
                        "project": REPO,
                        "title": "BOM",
                        "mode": "repository",
                        "state": "recovered",
                        "read_only": True,
                    }
                ),
                json.dumps({"published": published, "turn": {"publication_status": {"pr": pr}}}),
            ),
        )
    url = f"/api/sessions/{OLD}/turns/1/checks/run-42/repair"
    session = f"/api/sessions/{NEW}"
    body = {"head": original, "check_sha": original, "job": 42, "sync": False}

    def launch():
        return serve(data, factory="tests.test_web_pr_flow", timeout=60)

    with launch() as client:
        assert client.post(url, json={**body, "job": 43}).status_code == 409
        plan = client.post(url, json=body).raise_for_status().json()
        assert "test_bom" in plan["text"] and "fixture_secret" not in str(plan)
        task = {
            **body,
            "id": NEW,
            "text": "Edited requirement",
            "test_command": "python -m pytest -q",
            "plan_id": plan["plan_id"],
        }
        assert client.post(url, json={**task, "plan_id": "stale"}).status_code == 409
        for _ in range(2):
            assert client.post(url, json=task).raise_for_status().json() == {"id": NEW}
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            (turn,) = client.get(session).raise_for_status().json()["turns"]
            if turn.get("approval"):
                break
            time.sleep(0.05)
        assert turn["text"] == "Edited requirement" and turn["repair"]["sha"] == original
        assert not (tmp_path / "worktrees").exists()
        endpoint = session + "/turns/1"
        # Point the PR at a different real commit before approval.
        tree = git("-C", repo, "rev-parse", "HEAD^{tree}").stdout.decode().strip()
        other = (
            git("-C", repo, "commit-tree", tree, "-p", original, "-m", "Other writer")
            .stdout.decode()
            .strip()
        )
        git("-C", repo, "push", bare, other + ":refs/heads/work")
        assert client.post(endpoint + "/approve", json=turn["approval"]).status_code == 409
        assert not (tmp_path / "worktrees").exists()
        git("--git-dir=" + str(bare), "update-ref", "refs/heads/work", original, other)
        client.post(endpoint + "/approve", json=turn["approval"]).raise_for_status()
        done = finish(client, session, 1)
        assert done["state"] == "succeeded" and done["verification"]["test_exit"] == 0
        assert "+def test_bom" in done["diff"]
        review = client.get(endpoint + "/publication").raise_for_status().json()
        assert review["target"]["head"] == "work" and gh.head(REPO, "work") == original
        body = {"review_id": review["review_id"], "title": "Fix BOM", "message": "Reviewed"}
        assert (
            client.post(endpoint + "/publication", json={**body, "review_id": "stale"}).status_code
            == 409
        )
        assert gh.head(REPO, "work") == original
        (tmp_path / "ready").touch()
        updated = client.post(endpoint + "/publication", json=body).raise_for_status().json()
        assert updated["pr"] == {**pr, "draft": False} and updated["commit"] != original
        assert client.post(endpoint + "/publication", json=body).json() == updated
    with launch() as client:
        (turn,) = client.get(session).raise_for_status().json()["turns"]
        assert turn["publication_status"]["commit"] == updated["commit"]
        snapshot = client.get(endpoint + "/checks").raise_for_status().json()
        assert snapshot["pr"]["sha"] == updated["commit"] == gh.head(REPO, "work")
        assert snapshot["pr"]["draft"] is False
        assert snapshot["checks"][0]["state"] == "success"
        assert client.post(url, json=task).status_code == 409
