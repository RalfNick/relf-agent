"""Publish one explicitly confirmed worktree diff as a GitHub draft PR."""

import base64
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import quote

import httpx

from relf_agent.errors import ValidationError

from .worktree import PATCH, git, source_path

REMOTE = re.compile(
    r"(?:https://github\.com/|git@github\.com:)([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+?)(?:\.git)?/?"
)
READ_GIT = {"GIT_OPTIONAL_LOCKS": "0"}
DIFF_FLAGS = ("--binary", "--no-renames", "--no-ext-diff", "--no-textconv", "--no-color")


class PublicationError(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


class GitHubPublication:
    def __init__(self, token):
        self.token = token

    @property
    def headers(self):
        return {
            "Authorization": "Bearer " + self.token,
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

    def api(self, method, path, *, params=None, payload=None, allow_missing=False):
        try:
            response = httpx.request(
                method,
                "https://api.github.com" + path,
                params=params,
                json=payload,
                timeout=20,
                headers=self.headers,
            )
        except httpx.HTTPError as error:
            raise PublicationError("github_unavailable") from error
        if response.status_code == 404 and allow_missing:
            return None
        if response.status_code in (401, 403, 404):
            raise PublicationError("github_permission")
        if not response.is_success:
            raise PublicationError("github_unavailable")
        return response.json()

    def target(self, repo, revision):
        info = self.api("GET", f"/repos/{repo}")
        if (
            info["full_name"].lower() != repo.lower()
            or info.get("archived")
            or not info.get("permissions", {}).get("push")
        ):
            raise PublicationError("github_permission")
        branch = info["default_branch"]
        comparison = self.api("GET", f"/repos/{repo}/compare/{revision}...{quote(branch, safe='')}")
        if comparison["status"] not in {"identical", "ahead"}:
            raise PublicationError("base_changed")
        return {
            "repository": info["full_name"],
            "base": branch,
            "visibility": info.get("visibility", "private" if info["private"] else "public"),
        }

    def head(self, repo, branch):
        ref = self.api(
            "GET", f"/repos/{repo}/git/ref/heads/{quote(branch, safe='/')}", allow_missing=True
        )
        return ref["object"]["sha"] if ref else None

    def push(self, checkout, repo, branch, commit):
        self.transfer(
            checkout, repo, "push", "--no-follow-tags", refspec=f"{commit}:refs/heads/{branch}"
        )

    def fetch_commit(self, checkout, repo, ref):
        self.transfer(
            checkout,
            repo,
            "fetch",
            "--no-tags",
            "--no-write-fetch-head",
            "--no-recurse-submodules",
            refspec=ref,
        )

    def update(self, checkout, repo, branch, commit, expected):
        if git(
            "-C", checkout, "merge-base", "--is-ancestor", expected, commit, check=False
        ).returncode:
            raise PublicationError("pr_changed")
        self.transfer(
            checkout,
            repo,
            "push",
            "--no-follow-tags",
            f"--force-with-lease=refs/heads/{branch}:{expected}",
            refspec=f"{commit}:refs/heads/{branch}",
        )

    def transfer(self, checkout, repo, *operation, refspec):
        credentials = base64.b64encode(("x-access-token:" + self.token).encode()).decode()
        try:
            git(
                "-C",
                checkout,
                "-c",
                "http.followRedirects=false",
                "-c",
                "http.sslVerify=true",
                "-c",
                "credential.helper=",
                *operation,
                f"https://github.com/{repo}.git",
                refspec,
                env={
                    "GIT_TERMINAL_PROMPT": "0",
                    "GIT_CONFIG_COUNT": "1",
                    "GIT_CONFIG_KEY_0": "http.https://github.com/.extraHeader",
                    "GIT_CONFIG_VALUE_0": "Authorization: Basic " + credentials,
                },
            )
        except subprocess.SubprocessError as error:
            raise PublicationError(
                "push_failed" if operation[0] == "push" else "github_unavailable"
            ) from error

    @staticmethod
    def result(repo, pull, commit):
        if (
            pull.get("state") != "open"
            or not pull.get("draft")
            or pull["head"]["sha"] != commit
            or pull["base"]["repo"]["full_name"].lower() != repo.lower()
        ):
            raise PublicationError("draft_conflict")
        number = pull["number"]
        return {"url": f"https://github.com/{repo}/pull/{number}", "number": number, "draft": True}

    def existing(self, repo, base, branch, commit):
        pulls = self.api(
            "GET",
            f"/repos/{repo}/pulls",
            params={"state": "all", "head": f"{repo.split('/')[0]}:{branch}", "base": base},
        )
        if not pulls:
            return None
        if len(pulls) != 1:
            raise PublicationError("draft_conflict")
        return self.result(repo, pulls[0], commit)

    def create(self, repo, base, branch, commit, title, body):
        pull = self.api(
            "POST",
            f"/repos/{repo}/pulls",
            payload={"title": title, "head": branch, "base": base, "body": body, "draft": True},
        )
        return self.result(repo, pull, commit)


def publication_body(document, test_exit):
    if test_exit == 0:
        return document
    return f"> **测试未通过**（退出码 {test_exit}）。已确认以草稿形式发布。\n\n{document}"


class Publication:
    def __init__(self, tasks, github, task_id, diff, document, *, test_exit=0):
        self.tasks, self.github = tasks, github
        self.directory = tasks.directory(task_id)
        self.request = tasks.load(task_id)
        self.repository = tasks.repos.get(self.request["repo"])
        self.checkout = Path(self.request["worktree"])
        self.parent = self.request["revision"]
        self.repair = self.request.get("repair")
        self.root = self.request.get("root", task_id)
        self.branch = f"codex/web-repo-{self.root}"
        self.patch, self.document = diff.encode(), document
        self.test_exit = test_exit
        self.journal = self.directory / "publication.json"

    def worktree_git(self, *args, **kwargs):
        return git("-C", self.checkout, *args, env=READ_GIT, **kwargs).stdout

    def compare(self, *args):
        return self.tasks.compare_git(self.checkout, self.request["id"], *args)

    def view(self):
        if not self.journal.exists():
            return None
        return json.loads(self.journal.read_text())

    def save(self, state):
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=self.directory, delete=False
        ) as handle:
            temp = Path(handle.name)
            json.dump(state, handle, ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.replace(temp, self.journal)
        finally:
            temp.unlink(missing_ok=True)

    def target(self):
        if self.tasks.latest(self.request) != self.request["id"]:
            raise PublicationError("review_changed")
        if self.repository is None or self.checkout.resolve() != self.checkout:
            raise PublicationError("review_changed")
        if (
            self.worktree_git("symbolic-ref", "HEAD").decode().strip()
            != f"refs/heads/{self.branch}"
        ):
            raise PublicationError("review_changed")
        common = ("rev-parse", "--path-format=absolute", "--git-common-dir")
        if self.worktree_git(*common) != self.repository.git(*common):
            raise PublicationError("review_changed")
        remotes = (
            self.worktree_git("remote", "get-url", "--all", "--push", "origin")
            .decode()
            .splitlines()
        )
        match = REMOTE.fullmatch(remotes[0]) if len(remotes) == 1 else None
        if match is None or any(part in {".", ".."} for part in match[1].split("/")):
            raise PublicationError("github_remote_required")
        return match[1]

    def changes(self):
        before = (self.directory / "baseline").read_text().strip()
        after = (self.directory / "candidate").read_text().strip()
        if (
            not self.patch
            or (self.directory / PATCH).read_bytes() != self.patch
            or self.compare("diff", *DIFF_FLAGS, before, after) != self.patch
        ):
            raise PublicationError("review_changed")
        paths = [
            os.fsdecode(path)
            for path in self.compare(
                "diff", "--name-only", "--no-renames", "-z", before, after
            ).split(b"\0")
            if path
        ]
        if not paths or not all(source_path(path) for path in paths):
            raise PublicationError("review_changed")
        full_patch = self.compare("diff", "--full-index", *DIFF_FLAGS, before, after)
        return paths, after, full_patch

    def verify_checkout(self, paths, candidate, *, staged_patch=None):
        try:
            self.tasks.verify_checkout(self.request, candidate, paths, staged_patch=staged_patch)
        except ValidationError as error:
            raise PublicationError("review_changed") from error

    def new_review(self, repo, paths):
        if self.repair:
            from .pr_repair import remote_target

            if repo.lower() != self.repair["repository"].lower() or self.test_exit != 0:
                raise PublicationError("repair_tests_required" if self.test_exit else "pr_changed")
            remote_target(self.github, self.repair)
            target = {k: self.repair[k] for k in ("repository", "base", "head", "visibility")}
        else:
            target = {**self.github.target(repo, self.parent), "head": self.branch}
        review = {
            "state": "review",
            "target": target,
            **({"repair": self.repair} if self.repair else {}),
            "files": paths,
            "body": publication_body(self.document, self.test_exit),
            "test_exit": self.test_exit,
            "parent": self.parent,
            "patch_sha256": hashlib.sha256(self.patch).hexdigest(),
        }
        review["review_id"] = hashlib.sha256(
            json.dumps(review, sort_keys=True).encode()
        ).hexdigest()
        return review

    def review(self):
        saved = self.view()
        if saved is not None:
            return saved
        repo = self.target()
        paths, candidate, _ = self.changes()
        if self.worktree_git("rev-parse", "HEAD").decode().strip() != self.parent:
            raise PublicationError("review_changed")
        self.verify_checkout(paths, candidate)
        return self.new_review(repo, paths)

    def commit(self, state, paths, candidate, full_patch):
        title, message = state["title"], state["message"]
        commit_message = title + ("\n\n" + message if message else "") + "\n"
        parents = [self.parent]
        if self.repair and self.repair.get("preview"):
            parents = [self.repair["sha"], self.repair["base_sha"]]
        head = self.worktree_git("rev-parse", "HEAD").decode().strip()
        if head == self.parent:
            self.verify_checkout(paths, candidate, staged_patch=full_patch)
            self.worktree_git("add", "--sparse", "-A", "--", *paths)
            if (
                self.worktree_git("diff", "--cached", "--full-index", *DIFF_FLAGS, self.parent)
                != full_patch
            ):
                raise PublicationError("review_changed")
            identity = []
            for key in ("user.name", "user.email"):
                configured = subprocess.run(
                    ["git", "-C", str(self.checkout), "config", "--get", key],
                    capture_output=True,
                    check=False,
                    timeout=10,
                )
                if configured.returncode != 0 or not configured.stdout.strip():
                    raise PublicationError("git_identity_required")
                identity.extend(("-c", f"{key}={configured.stdout.decode().strip()}"))
            if len(parents) == 2:
                tree = self.worktree_git("write-tree").decode().strip()
                merge = (
                    self.worktree_git(
                        *identity,
                        "commit-tree",
                        tree,
                        "-p",
                        parents[0],
                        "-p",
                        parents[1],
                        input=commit_message.encode(),
                    )
                    .decode()
                    .strip()
                )
                self.worktree_git("update-ref", "HEAD", merge, self.parent)
            else:
                self.worktree_git(
                    *identity,
                    "commit",
                    "--cleanup=verbatim",
                    "-F",
                    "-",
                    input=commit_message.encode(),
                )
            head = self.worktree_git("rev-parse", "HEAD").decode().strip()
        if (
            self.worktree_git("rev-list", "--parents", "-n", "1", head).decode().split()
            != [head, *parents]
            or self.worktree_git("show", "-s", "--format=%B", head).decode().rstrip("\n")
            != commit_message.rstrip("\n")
            or self.worktree_git("diff", "--full-index", *DIFF_FLAGS, self.parent, head)
            != full_patch
        ):
            raise PublicationError("review_changed")
        return head

    def confirm(self, body):
        if self.repair and self.test_exit != 0:
            raise PublicationError("repair_tests_required")
        if self.test_exit != 0 and body.get("accept_failed_tests") is not True:
            raise PublicationError("failed_tests_confirmation_required")
        title, message = body.get("title"), body.get("message")
        if (
            not isinstance(title, str)
            or not re.fullmatch(r"[^\r\n\0]{1,120}", title.strip())
            or not isinstance(message, str)
            or len(message) > 4000
            or "\0" in message
        ):
            raise PublicationError("invalid_commit_message")
        try:
            title.encode()
            message.encode()
        except UnicodeError as error:
            raise PublicationError("invalid_commit_message") from error
        content = {
            "review_id": body["review_id"],
            "title": title.strip(),
            "message": message.strip(),
        }
        with self.tasks.lock(self.request):
            try:
                return self.publish(content)
            except (OSError, subprocess.SubprocessError, UnicodeError) as error:
                raise PublicationError("git_operation_failed") from error

    def publish(self, content):
        state = self.view()
        if state is not None and state.get("test_exit", 0) != self.test_exit:
            raise PublicationError("review_changed")
        if state is not None and any(state[key] != value for key, value in content.items()):
            raise PublicationError("review_changed")
        if state is not None and state["state"] == "published":
            return state
        repo = self.target()
        paths, candidate, full_patch = self.changes()
        if state is None:
            review = self.review()
            if review["review_id"] != content["review_id"]:
                raise PublicationError("review_changed")
            state = {**review, **content, "state": "confirmed"}
            self.save(state)
        elif self.repair:
            from .pr_repair import remote_target

            if state.get("repair") != self.repair:
                raise PublicationError("review_changed")
            remote_target(self.github, self.repair, allow_commit=state.get("commit"))
        else:
            # A lost response may leave the local commit ready to push long
            # after confirmation. Recheck the exact approved destination.
            current = {**self.github.target(repo, self.parent), "head": self.branch}
            if current != state["target"]:
                raise PublicationError("review_changed")

        target = state["target"]
        if target["repository"].lower() != repo.lower():
            raise PublicationError("review_changed")
        repo, base = target["repository"], target["base"]
        head = self.commit(state, paths, candidate, full_patch)
        if state.get("commit", head) != head:
            raise PublicationError("review_changed")
        if state["state"] == "confirmed":
            state.update(state="committed", commit=head)
            self.save(state)

        if self.repair:
            from .pr_repair import push_repair

            return push_repair(self, state, head)
        remote = self.github.head(repo, self.branch)
        if remote is None:
            self.github.push(self.checkout, repo, self.branch, head)
        elif remote != head:
            raise PublicationError("remote_branch_conflict")
        if state["state"] != "pushed":
            state["state"] = "pushed"
            self.save(state)

        pull = self.github.existing(repo, base, self.branch, head)
        if pull is None:
            pull = self.github.create(repo, base, self.branch, head, state["title"], state["body"])
        state.update(state="published", pr=pull)
        self.save(state)
        return state
