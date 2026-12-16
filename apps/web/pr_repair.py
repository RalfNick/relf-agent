"""Bind a failed check and a clean configured repository to one existing PR."""

import hashlib
import json
import re
import shlex

from .publication import REMOTE, PublicationError
from .worktree import git

SHA = re.compile(r"[0-9a-f]{40}")


def remote_target(github, repair, *, allow_commit=None):
    repo = repair["repository"]
    number = repair["number"]
    info = github.api("GET", f"/repos/{repo}")
    if (
        info["full_name"].lower() != repo.lower()
        or info.get("archived")
        or not info.get("permissions", {}).get("push")
    ):
        raise PublicationError("github_permission")
    pull = github.api("GET", f"/repos/{repo}/pulls/{number}")
    head, base = pull["head"], pull["base"]
    if (
        pull.get("state") != "open"
        or pull.get("number") != number
        or any(
            (branch.get("repo") or {}).get("full_name", "").lower() != repo.lower()
            for branch in (head, base)
        )
        or head["ref"] != repair["head"]
        or base["ref"] != repair["base"]
        or head["ref"] == base["ref"]
        or head["ref"] == info.get("default_branch")
        or not SHA.fullmatch(head["sha"])
        or head["sha"] not in (repair["sha"], allow_commit)
        or github.head(repo, head["ref"]) != head["sha"]
    ):
        raise PublicationError("pr_changed")
    base_sha = github.head(repo, base["ref"])
    visibility = info.get("visibility", "private")
    if not SHA.fullmatch(base_sha or "") or (
        head["sha"] != allow_commit
        and (
            base_sha != repair.get("base_sha", base_sha)
            or visibility != repair.get("visibility", visibility)
        )
    ):
        raise PublicationError("pr_changed")
    return pull, base_sha, visibility


def matching_checkout(tasks, name):
    matches = []
    for repo in tasks.repos.values():
        remotes = git(
            "-C", repo.path, "remote", "get-url", "--all", "--push", "origin", check=False
        )
        lines = remotes.stdout.decode().splitlines()
        match = REMOTE.fullmatch(lines[0]) if len(lines) == 1 else None
        if match and match[1].lower() == name.lower():
            matches.append(repo)
    if len(matches) != 1:
        raise PublicationError("repair_repository")
    repo = matches[0]
    if repo.git("status", "--porcelain", "--untracked-files=normal"):
        raise PublicationError("repair_repository_dirty")
    return repo


def ensure_commit(repo, github, name, ref, revision):
    if git("-C", repo.path, "cat-file", "-e", revision + "^{commit}", check=False).returncode:
        github.fetch_commit(repo.path, name, ref)
    if repo.git("rev-parse", revision + "^{commit}").decode().strip() != revision:
        raise PublicationError("pr_changed")


def checkout_tests(repo, revision, nodes):
    """CI may run a staged copy of tests, e.g. artifact-contracts/tests/…."""
    if not any("/tests/" in node for node in nodes):
        return nodes
    paths = set(repo.source_paths(revision))
    selected = []
    for node in nodes:
        path, separator, test = node.partition("::")
        _, marker, tail = path.partition("/tests/")
        candidate = "tests/" + tail
        if marker and path not in paths and candidate in paths:
            node = candidate + separator + test
        if node not in selected:
            selected.append(node)
    return selected


def repair_plan(tasks, github, published, detail, sync=False):
    target, number, sha = published["target"], published["pr"]["number"], published["commit"]
    name = target["repository"]
    check = detail["check"]
    diagnosis = detail.get("diagnosis") or {}
    action = check.get("action")
    if (
        published["state"] != "published"
        or not SHA.fullmatch(sha)
        or check["state"] not in {"failure", "error", "timed_out", "startup_failure"}
        or not action
        or ("check_log_unavailable" in detail.get("warnings", []) and not detail.get("steps"))
        or diagnosis.get("pr") != number
        or diagnosis.get("head") != sha
        or diagnosis.get("check_sha") != check["sha"]
        or diagnosis.get("check_id") != check["id"]
    ):
        raise PublicationError("pr_changed")
    repo = matching_checkout(tasks, name)
    binding = {
        **{k: target[k] for k in ("repository", "head", "base")},
        "number": number,
        "sha": sha,
        "check_id": check["id"],
        "check_sha": check["sha"],
        "job": action["job"],
        "run": action["run"],
    }
    pull, base_sha, visibility = remote_target(github, binding)
    preview = pull.get("merge_commit_sha")
    if check["sha"] not in (sha, preview):
        raise PublicationError("pr_changed")
    # Draft status is presentation metadata, not a repair destination. Old task
    # records may still carry it. Keep their review IDs intact and read the live
    # status from the PR when recording the publication.
    binding.update(base_sha=base_sha, visibility=visibility)
    ensure_commit(repo, github, name, f"refs/pull/{number}/head", sha)
    if sync:
        if not SHA.fullmatch(preview or "") or preview == sha:
            raise PublicationError("merge_unavailable")
        ensure_commit(repo, github, name, f"refs/pull/{number}/merge", preview)
        parents = repo.git("rev-list", "-1", "--parents", preview).decode().split()
        if parents != [preview, base_sha, sha]:
            raise PublicationError("merge_unavailable")
        binding["preview"] = preview
        binding["sync_stat"] = repo.git("diff", "--shortstat", sha, preview).decode().strip()
    tests = checkout_tests(repo, binding.get("preview", sha), diagnosis["failed_tests"])
    steps = "、".join(map(str, diagnosis["failed_steps"])) or "未报告步骤号"
    text = f"修复 PR #{number} 的 CI 失败（作业 {action['job']}，步骤 {steps}）。"
    if sync:
        text += "\n已包含目标分支的变更。核对上游修复，保留原 PR 的行为。"
    if tests:
        text += "\n定位并复现失败用例，覆盖各参数组合。\n" + "\n".join(tests)
    text += "\n只做必要的修改，补充回归测试，不跳过测试或放宽断言。"
    # Executable input is never copied from arbitrary CI text.
    command = "python -m pytest -q -p no:cacheprovider"
    if tests:
        command += " -- " + shlex.join(tests)
    result = {
        "repository_id": repo.id,
        "path": str(repo.path),
        "repair": binding,
        "text": text,
        "test_command": command if len(command) <= 1000 else "",
    }
    result["plan_id"] = hashlib.sha256(json.dumps(result, sort_keys=True).encode()).hexdigest()
    return result


def push_repair(publication, state, commit):
    binding = publication.repair
    github = publication.github
    repo, branch, number = binding["repository"], binding["head"], binding["number"]
    pull, _, _ = remote_target(github, binding, allow_commit=commit)
    if pull["head"]["sha"] != commit:
        github.update(publication.checkout, repo, branch, commit, binding["sha"])
        state["state"] = "pushed"
        publication.save(state)
        pull, _, _ = remote_target(github, binding, allow_commit=commit)
    if pull["head"]["sha"] != commit:
        raise PublicationError("pr_changed")
    state.update(
        state="published",
        pr={
            "number": number,
            "draft": bool(pull.get("draft")),
            "url": f"https://github.com/{repo}/pull/{number}",
        },
    )
    publication.save(state)
    return state
