"""Read PR check status and Actions logs within an existing publication."""

import fcntl
import json
import os
import re
import time
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit

import httpx

from .publication import PublicationError
from .pytest_output import ANSI, PytestFailures

SHA = re.compile(r"[0-9a-f]{40}")
LOG_TAIL = 64 * 1024
LOG_LIMIT = 8 * 1024 * 1024
SIGNED_LOG_HOSTS = (
    ".blob.core.windows.net",
    ".actions.githubusercontent.com",
    ".githubusercontent.com",
)
TERMINAL = {
    "success",
    "failure",
    "error",
    "neutral",
    "skipped",
    "cancelled",
    "timed_out",
    "action_required",
    "stale",
    "startup_failure",
    "completed",
}


def link(value):
    if isinstance(value, str) and value.startswith("https://"):
        try:
            target = urlsplit(value)
            if target.hostname and not target.username and not target.password:
                return value
        except ValueError:
            pass
    return None


def state(item):
    return (
        (item.get("conclusion") or "completed")
        if item.get("status") == "completed"
        else item.get("status", "pending")
    )


def action_log(repo, job_id, headers, failures=None, *, client=None):
    if client is None:
        with httpx.Client(timeout=12, follow_redirects=False) as owned:
            return action_log(repo, job_id, headers, failures, client=owned)
    url = f"https://api.github.com/repos/{repo}/actions/jobs/{job_id}/logs"
    tail = bytearray()
    received = 0
    limited = False
    try:
        for _ in range(3):
            with client.stream("GET", url, headers=headers, follow_redirects=False) as response:
                if response.status_code in {302, 303, 307, 308}:
                    url = link(response.headers.get("location"))
                    if not url or not urlsplit(url).hostname.endswith(SIGNED_LOG_HOSTS):
                        raise PublicationError("check_log_unavailable")
                    headers = {}
                    continue
                if response.status_code != 200:
                    raise PublicationError("check_log_unavailable")
                deadline = time.monotonic() + 20
                for chunk in response.iter_bytes(chunk_size=16384):
                    if received + len(chunk) >= LOG_LIMIT:
                        chunk = chunk[: LOG_LIMIT - received]
                        limited = True
                    received += len(chunk)
                    if failures is not None:
                        failures.feed(chunk)
                    tail.extend(chunk)
                    if len(tail) > LOG_TAIL:
                        del tail[:-LOG_TAIL]
                    if limited or time.monotonic() > deadline:
                        limited = True
                        break
                if failures is not None:
                    failures.finish(limited)
                text = ANSI.sub("", tail.decode(errors="replace"))
                return {"text": text, "truncated": limited or received > LOG_TAIL}
    except httpx.HTTPError as error:
        raise PublicationError("check_log_unavailable") from error
    raise PublicationError("check_log_unavailable")


class PullRequestChecks:
    def __init__(self, github, repo, number, cache):
        self.github, self.repo, self.number, self.cache = github, repo, number, cache
        self.root = f"/repos/{repo}"

    def get(self, path, **options):
        if self.github is None:
            raise PublicationError("checks_unavailable")
        return self.github.api("GET", self.root + path, **options)

    def cached(self):
        try:
            snapshot = json.loads(self.cache.read_text())
        except (OSError, ValueError):
            return None
        if (
            snapshot.get("pr", {}).get("url")
            == f"https://github.com/{self.repo}/pull/{self.number}"
        ):
            return snapshot
        return None

    def snapshot(self, *, max_age=12):
        cached = self.cached()
        if cached and time.time() - cached["checked_at"] < max_age:
            return cached
        with self.cache.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            cached = self.cached()
            if cached and time.time() - cached["checked_at"] < max_age:
                return cached
            try:
                result = self.read_github()
            except PublicationError as error:
                if cached:
                    return {**cached, "stale": True, "warning": error.code}
                raise
            with NamedTemporaryFile(mode="w", dir=self.cache.parent, delete=False) as handle:
                temporary = handle.name
                json.dump(result, handle)
            try:
                os.replace(temporary, self.cache)
            finally:
                if os.path.exists(temporary):
                    os.unlink(temporary)
            return result

    def read_github(self):
        pull = self.get(f"/pulls/{self.number}")
        sha = pull["head"]["sha"]
        if pull["base"]["repo"]["full_name"].lower() != self.repo.lower() or not SHA.fullmatch(sha):
            raise PublicationError("checks_unavailable")
        merge_sha = pull.get("merge_commit_sha")
        refs = [sha]
        if pull["state"] == "open" and merge_sha and merge_sha != sha and SHA.fullmatch(merge_sha):
            refs.append(merge_sha)
        checks = {}
        truncated = False
        for ref in refs:
            missing = ref != sha
            for path, key, convert in (
                ("check-runs", "check_runs", self.check_run),
                ("status", "statuses", self.commit_status),
            ):
                for page in range(1, 4):
                    result = self.get(
                        f"/commits/{ref}/{path}",
                        params={"per_page": 100, "page": page},
                        allow_missing=missing,
                    )
                    if result is None:
                        break
                    rows = result[key]
                    for item in rows:
                        entry = convert(item, ref)
                        checks.setdefault(entry["id"], entry)
                    if len(rows) < 100 or result.get("total_count", float("inf")) <= page * 100:
                        break
                    if page == 3:
                        truncated = True
        return {
            "pr": {
                "number": self.number,
                "url": f"https://github.com/{self.repo}/pull/{self.number}",
                "draft": pull.get("draft", False),
                "state": "merged" if pull.get("merged") else pull["state"],
                "head": pull["head"]["ref"],
                "base": pull["base"]["ref"],
                "sha": sha,
            },
            "checks": list(checks.values()),
            "truncated": truncated,
            "checked_at": time.time(),
            "stale": False,
        }

    def check_run(self, check, ref):
        app = check.get("app") or {}
        output = check.get("output") or {}
        details = link(check.get("details_url")) or link(check.get("html_url"))
        action = None
        if app.get("slug") == "github-actions" and details:
            match = re.fullmatch(
                rf"https://github\.com/{re.escape(self.repo)}/(?:actions/)?runs/(\d+)/(?:job|jobs)/(\d+)(?:[?#].*)?",
                details,
                re.IGNORECASE,
            )
            if match:
                action = {"run": int(match[1]), "job": int(match[2])}
        return {
            "id": f"run-{check['id']}",
            "name": check["name"],
            "state": state(check),
            "sha": ref,
            "provider": app.get("name") or "GitHub Checks",
            "action": action,
            "url": details,
            "summary": (output.get("summary") or "")[:5000],
            "annotation_count": output.get("annotations_count", 0),
        }

    @staticmethod
    def commit_status(status, ref):
        return {
            "id": f"status-{status['id']}",
            "name": status["context"],
            "state": status["state"],
            "sha": ref,
            "provider": "Commit Status",
            "action": None,
            "url": link(status.get("target_url")),
            "summary": status.get("description") or "",
            "annotation_count": 0,
        }

    def detail(self, check_id, *, fresh=False):
        snapshot = self.snapshot(max_age=0) if fresh else self.snapshot()
        check = next((item for item in snapshot["checks"] if item["id"] == check_id), None)
        if check is None:
            raise PublicationError("check_not_found")
        result = {"check": check, "steps": [], "annotations": [], "log": None, "warnings": []}
        if check["annotation_count"]:
            try:
                annotations = self.get(
                    f"/check-runs/{check_id[4:]}/annotations", params={"per_page": 25}
                )
                result["annotations"] = [
                    {
                        "level": a["annotation_level"],
                        "path": a["path"],
                        "line": a["start_line"],
                        "message": a["message"][:3000],
                    }
                    for a in annotations
                ]
            except PublicationError:
                result["warnings"].append("check_annotations_unavailable")
        failures = None
        if (
            check["state"] in {"failure", "error", "timed_out", "startup_failure"}
            and not snapshot["stale"]
        ):
            failures = PytestFailures()
        if check["action"]:
            try:
                job_id = check["action"]["job"]
                job = self.get(f"/actions/jobs/{job_id}")
                # GitHub Actions supplies the underlying check ref for the job.
                if (
                    job.get("id") != job_id
                    or job.get("head_sha") != check["sha"]
                    or job.get("check_run_url")
                    != f"https://api.github.com{self.root}/check-runs/{check_id[4:]}"
                ):
                    raise PublicationError("check_log_unavailable")
                result["steps"] = [
                    {"name": step["name"], "number": step["number"], "state": state(step)}
                    for step in job.get("steps") or []
                ]
                if check["state"] in TERMINAL and check["state"] != "skipped":
                    result["log"] = action_log(self.repo, job_id, self.github.headers, failures)
            except PublicationError:
                result["warnings"].append("check_log_unavailable")
                # A failed stream may already have delivered some unverified lines.
                if failures is not None:
                    failures = PytestFailures()
        if failures is not None:
            result["diagnosis"] = {
                "pr": self.number,
                "head": snapshot["pr"]["sha"],
                "check_sha": check["sha"],
                "check_id": check_id,
                "failed_steps": [
                    step["number"]
                    for step in result["steps"]
                    if step["state"] in {"failure", "error", "timed_out"}
                ],
                "failed_tests": failures.tests,
                "truncated": failures.truncated,
            }
            if failures.more_tests:
                result["diagnosis"]["more_failed_tests"] = True
            if failures.summary:
                result["diagnosis"]["pytest_summary"] = failures.summary
        return result
