"""Approved Git worktrees for the Web App's native repository workflow."""

import asyncio
import fcntl
import hashlib
import io
import json
import os
import re
import stat
import subprocess
import tarfile
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from tempfile import NamedTemporaryFile

from relf_agent.errors import ValidationError

PATCH = "changes.patch"
WORKSPACE_ID = re.compile(r"Web workspace ([a-f0-9]{32})\n")
SOURCE_SUFFIXES = frozenset(
    ".py .pyi .rs .go .mod .sum .c .cc .cpp .h .hpp .java .kt .scala .swift .cs .rb .php .ex .exs .sh .js .jsx .ts .tsx .mjs .cjs .svelte .vue .css .scss .html .json .jsonl .toml .yaml .yml .ini .cfg .xml .sql .snap .lock .png .svg .wasm".split()
)
SOURCE_NAMES = {"Makefile", "Dockerfile", "Gemfile", "Rakefile", "requirements.txt"}
PRIVATE_DIRS = {
    "docs",
    "doc",
    "documentation",
    "architecture",
    "guides",
    "node_modules",
    "vendor",
    "__pycache__",
    "dist",
    "target",
}
GIT_ENV = {
    "PATH": os.defpath,
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_GLOBAL": os.devnull,
    "GIT_ATTR_NOSYSTEM": "1",
    "LC_ALL": "C",
}
MAX_FILES, MAX_BYTES, MAX_PATCH = 10000, 64 * 1024**2, 96 * 1024


def git(*args, input=None, check=True, env=None):
    return subprocess.run(
        [
            "git",
            "--literal-pathspecs",
            "-c",
            f"core.hooksPath={os.devnull}",
            "-c",
            "core.autocrlf=false",
            "-c",
            "core.quotePath=false",
            *map(str, args),
        ],
        input=input,
        capture_output=True,
        env=GIT_ENV | (env or {}),
        check=check,
        timeout=30,
    )


def excluded(part):
    return (
        part.startswith(".")
        or part.lower() in PRIVATE_DIRS
        or re.search(r"(?:^|[-_])L4(?:[-_.]|$)", part, re.IGNORECASE)
    )


def source_path(name):
    path = PurePosixPath(name)
    return (
        not path.is_absolute()
        and str(path) == name
        and bool(path.parts)
        and not any(part == ".." or excluded(part) for part in path.parts)
        and not any(char in name for char in "\r\n\t\\")
        and (path.suffix.lower() in SOURCE_SUFFIXES or path.name in SOURCE_NAMES)
    )


class Repository:
    def __init__(self, path):
        self.path = Path(path).resolve(strict=True)
        if self.git("rev-parse", "--show-toplevel").decode().strip() != str(self.path):
            raise ValidationError("Expected the root of a Git checkout")
        self.id = hashlib.sha256(os.fsencode(self.path)).hexdigest()[:16]

    def git(self, *args):
        return git("-C", self.path, *args).stdout

    def source_paths(self, revision):
        records = self.git("ls-tree", "-r", "-l", "-z", revision).split(b"\0")
        names, size = [], 0
        for record in filter(None, records):
            details, raw_name = record.split(b"\t", 1)
            mode, kind, _, file_size = details.split()
            name = os.fsdecode(raw_name)
            if kind == b"blob" and mode in {b"100644", b"100755"} and source_path(name):
                names.append(name)
                size += int(file_size)
        if (
            not names
            or len(names) > MAX_FILES
            or size > MAX_BYTES
            or sum(len(os.fsencode(name)) + 1 for name in names) > 180000
        ):
            raise ValidationError(
                "The repository source projection exceeds its file or byte allowance"
            )
        return names


class WorkspaceTasks:
    def __init__(self, jobs, worktrees, repositories):
        self.jobs = Path(jobs).resolve()
        self.worktrees = Path(worktrees).resolve()
        self.repos = {repo.id: repo for repo in repositories}
        self.identity = {
            "kind": "web-repository-workspace",
            "version": "1",
            "jobs": str(self.jobs),
            "worktrees": str(self.worktrees),
            "repositories": {key: str(repo.path) for key, repo in self.repos.items()},
        }
        self.jobs.mkdir(parents=True, mode=0o700, exist_ok=True)

    def public_repositories(self):
        return [
            {"id": repo.id, "name": repo.path.name, "path": str(repo.path)}
            for repo in self.repos.values()
        ]

    def directory(self, task_id):
        if not isinstance(task_id, str) or not re.fullmatch(r"[a-f0-9]{32}", task_id):
            raise ValidationError("Invalid repository workspace ID")
        return self.jobs / task_id

    def admit(
        self,
        task_id,
        repo_id,
        task,
        test_command,
        *,
        previous=None,
        previous_diff=None,
        previous_seq=None,
        repair=None,
    ):
        if not isinstance(repo_id, str) or repo_id not in self.repos:
            raise ValidationError("Select a configured repository")
        if (
            not isinstance(test_command, str)
            or not test_command.strip()
            or len(test_command) > 1000
            or "\0" in test_command
        ):
            raise ValidationError("Enter a test command of at most 1,000 characters")
        repo = self.repos[repo_id]
        directory = self.directory(task_id)
        request = {"id": task_id, "repo": repo_id, "task": task, "test_command": test_command}
        if repair is not None:
            if previous is not None:
                raise ValidationError("Repair must start on a new worktree")
            request["repair"] = repair
        if previous is not None:
            if not isinstance(previous_diff, str) or not previous_diff or previous == task_id:
                raise ValidationError("A previous worktree patch is required")
            request.update(
                previous=previous,
                previous_seq=previous_seq,
                previous_sha=hashlib.sha256(previous_diff.encode()).hexdigest(),
            )
        recorded = directory / "request.json"
        inputs = request.copy()

        def retry():
            existing = self.load(task_id)
            if (
                existing.get("previous") != previous
                or (previous is None and existing.get("repair") != repair)
                or any(existing.get(key) != value for key, value in inputs.items())
            ):
                raise ValidationError("This request ID has different repository inputs")
            return existing

        if recorded.exists():
            return retry()
        if previous is None:
            request["revision"] = (
                repair.get("preview", repair["sha"])
                if repair
                else repo.git("rev-parse", "HEAD").decode().strip()
            )
            request["worktree"] = str(self.worktrees / f"web-repo-{task_id}" / repo.path.name)
        else:
            parent = self.load(previous)
            if parent["repo"] != repo_id or previous != parent["id"]:
                raise ValidationError("The previous worktree belongs to a different repository")
            request.update(
                root=parent.get("root", previous),
                worktree=parent["worktree"],
                revision=parent["revision"],
            )
            if "repair" in parent:
                request["repair"] = parent["repair"]
            self.check_previous(request)
        directory.mkdir(mode=0o700, exist_ok=True)
        # Publish the complete request once, even across simultaneous retries.
        with NamedTemporaryFile("w", encoding="utf-8", dir=directory) as pending:
            json.dump(request, pending)
            pending.flush()
            os.fsync(pending.fileno())
            try:
                os.link(pending.name, recorded)
            except FileExistsError:
                return retry()
        return request

    def load(self, task_id):
        return json.loads((self.directory(task_id) / "request.json").read_text())

    def compare_git(self, workspace, task_id, *args, input=None):
        return git(
            "-C",
            workspace,
            f"--git-dir={self.directory(task_id) / 'compare.git'}",
            f"--work-tree={workspace}",
            "-c",
            "core.filemode=true",
            *args,
            input=input,
        ).stdout

    def index(self, workspace, task_id, names):
        self.compare_git(workspace, task_id, "read-tree", "--empty")
        if names:
            self.compare_git(
                workspace,
                task_id,
                "add",
                "--force",
                "--pathspec-from-file=-",
                "--pathspec-file-nul",
                input=b"\0".join(map(os.fsencode, names)) + b"\0",
            )
        return self.compare_git(workspace, task_id, "write-tree").strip().decode()

    @contextmanager
    def lock(self, request):
        root = self.directory(request.get("root", request["id"]))
        with (root / "publication.lock").open("a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            yield root

    def latest(self, request):
        root = request.get("root", request["id"])
        path = self.directory(root) / "latest"
        return path.read_text() if path.exists() else root

    def check_previous(self, request):
        previous = request["previous"]
        directory = self.directory(previous)
        parent = self.load(previous)
        patch = (directory / PATCH).read_bytes()
        if (
            (directory / "publication.json").exists()
            or self.latest(parent) != previous
            or parent["worktree"] != request["worktree"]
            or parent["revision"] != request["revision"]
            or hashlib.sha256(patch).hexdigest() != request["previous_sha"]
        ):
            raise ValidationError("The previous worktree is stale or already published")
        candidate = (directory / "candidate").read_text()
        self.verify_checkout(parent, candidate)
        return patch, candidate

    def verify_checkout(self, request, candidate, paths=None, *, staged_patch=None):
        checkout = Path(request["worktree"])
        directory = self.directory(request["id"])
        repo = self.repos[request["repo"]]
        root = request.get("root", request["id"])

        def compare(*args):
            return self.compare_git(checkout, request["id"], *args)

        def worktree_git(*args):
            return git("-C", checkout, *args, env={"GIT_OPTIONAL_LOCKS": "0"}).stdout

        common = ("rev-parse", "--path-format=absolute", "--git-common-dir")
        if (
            checkout != self.worktrees / f"web-repo-{root}" / repo.path.name
            or checkout.resolve() != checkout
            or worktree_git("rev-parse", "HEAD").decode().strip() != request["revision"]
            or worktree_git("symbolic-ref", "HEAD").decode().strip()
            != f"refs/heads/codex/web-repo-{root}"
            or worktree_git(*common) != repo.git(*common)
        ):
            raise ValidationError("The original worktree changed")
        if paths is None:
            paths = [
                os.fsdecode(path)
                for path in compare(
                    "diff",
                    "--name-only",
                    "--no-renames",
                    "-z",
                    (directory / "baseline").read_text(),
                    candidate,
                ).split(b"\0")
                if path
            ]
        if not all(source_path(path) for path in paths):
            raise ValidationError("Unexpected worktree path")
        status = worktree_git(
            "status", "--porcelain=v1", "-z", "--untracked-files=all", "--no-renames"
        )
        # A retry may find the exact index prepared by our interrupted commit.
        # Any other index belongs to the user, even if the files match.
        if any(line[:1] not in (b" ", b"?") for line in status.split(b"\0") if line):
            if (
                staged_patch is None
                or worktree_git(
                    "diff",
                    "--cached",
                    "--full-index",
                    "--binary",
                    "--no-renames",
                    "--no-ext-diff",
                    request["revision"],
                )
                != staged_patch
            ):
                raise ValidationError("The worktree has staged changes")
        changed = {os.fsdecode(line[3:]) for line in status.split(b"\0") if line}
        if changed != set(paths):
            raise ValidationError("The worktree has unreviewed changes")
        if not paths:
            return
        expected = {}
        for row in compare("ls-tree", "-z", candidate, "--", *paths).split(b"\0"):
            if row:
                header, name = row.split(b"\t", 1)
                mode, _, blob = header.split()
                expected[os.fsdecode(name)] = (mode, blob)
        for name in paths:
            path = checkout / name
            target = expected.get(name)
            if path.resolve() != path:
                raise ValidationError("The worktree has unreviewed changes")
            if target is None:
                if path.exists():
                    raise ValidationError("The worktree has unreviewed changes")
                continue
            if not path.is_file():
                raise ValidationError("The worktree has unreviewed changes")
            mode = b"100755" if path.stat().st_mode & stat.S_IXUSR else b"100644"
            if (mode, compare("hash-object", "--no-filters", path).strip()) != target:
                raise ValidationError("The worktree has unreviewed changes")

    def create_checkout(self, repo, revision, checkout, task_id, paths):
        checkout.parent.mkdir(parents=True, exist_ok=True)
        repo.git(
            "worktree",
            "add",
            "--no-checkout",
            "-b",
            f"codex/web-repo-{task_id}",
            checkout,
            revision,
        )
        patterns = "".join("/" + re.sub(r"([*?\[\]])", r"\\\1", name) + "\n" for name in paths)
        git(
            "-C",
            checkout,
            "sparse-checkout",
            "set",
            "--no-cone",
            "--stdin",
            input=os.fsencode(patterns),
        )
        git("-C", checkout, "read-tree", "-m", "-u", "HEAD")

    def seed(self, workspace, task_id):
        request = self.load(task_id)
        repo, revision = self.repos[request["repo"]], request["revision"]
        paths = repo.source_paths(revision)
        checkout = Path(request["worktree"])
        if "previous" not in request:
            self.create_checkout(repo, revision, checkout, task_id, paths)
        else:
            previous, original = self.check_previous(request)
        archive = repo.git("archive", revision, "--", *paths)
        with tarfile.open(fileobj=io.BytesIO(archive)) as source:
            source.extractall(workspace, filter="data")
        git("init", "--bare", "-q", self.directory(task_id) / "compare.git")
        baseline = self.index(workspace, task_id, paths)
        (self.directory(task_id) / "baseline").write_text(baseline)

        if "previous" in request:
            self.compare_git(
                workspace, task_id, "apply", "--index", "--whitespace=nowarn", input=previous
            )
            start = self.compare_git(workspace, task_id, "write-tree").strip().decode()
            if start != original:
                raise ValidationError("The previous worktree patch no longer matches")
            (self.directory(task_id) / "start").write_text(start)
            paths = [
                os.fsdecode(name)
                for name in self.compare_git(workspace, task_id, "ls-files", "-z").split(b"\0")
                if name
            ]
        for name in paths:
            file = workspace / name
            file.chmod(0o777 if file.stat().st_mode & stat.S_IXUSR else 0o666)
            for parent in file.parents:
                if parent == workspace:
                    break
                parent.chmod(0o777)

    def collect(self, workspace, task_id):
        names, total = [], 0
        for directory, dirs, files in os.walk(workspace):
            dirs[:] = [name for name in dirs if not excluded(name)]
            for folder in dirs:
                if (Path(directory) / folder).is_symlink():
                    raise ValidationError("Repository changes require regular source paths")
            for file in files:
                path = Path(directory) / file
                name = path.relative_to(workspace).as_posix()
                if not source_path(name):
                    continue
                info = path.lstat()
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValidationError("Repository changes require regular source files")
                names.append(name)
                total += info.st_size
                if len(names) > MAX_FILES or total > MAX_BYTES:
                    raise ValidationError("The changed source projection exceeds its allowance")
        directory = self.directory(task_id)
        candidate = self.index(workspace, task_id, names)
        patch = self.compare_git(
            workspace,
            task_id,
            "diff",
            "--binary",
            "--no-renames",
            "--no-ext-diff",
            (directory / "baseline").read_text(),
            candidate,
        )
        if len(patch) > MAX_PATCH:
            raise ValidationError("The repository diff exceeds its byte allowance")
        (directory / "candidate").write_text(candidate)
        if (directory / "start").exists():
            delta = self.compare_git(
                workspace,
                task_id,
                "diff",
                "--binary",
                "--no-renames",
                "--no-ext-diff",
                (directory / "start").read_text(),
                candidate,
            )
            (directory / "increment.patch").write_bytes(delta)
        (directory / PATCH).write_bytes(patch)
        return [{"path": PATCH, "size": len(patch), "sha256": hashlib.sha256(patch).hexdigest()}]

    def checked_patch(self, task_id, artifact):
        patch = (self.directory(task_id) / PATCH).read_bytes()
        if artifact != {
            "path": PATCH,
            "size": len(patch),
            "sha256": hashlib.sha256(patch).hexdigest(),
        }:
            raise ValidationError("The repository patch no longer matches its native receipt")
        return {"worktree": self.load(task_id)["worktree"], "diff": patch.decode()}

    def apply(self, task_id, patch):
        request = self.load(task_id)
        directory = self.directory(task_id)
        checkout = Path(request["worktree"])
        with self.lock(request) as root:
            candidate = (directory / "candidate").read_text()
            baseline = (directory / "baseline").read_text()

            def diff(before):
                return self.compare_git(
                    checkout,
                    task_id,
                    "diff",
                    "--binary",
                    "--no-renames",
                    "--no-ext-diff",
                    before,
                    candidate,
                )

            if diff(baseline) != patch.encode():
                raise ValidationError("The worktree patch no longer matches")
            if (directory / "publication.json").exists() or (
                "previous" in request
                and (self.directory(request["previous"]) / "publication.json").exists()
            ):
                raise ValidationError("Publication has already started for this worktree")
            if self.latest(request) not in (task_id, request.get("previous")):
                raise ValidationError("The worktree belongs to a newer turn")
            try:
                self.verify_checkout(request, candidate)
            except ValidationError:
                if "previous" in request:
                    _, original = self.check_previous(request)
                    if (directory / "start").read_text() != original:
                        raise ValidationError("The previous worktree changed") from None
                    data = diff(original)
                else:
                    self.verify_checkout(request, baseline)
                    data = patch.encode()
                if data:
                    git("-C", checkout, "apply", "--check", input=data)
                    git("-C", checkout, "apply", "--whitespace=nowarn", input=data)
                self.verify_checkout(request, candidate)
            if "previous" in request:
                pending = root / "latest.tmp"
                pending.write_text(task_id)
                pending.replace(root / "latest")

    async def stage(self, workspace, task):
        await finish_file_operation(self.seed, workspace, workspace_id(task))

    async def collect_changes(self, workspace, task):
        return await finish_file_operation(self.collect, workspace, workspace_id(task))


async def finish_file_operation(function, *args):
    pending = asyncio.create_task(asyncio.to_thread(function, *args))
    try:
        return await asyncio.shield(pending)
    except asyncio.CancelledError:
        await asyncio.gather(pending, return_exceptions=True)
        raise


def workspace_id(task):
    match = WORKSPACE_ID.match(task)
    if match is None:
        raise ValidationError("The native request does not identify an approved workspace")
    return match[1]
