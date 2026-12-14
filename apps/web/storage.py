"""Offline, verified snapshots of the local UI and SDK session stores."""

import fcntl
import hashlib
import json
import os
import re
import shutil
import sqlite3
from contextlib import closing, contextmanager
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from relf_agent import SessionRef
from relf_agent.types import digest

DATABASES = ("web.sqlite", "runs.sqlite")
TASK_FILE = re.compile(
    r"repository-tasks/[a-f0-9]{32}/(?:(?:request|publication|ci)\.json|increment\.patch)"
)
RECORD_CACHE = re.compile(r"checks-[a-f0-9]{32}\.json")
NATIVE = (
    "repository-native",
    "native-coding",
    "repository-native.sqlite",
    "native.sqlite",
    "history-only",
)


class StorageError(ValueError):
    pass


@contextmanager
def exclusive(directory):
    # The directory lock also covers migrations and the gap between closing
    # the SDK and taking a consistent snapshot of both databases.
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            coordinator = directory / "runs.sqlite.coordinator"
            if coordinator.exists():
                with coordinator.open("rb") as owner:
                    fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise StorageError("Workspace busy. Stop the server first.") from exc
        yield
    finally:
        os.close(fd)


def regular(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
        raise StorageError(f"Expected a regular file: {path.name}")
    return path


def database(path):
    return closing(sqlite3.connect(regular(path).as_uri() + "?mode=ro", uri=True))


def inspect_data(directory, *, allow_new=False, original=None):
    names = {p.name for p in directory.iterdir()}
    if "manifest.json" in names:
        raise StorageError("Snapshot directory. Use --restore-from before starting.")
    missing = [name for name in DATABASES if name not in names]
    if missing:
        traces = names.intersection({"repository-tasks", *NATIVE, "runs.sqlite.coordinator"})
        traces.update(n for n in names if n.startswith(DATABASES) or RECORD_CACHE.fullmatch(n))
        if allow_new and not traces:
            return None
        hint = (
            " Check repository-tasks for publication.json and ci.json."
            if "repository-tasks" in traces
            else ""
        )
        raise StorageError(
            f"Missing {', '.join(missing)}. Preserve this directory and recover from backup.{hint}"
        )
    with database(directory / DATABASES[0]) as web, database(directory / DATABASES[1]) as runs:
        for db in (web, runs):
            if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
                raise StorageError("SQLite database integrity check failed")
        runs.execute("SELECT id FROM runs LIMIT 0")
        web.execute("SELECT session_id FROM prompts LIMIT 0")
        expected = digest(
            ["sqlite-session-resource", f"sqlite:{(original or directory) / 'runs.sqlite'}"]
        )
        count = 0
        for sid, raw in web.execute("SELECT id, ref FROM sessions"):
            ref = SessionRef.from_dict(json.loads(raw))
            if ref.key.session_id != sid or ref.key.resource_id != expected:
                raise StorageError("Session belongs to a different data directory")
            if not runs.execute(
                "SELECT 1 FROM agent_sessions WHERE key_id=?", (ref.key.key_id,)
            ).fetchone():
                raise StorageError("Session missing from runs.sqlite")
            count += 1
        if web.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='recovered'"
        ).fetchone():
            count += web.execute("SELECT COUNT(*) FROM recovered").fetchone()[0]
        return count


def checksum(path):
    with regular(path).open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def task_files(directory):
    for item in directory.iterdir():
        if RECORD_CACHE.fullmatch(item.name):
            yield regular(item).name
    jobs = directory / "repository-tasks"
    if jobs.is_symlink():
        raise StorageError("Unexpected link in repository-tasks")
    if not jobs.exists():
        return
    for task in jobs.iterdir():
        if not re.fullmatch("[a-f0-9]{32}", task.name):
            continue
        if task.is_symlink() or not task.is_dir():
            raise StorageError("Unexpected repository task path")
        for name in ("request.json", "publication.json", "ci.json", "increment.patch"):
            file = task / name
            if file.exists() or file.is_symlink():
                yield regular(file).relative_to(directory).as_posix()


@contextmanager
def new_directory(destination):
    if destination.exists() or destination.is_symlink():
        raise StorageError(f"Destination already exists: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with TemporaryDirectory(dir=destination.parent) as tmp:
        staging = Path(tmp)
        yield staging
        if destination.exists() or destination.is_symlink():
            raise StorageError("Destination already exists")
        staging.rename(destination)


def backup(directory, destination):
    if destination == directory or directory in destination.parents:
        raise StorageError("Use a backup path outside the workspace")
    with new_directory(destination) as stage:
        for name in DATABASES:
            with database(directory / name) as src, closing(sqlite3.connect(stage / name)) as dst:
                src.backup(dst)
                dst.execute("PRAGMA journal_mode=DELETE")
        files = list(DATABASES)
        for name in task_files(directory):
            (stage / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(directory / name, stage / name)
            files.append(name)
        inspect_data(stage, original=directory)
        manifest = {
            "version": 1,
            "directory": str(directory),
            "history_only": any((directory / n).exists() for n in NATIVE)
            or any(TASK_FILE.fullmatch(n) for n in files),
            "sha256": {n: checksum(stage / n) for n in files},
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2))


def restore(directory, snapshot):
    manifest = json.loads(regular(snapshot / "manifest.json").read_text())
    if (
        not isinstance(manifest, dict)
        or manifest.get("version") != 1
        or manifest.get("directory") != str(directory)
    ):
        raise StorageError("Restore to the original absolute data directory")
    hashes = manifest.get("sha256")
    if not isinstance(hashes, dict) or not set(DATABASES).issubset(hashes):
        raise StorageError("Incomplete snapshot")
    with new_directory(directory) as stage:
        for name, expected in hashes.items():
            if (
                name not in DATABASES
                and not TASK_FILE.fullmatch(name)
                and not RECORD_CACHE.fullmatch(name)
            ):
                raise StorageError("Unexpected snapshot path")
            source, target = snapshot / name, stage / name
            if source.resolve() != source:
                raise StorageError("Unexpected snapshot link")
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(regular(source), target)
            if checksum(target) != expected:
                raise StorageError(f"Snapshot checksum mismatch: {name}")
        if manifest.get("history_only", True) or any(TASK_FILE.fullmatch(n) for n in hashes):
            (stage / "history-only").touch()
        inspect_data(stage, original=directory)


@contextmanager
def workspace(directory, backups=None):
    directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    with exclusive(directory):
        count = inspect_data(directory, allow_new=True)

        def snapshot(phase):
            if backups is not None:
                dest = backups / f"{date.today().isoformat()}-{phase}"
                if not dest.exists():
                    backup(directory, dest)

        if count:
            snapshot("startup")
        yield
        if backups is not None and inspect_data(directory):
            snapshot("shutdown")
