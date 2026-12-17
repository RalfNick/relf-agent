"""Recover published evidence without reconstructing or replaying an SDK Run."""

import hashlib
import json
import re
import sqlite3
from contextlib import closing

from relf_agent import SQLiteStore

from .publication import publication_body
from .pull_request_checks import link
from .storage import StorageError, regular, workspace


def read_bundle(bundle):
    def read(name, limit=512_000):
        path = regular(bundle / name)
        if path.stat().st_size > limit:
            raise StorageError(f"Record too large: {name}")
        return path.read_bytes().decode("utf-8")

    try:
        run = json.loads(read("run.json"))
        published = json.loads(read("publication.json"))
        sid, rid = run["session_id"], run["run_id"]
        repo, commit, pr = published["target"]["repository"], published["commit"], published["pr"]
        number = pr["number"]
        if not (
            re.fullmatch("[a-f0-9]{32}", sid)
            and re.fullmatch("[a-f0-9]{32}", rid)
            and re.fullmatch(r"[\w.-]+/[\w.-]+", repo, re.ASCII)
            and all(part not in (".", "..") for part in repo.split("/"))
            and re.fullmatch("[a-f0-9]{40}", commit)
            and type(number) is int
            and number > 0
            and pr["url"] == f"https://github.com/{repo}/pull/{number}"
            and run["state"] == "succeeded"
            and published["state"] == "published"
            and run["publication_status"]["pr"] == pr
            and isinstance(published["title"], str)
        ):
            raise StorageError("Run and PR information do not match")
        patch, note, log = read("changes.patch"), read("CHANGELOG.md"), read("tests.txt")
        if hashlib.sha256(patch.encode()).hexdigest() != published["patch_sha256"]:
            raise StorageError("Repository patch checksum mismatch")
        verification = run["verification"]
        if not (
            type(verification["test_exit"]) is int
            and verification["test_exit"] == published.get("test_exit", 0)
            and publication_body(note, verification["test_exit"]) == published["body"]
            and log.startswith(f"$ {verification['test_command']}\n")
            and log.rstrip().endswith(f"\nExit status: {verification['test_exit']}")
        ):
            raise StorageError("Record does not match the report or test result")
        checks = None
        if (bundle / "ci.json").exists():
            checks = json.loads(read("ci.json", 4_000_000))
            if checks["pr"]["url"] != pr["url"] or checks["pr"]["sha"] != commit:
                raise StorageError("CI snapshot belongs to another PR or commit")
            for check in checks["checks"]:
                check["url"] = link(check.get("url"))
            checks["stale"] = True
        entry = {
            "id": sid,
            "title": published["title"],
            "mode": "repository",
            "project": repo,
            "state": "recovered",
            "recovered": True,
            "busy": False,
            "archived": False,
            "read_only": True,
        }
        turn = {
            "seq": 1,
            "run_id": rid,
            "state": "succeeded",
            "text": f"{repo} · PR #{number} · {commit[:12]}",
            "worktree": run["worktree"],
            "result": note,
            "diff": patch,
            "verification": verification,
            "artifacts": ["changes.patch", "CHANGELOG.md", "tests.txt"],
            "publication_status": {"state": "published", "pr": pr},
        }
        evidence = {"turn": turn, "test_log": log, "checks": checks}
        if all(published["target"].get(key) for key in ("base", "head")):
            evidence["published"] = {
                key: published[key] for key in ("target", "commit", "pr", "state")
            }
        return entry, evidence
    except (KeyError, TypeError, AttributeError, json.JSONDecodeError) as exc:
        raise StorageError("Malformed publication bundle") from exc


def import_record(directory, bundle, backups):
    entry, evidence = read_bundle(bundle)
    sid = entry["id"]
    with (
        workspace(directory, backups),
        closing(SQLiteStore(directory / "runs.sqlite")),
        closing(sqlite3.connect(directory / "web.sqlite")) as db,
    ):
        initialize(db)
        content = json.dumps(evidence, ensure_ascii=False, sort_keys=True)
        row = db.execute("SELECT evidence FROM recovered WHERE id=?", (sid,)).fetchone()
        if db.execute("SELECT 1 FROM sessions WHERE id=?", (sid,)).fetchone():
            raise StorageError("An unrelated session already uses this ID")
        if row and row[0] != content:
            # An older import may only contain the verified evidence and CI snapshot.
            prior = json.loads(row[0])
            if "published" in prior or prior != {
                k: v for k, v in evidence.items() if k != "published"
            }:
                raise StorageError("An unrelated session already uses this ID")
            with db:
                db.execute("UPDATE recovered SET evidence=? WHERE id=?", (content, sid))
        with db:
            db.execute(
                "INSERT OR IGNORE INTO recovered VALUES (?,?,?)", (sid, json.dumps(entry), content)
            )
    return sid


def initialize(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS sessions (
            id TEXT PRIMARY KEY, ref TEXT NOT NULL, mode TEXT NOT NULL DEFAULT 'single'
        );
        CREATE TABLE IF NOT EXISTS prompts (
            session_id TEXT NOT NULL, command TEXT NOT NULL, text TEXT NOT NULL,
            PRIMARY KEY (session_id, command)
        );
        CREATE TABLE IF NOT EXISTS cancelled_replies (
            run_id TEXT PRIMARY KEY, displayed_through INTEGER
        );
        CREATE TABLE IF NOT EXISTS continuations (
            command TEXT PRIMARY KEY, source_seq INTEGER NOT NULL,
            root_seq INTEGER NOT NULL, prefix TEXT NOT NULL
        );
        """)
    if "mode" not in {column[1] for column in db.execute("PRAGMA table_info(sessions)")}:
        db.execute("ALTER TABLE sessions ADD COLUMN mode TEXT NOT NULL DEFAULT 'single'")
    db.execute(
        "CREATE TABLE IF NOT EXISTS recovered (id TEXT PRIMARY KEY, entry TEXT, evidence TEXT)"
    )
