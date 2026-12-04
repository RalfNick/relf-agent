import json
import os
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

import pytest

import relf_agent
from relf_agent.starter import create_starter

from .test_ingestion_starter import subprocess_result


def test_installed_hybrid_starter_explicit_index_query_and_resume(tmp_path):
    app = tmp_path / "hybrid"
    generated = create_starter(app, template="hybrid")
    assert generated.template == "hybrid"
    book = tmp_path / "runbook.md"
    book.write_text("# Pool timeout\nInspect the connection pool.\n", encoding="utf8")
    main = [sys.executable, "-m", "agent_app"]
    empty = json.loads(
        subprocess_result(
            [*main, "query", "--query", "pool timeout", "--command-id", "empty"], cwd=app
        )
    )
    assert empty["result"]["grounded"] is False
    ingest = [
        *main,
        "ingest",
        book,
        "--document-id",
        "pool",
        "--command-id",
        "first",
        "--expected-version",
        "0",
    ]
    first = json.loads(subprocess_result(ingest, cwd=app))
    assert first["status"] == "knowledge_committed"
    publish = [*main, "index", "--ingestion-command-id", "first"]
    published = json.loads(subprocess_result(publish, cwd=app))
    assert published == {
        "status": "published",
        "document_id": "pool",
        "document_version": 1,
        "embedding": "offline-token-hash",
    }
    assert json.loads(subprocess_result(publish, cwd=app)) == {
        **published,
        "status": "already_indexed",
    }
    indexed = json.loads(subprocess_result([*main, "index", "--document-id", "pool"], cwd=app))
    assert indexed["status"] == "index_call_completed" and indexed["document_id"] == "pool"
    assert json.loads(subprocess_result(ingest, cwd=app)) == first
    replayed_page = json.loads(
        subprocess_result([*main, "reconcile-index", "--after", "0"], cwd=app)
    )
    assert replayed_page["next_sequence"] == 1 and replayed_page["already_indexed"] == 1
    empty_page = json.loads(subprocess_result([*main, "reconcile-index", "--after", "1"], cwd=app))
    assert empty_page["next_sequence"] == 1 and empty_page["already_indexed"] == 0
    consumer = [*main, "reconcile-index", "--consumer", "primary"]
    persisted = json.loads(subprocess_result(consumer, cwd=app))
    assert persisted["next_sequence"] == 1 and persisted["already_indexed"] == 1
    persisted = json.loads(subprocess_result(consumer, cwd=app))
    assert persisted["next_sequence"] == 1 and persisted["already_indexed"] == 0
    submitted = json.loads(
        subprocess_result(
            [*main, "query", "--query", "pool timeout", "--command-id", "answer", "--submit-only"],
            cwd=app,
        )
    )
    resumed = json.loads(
        subprocess_result(
            [
                sys.executable,
                "-m",
                "relf_agent.cli",
                "--db",
                ".ralf/runs.sqlite",
                "--factory",
                generated.factory,
                "resume",
                submitted["run_id"],
            ],
            cwd=app,
        )
    )
    assert resumed["state"] == "succeeded" and resumed["result"]["grounded"] is True
    assert all(
        c["document_id"] == "pool" and c["version"] == 1 for c in resumed["result"]["citations"]
    )
    assert (app / ".ralf/runs.sqlite.vectors.sqlite").is_file()


@pytest.mark.skipif(os.name != "posix", reason="exercises POSIX SIGTERM")
def test_watch_index_handles_new_ingestion_alongside_queries_and_stops(tmp_path):
    app = tmp_path / "hybrid"
    create_starter(app, template="hybrid")
    book = tmp_path / "runbook.md"
    book.write_text("Inspect the connection pool.", encoding="utf8")
    main = [sys.executable, "-m", "agent_app"]
    package_root = Path(relf_agent.__file__).resolve().parent.parent

    def ingest(command, version):
        return json.loads(
            subprocess_result(
                [
                    *main,
                    "ingest",
                    book,
                    "--document-id",
                    "pool",
                    "--command-id",
                    command,
                    "--expected-version",
                    version,
                ],
                cwd=app,
            )
        )

    def wait_for_position(process, seq):
        knowledge = app / ".ralf/runs.sqlite.knowledge.sqlite"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and process.poll() is None:
            with closing(sqlite3.connect(knowledge)) as conn:
                row = conn.execute(
                    "SELECT sequence FROM knowledge_index_checkpoints WHERE consumer=?",
                    ("primary",),
                ).fetchone()
            if row == (seq,):
                return
            time.sleep(0.02)
        pytest.fail(f"Watch process did not reach checkpoint {seq}")

    assert ingest("one", 0)["status"] == "knowledge_committed"
    with subprocess.Popen(
        [*main, "watch-index", "--consumer", "primary", "--poll-seconds", "0.05"],
        cwd=app,
        env={"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(package_root)},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as watcher:
        try:
            wait_for_position(watcher, 1)
            book.write_text("Tune the connection pool.", encoding="utf8")
            assert ingest("two", 1)["status"] == "knowledge_committed"
            wait_for_position(watcher, 2)
            answer = json.loads(
                subprocess_result(
                    [*main, "query", "--query", "connection pool", "--command-id", "q"], cwd=app
                )
            )
            assert answer["result"]["grounded"]
            assert {item["version"] for item in answer["result"]["citations"]} == {2}
            watcher.terminate()
            output, stderr = watcher.communicate(timeout=10)
            assert watcher.returncode == 0, stderr
        finally:
            if watcher.poll() is None:
                watcher.kill()
    assert json.loads(output) == {
        "state": "stopped",
        "position": 2,
        "consecutive_failures": 0,
        "error_code": None,
    }
