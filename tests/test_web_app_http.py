"""Exercise the standalone UI gateway with a real HTTP connection and SQLite runtime."""

import asyncio
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tarfile
import time
from contextlib import closing, contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest


def child_environment():
    names = ("PATH", "TMPDIR", "TEMP", "TMP", "RELF_WEB_TEST_IMAGE", "DOCKER_HOST")
    return {key: os.environ[key] for key in names if key in os.environ}


def test_web_cli_subprocess_does_not_inherit_credentials(tmp_path, monkeypatch):
    pytest.importorskip("uvicorn")
    original = subprocess.run
    monkeypatch.setenv("OPENAI_API_KEY", "fixture-only")
    monkeypatch.setenv("GH_TOKEN", "fixture-only")

    def check_environment(*args, **options):
        environment = options.get("env", os.environ)
        inherited = {"OPENAI_API_KEY", "GH_TOKEN"}.intersection(environment)
        assert not inherited
        return original(*args, **options)

    monkeypatch.setattr(subprocess, "run", check_environment)
    assert web_cli(tmp_path, "--help").returncode == 0


def test_source_distribution_includes_workspace_and_browser_assets(tmp_path):
    root = Path(__file__).resolve().parents[1]
    for name in ("pyproject.toml", "MANIFEST.in", "README.md", "LICENSE", "NOTICE"):
        shutil.copy2(root / name, tmp_path / name)
    for name in ("src", "apps/web"):
        shutil.copytree(
            root / name, tmp_path / name, ignore=shutil.ignore_patterns("__pycache__", "*.egg-info")
        )
    built = subprocess.run(
        [sys.executable, "-m", "build", "--no-isolation", "--sdist"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=90,
        env={"PATH": os.defpath},
    )
    assert built.returncode == 0, built.stderr
    (archive,) = (tmp_path / "dist").glob("*.tar.gz")
    with tarfile.open(archive) as package:
        included = {member.partition("/")[2] for member in package.getnames()}
        required = {
            p.relative_to(tmp_path).as_posix()
            for p in (tmp_path / "apps/web").rglob("*")
            if p.suffix in {".py", ".md", ".html", ".css", ".js"}
        }
        assert "apps/web/__main__.py" in required
        assert required <= included


@contextmanager
def serve(path, *, factory="apps.web.server", timeout=5):
    pytest.importorskip("uvicorn")
    source = Path(__file__).resolve().parents[1]
    launcher = (
        "from pathlib import Path; import sys, uvicorn; "
        f"from {factory} import create_app; "
        "uvicorn.run(create_app(Path(sys.argv[1])), fd=int(sys.argv[2]), "
        "lifespan='on', log_level='error')"
    )
    with socket.socket() as listener, (path / "server.log").open("w+") as log:
        listener.bind(("127.0.0.1", 0))
        listener.listen(32)
        url = f"http://127.0.0.1:{listener.getsockname()[1]}"
        with subprocess.Popen(
            [sys.executable, "-c", launcher, str(path), str(listener.fileno())],
            cwd=source,
            env=child_environment(),
            pass_fds=(listener.fileno(),),
            stdout=log,
            stderr=subprocess.STDOUT,
        ) as process:
            try:
                with httpx.Client(base_url=url, timeout=timeout, trust_env=False) as client:
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline and process.poll() is None:
                        try:
                            if client.get("/api/sessions", timeout=0.2).is_success:
                                break
                        except httpx.HTTPError:
                            pass
                        time.sleep(0.02)
                    else:
                        log.seek(0)
                        pytest.fail("Web service did not start: " + log.read())
                    yield client
            finally:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()


def create_session(client):
    session_id = uuid4().hex
    client.post("/api/sessions", json={"id": session_id}).raise_for_status()
    return f"/api/sessions/{session_id}"


def submit(client, session, text, command=None):
    return client.post(session + "/turns", json={"id": command or uuid4().hex, "text": text})


def events(response):
    item = {}
    for line in response.iter_lines():
        if line.startswith("id: "):
            item["id"] = line[4:]
        elif line.startswith("event: "):
            item["event"] = line[7:]
        elif line.startswith("data: "):
            item["data"] = json.loads(line[6:])
        elif not line and item:
            yield item
            item = {}


def finish(client, session, turn):
    with client.stream("GET", f"{session}/turns/{turn}/events") as response:
        return list(events(response.raise_for_status()))[-1]["data"]


def test_conversation_uses_framework_history_and_survives_a_restart(tmp_path):
    with serve(tmp_path) as client:
        assert client.get("/").status_code == 200
        session = create_session(client)
        command_id = uuid4().hex
        first = submit(client, session, "北极星", command_id).raise_for_status().json()
        assert finish(client, session, 1)["state"] == "succeeded"
        assert submit(client, session, "北极星", command_id).json()["run_id"] == first["run_id"]
        assert submit(client, session, "新任务", command_id).status_code == 409
    with serve(tmp_path) as client:
        assert client.get("/api/sessions").json()["sessions"][0]["title"] == "北极星"
        assert client.get(session).json()["turns"][0]["text"] == "北极星"
        assert submit(client, session, "我刚才发了什么？").raise_for_status().json()["seq"] == 2
        result = finish(client, session, 2)["result"]
        assert "本轮你发送了「我刚才发了什么？」" in result
        assert "上轮你发送了「北极星」" in result
        assert "Reference memory" not in result
        assert [t["seq"] for t in client.get(session).json()["turns"]] == [1, 2]


@pytest.mark.parametrize("mode", ["shown_prefix", "empty_prefix", "legacy"])
def test_live_stream_reconnect_and_cancel_share_original_run(tmp_path, mode):
    with serve(tmp_path) as client:
        session = create_session(client)
        run = submit(client, session, "等待取消" * 50).raise_for_status().json()
        stream = f"{session}/turns/1/events"
        with client.stream("GET", stream) as response:
            incoming = events(response.raise_for_status())
            assert next(incoming)["data"]["phase"] == "run_submitted"
            assert next(incoming)["data"]["phase"] == "model_dispatched"
            first = next(event for event in incoming if event["event"] == "text")
        assert client.get(session).json()["turns"][0]["run_id"] == run["run_id"]
        assert client.get(session).json()["busy"]
        other = create_session(client)
        assert client.get(f"{other}/turns/1/events").status_code == 404
        assert client.get(stream, headers={"Last-Event-ID": "bad"}).status_code == 400
        with (
            client.stream("GET", stream, headers={"Last-Event-ID": first["id"]}) as response,
            httpx.Client(base_url=client.base_url, trust_env=False) as control,
        ):
            incoming = events(response.raise_for_status())
            replay = next(event for event in incoming if event["event"] == "text")
            assert replay["id"] != first["id"]
            # The stopping browser last rendered the first frame. Another
            # observer has already seen a larger prefix for the same Run.
            body = {"shown_prefix": {"cursor": first["id"]}, "empty_prefix": {"cursor": None}}
            assert control.post(f"{session}/turns/1/cancel", json=body.get(mode, {})).is_success
            assert control.post(f"{session}/turns/1/cancel", json={}).is_success
            tail = list(incoming)
            # Frames already buffered before the POST can still arrive before
            # the durable cancellation event.
            stop = next(
                index
                for index, item in enumerate(tail)
                if item["data"].get("phase") == "cancel_applied"
            )
            assert all(item["event"] != "text" for item in tail[stop + 1 :])
            assert all(item["data"].get("phase") != "model_response_recorded" for item in tail)
            done = tail[-1]["data"]
            assert done["state"] == "cancelled"
            assert done["run_id"] == run["run_id"]
            expected = {
                "shown_prefix": first["data"]["text"],
                "empty_prefix": "",
                "legacy": "".join(
                    item["data"]["text"]
                    for item in [first, replay, *tail[:stop]]
                    if item["event"] == "text"
                ),
            }[mode]
            assert done["partial_text"] == expected
            assert done["result"] is None
    with serve(tmp_path) as client:
        restored = client.get(session).raise_for_status().json()["turns"][0]
        assert restored["state"] == "cancelled"
        assert restored["run_id"] == run["run_id"]
        assert restored["partial_text"] == expected


def test_web_mutations_reject_unrelated_browser_origins(tmp_path):
    with serve(tmp_path) as client:
        assert (
            client.post(
                "/api/sessions", json={"id": uuid4().hex}, headers={"Origin": "http://other.test"}
            ).status_code
            == 403
        )
        assert not client.get("/api/sessions").json()["sessions"]


def test_stopped_reply_continues_once_after_restart_without_repeating_its_prefix(tmp_path):
    with serve(tmp_path) as client:
        session = create_session(client)
        original = submit(client, session, "逐条整理这些笔记" * 30).raise_for_status().json()
        with (
            client.stream("GET", session + "/turns/1/events") as response,
            httpx.Client(base_url=client.base_url, trust_env=False) as control,
        ):
            incoming = events(response.raise_for_status())
            first = next(item for item in incoming if item["event"] == "text")
            assert control.post(session + "/turns/1/continue", json={}).status_code != 202
            control.post(
                session + "/turns/1/cancel", json={"cursor": first["id"]}
            ).raise_for_status()
            stopped = list(incoming)[-1]["data"]
            assert stopped["state"] == "cancelled"
            prefix = stopped["partial_text"]
    with serve(tmp_path) as client:
        url = session + "/turns/1/continue"
        continuation = client.post(url, json={}).raise_for_status().json()
        assert continuation["seq"] == 2 and continuation["continued_from"] == 1
        assert continuation["run_id"] != original["run_id"]
        assert client.post(url, json={}).json()["run_id"] == continuation["run_id"]
        with client.stream("GET", session + "/turns/2/events") as response:
            output = list(events(response.raise_for_status()))
        novel = "".join(item["data"]["text"] for item in output if item["event"] == "text")
        assert "接着上一段生成本地演示回复" in novel
        assert prefix not in novel
        assert output[-1]["data"]["result"] == novel
        turns = client.get(session).raise_for_status().json()["turns"]
        assert len(turns) == 2
        assert turns[0]["partial_text"] == prefix
        assert turns[1]["continued_from"] == 1
        assert turns[1]["result"] == novel


@pytest.mark.parametrize("echo", ["第一条完成。\n第二条写到", "第二条写到"])
def test_continuation_filters_echoes_split_across_stream_chunks(echo):
    from apps.web.continuation import ContinuationStream, novel_text

    prefix = "第一条完成。\n第二条写到"
    suffix = "这里。\n第三条新内容。"
    stream = ContinuationStream(prefix)
    assert stream.feed(echo[:3]) == ""
    assert stream.feed(echo[3:]) == ""
    assert stream.feed(suffix[:3]) == suffix[:3]
    assert stream.feed(suffix[3:]) == suffix[3:]
    assert novel_text(prefix, echo + suffix) == suffix


def test_team_plan_runs_parallel_agents_then_writer_and_survives_restart(tmp_path):
    session_id = uuid4().hex
    session = f"/api/sessions/{session_id}"
    with serve(tmp_path) as client:
        created = client.post("/api/sessions", json={"id": session_id, "mode": "team"})
        assert created.raise_for_status().json()["mode"] == "team"
        run = submit(client, session, "社区读书会排期").raise_for_status().json()
        with client.stream("GET", session + "/turns/1/events") as response:
            updates = list(events(response.raise_for_status()))
        plans = [item["data"] for item in updates if item["event"] == "plan"]
        assert any(
            {step["role"] for step in plan["steps"] if step["state"] in {"queued", "running"}}
            == {"analyst", "reviewer"}
            for plan in plans
        )
        result = updates[-1]["data"]
        assert result["run_id"] == run["run_id"] and result["state"] == "succeeded"
        assert "社区读书会排期" in result["result"]
        assert "分析依据" in result["result"] and "复核依据" in result["result"]
        steps = result["plan"]["steps"]
        assert [step["role"] for step in steps] == ["analyst", "reviewer", "writer"]
        assert steps[-1]["depends_on"] == [steps[0]["id"], steps[1]["id"]]
        assert all(step["state"] == "succeeded" for step in steps)
        assert len({step["run_id"] for step in steps}) == 3
        assert result["plan"]["planner_state"] == "succeeded"
    with serve(tmp_path) as client:
        restored = client.get(session).raise_for_status().json()
        assert restored["mode"] == "team"
        assert restored["turns"][0]["plan"] == result["plan"]
        assert restored["turns"][0]["result"] == result["result"]
    with closing(sqlite3.connect(tmp_path / "runs.sqlite")) as db:
        order = {
            (run_id, kind): position
            for position, run_id, kind in db.execute(
                "SELECT rowid, run_id, kind FROM events WHERE kind IN "
                "('model_dispatched', 'model_response_recorded')"
            )
        }
    branches = [step["run_id"] for step in steps[:2]]
    assert max(order[(run_id, "model_dispatched")] for run_id in branches) < min(
        order[(run_id, "model_response_recorded")] for run_id in branches
    )
    assert (
        max(order[(run_id, "model_response_recorded")] for run_id in branches)
        < order[(steps[2]["run_id"], "model_dispatched")]
    )


def test_team_stop_cancels_both_running_agents_before_writer_dispatch(tmp_path):
    with serve(tmp_path) as client:
        sid = uuid4().hex
        client.post("/api/sessions", json={"id": sid, "mode": "team"}).raise_for_status()
        session = f"/api/sessions/{sid}"
        submit(client, session, "暂停这次多人任务").raise_for_status()
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            turn = client.get(session).raise_for_status().json()["turns"][0]
            running = [step["role"] for step in turn["plan"]["steps"] if step["state"] == "running"]
            if running == ["analyst", "reviewer"]:
                break
            time.sleep(0.02)
        else:
            pytest.fail("The two branches never ran simultaneously")
        client.post(session + "/turns/1/cancel", json={"cursor": None}).raise_for_status()
        stopped = finish(client, session, 1)
        assert stopped["state"] == "cancelled"
        analyst, reviewer, writer = stopped["plan"]["steps"]
        assert analyst["state"] == reviewer["state"] == "cancelled"
        assert writer["run_id"] is None


def test_coding_and_document_workflow_delivers_verified_downloads(tmp_path):
    sid = uuid4().hex
    session = f"/api/sessions/{sid}"
    with serve(tmp_path) as client:
        created = client.post("/api/sessions", json={"id": sid, "mode": "mixed"})
        assert created.raise_for_status().json()["mode"] == "mixed"
        start = submit(client, session, "修复折扣价示例，执行测试并生成变更说明")
        run = start.raise_for_status().json()
        with client.stream("GET", session + "/turns/1/events") as response:
            updates = list(events(response.raise_for_status()))
        assert any(event["event"] == "plan" for event in updates)
        done = updates[-1]["data"]
        assert done["state"] == "succeeded" and done["run_id"] == run["run_id"]
        assert "折扣" in done["result"]
        steps = done["plan"]["steps"]
        assert [step["role"] for step in steps] == ["coding", "tests", "document"]
        assert [step["depends_on"] for step in steps] == [[], ["coding"], ["tests"]]
        assert all(step["state"] == "succeeded" for step in steps)
        assert done["verification"] == {"baseline_failed": True, "passed": 5}
        assert set(done["artifacts"]) == {"discount.patch", "CHANGELOG.md", "tests.txt"}
    with serve(tmp_path) as client:
        restored = client.get(session).raise_for_status().json()
        assert restored["mode"] == "mixed"
        assert restored["turns"][0]["artifacts"] == done["artifacts"]
        root = session + "/turns/1/artifacts/"
        patch = client.get(root + "discount.patch").raise_for_status()
        assert "-    return price_cents * discount_percent // 100" in patch.text
        assert "+    return price_cents * (100 - discount_percent) // 100" in patch.text
        assert patch.headers["Content-Disposition"] == 'attachment; filename="discount.patch"'
        assert client.get(root + "CHANGELOG.md").raise_for_status().text == done["result"]
        evidence = client.get(root + "tests.txt").raise_for_status().text
        assert (
            "FAILED" in evidence and "Ran 5 tests" in evidence and evidence.rstrip().endswith("OK")
        )
        assert client.get(root + ".env").status_code == 404


@pytest.mark.parametrize(
    "expression", ["__import__('os')", "price_cents.__class__", "(lambda: 1)()"]
)
def test_coding_fixture_rejects_expressions_with_side_effects(expression):
    from apps.web.mixed import validated_expression
    from relf_agent.errors import ValidationError

    with pytest.raises(ValidationError):
        validated_expression(expression)


def test_coding_fixture_rejects_a_patch_that_fails_verification():
    from apps.web.mixed import VerifyDiscount
    from relf_agent.errors import ValidationError

    proposal = {"expression": "price_cents * discount_percent // 100"}
    with pytest.raises(ValidationError, match="must fix the reproduced discount failure"):
        asyncio.run(VerifyDiscount().execute({"proposal": proposal}, {}, None))


def test_plan_stream_delivers_native_approval_while_the_run_is_paused():
    from apps.web.server import stream_response

    approval = {"action_id": "pending-coding", "digest": "pending-digest"}

    async def check():
        delivered = asyncio.Event()
        messages = []

        async def updates():
            yield SimpleNamespace(
                cursor=SimpleNamespace(token="cursor", after=1),
                kind="progress",
                source_kind="children_waiting",
            )
            await asyncio.Future()

        async def view():
            return {"state": "waiting_approval", "plan": {"steps": []}, "approval": approval}

        async def send(message):
            body = message.get("body", b"")
            if b"event: plan\n" in body:
                messages.append(json.loads(body.split(b"data: ", 1)[1]))
                delivered.set()

        async def receive():
            await delivered.wait()
            return {"type": "http.disconnect"}

        await asyncio.wait_for(
            stream_response(updates(), receive, send, view, prefix="", after=0, workflow=True),
            timeout=2,
        )
        assert messages == [{"steps": [], "approval": approval, "state": "waiting_approval"}]

    asyncio.run(check())


def test_native_coding_replaces_only_the_repository_paragraph_method():
    from apps.web.native import replace_method
    from relf_agent.errors import ValidationError

    original = (
        b"class ParagraphChunker:\n    def split(self, parsed):\n        return ()\n\nVALUE = 3\n"
    )
    method = b"def split(self, parsed):\n    return (parsed,)\n"
    assert replace_method(original, method) == original.replace(b"return ()", b"return (parsed,)")
    with pytest.raises(ValidationError, match="one undecorated split method"):
        replace_method(original, b"VALUE = 9\n" + method)


def test_moved_executors_keep_their_persisted_runtime_module():
    from apps.web.mixed import VerifyDiscount
    from apps.web.native import ApplyRepository, VerifyRepository
    from apps.web.repository import ApplyRepositoryChange, RunRepositoryTests

    for module, executors in (
        ("mixed", (VerifyDiscount,)),
        ("native", (ApplyRepository, VerifyRepository)),
        ("repository", (ApplyRepositoryChange, RunRepositoryTests)),
    ):
        for executor in executors:
            assert (
                executor.__module__ == executor.execute.__module__ == f"examples.web_app.{module}"
            )


@pytest.mark.parametrize("answer", ["A", "完成验证", "A\n", "第一项"])
def test_continuation_keeps_valid_answers_found_earlier_in_the_reply(answer):
    from apps.web.continuation import ContinuationStream, novel_text

    prefix = "第一项为 A\n完成验证，第二项也为 "
    assert novel_text(prefix, answer) == answer
    stream = ContinuationStream(prefix)
    assert stream.feed(answer) + stream.finish() == answer


def test_continuation_handles_partial_echo_at_end_of_stream():
    from apps.web.continuation import ContinuationStream, novel_text

    prefix = "第一项结束。第二项尚未完成"
    stream = ContinuationStream(prefix)
    assert stream.feed("第二项") == ""
    assert stream.finish() == "第二项"
    assert novel_text(prefix, "第二项") == "第二项"
    assert stream.finish() == ""


def web_cli(path, *args):
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "apps.web",
            "--data-dir",
            str(path),
            "--backup-dir",
            path.parent / "automatic",
            *args,
        ],
        env=child_environment(),
        capture_output=True,
        text=True,
        timeout=15,
    )


def test_snapshot_restores_real_history_and_rejects_live_or_damaged_copies(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    backup = tmp_path / "backup"
    target = source
    with serve(source) as client:
        session = create_session(client)
        run = submit(client, session, "保留会话").json()
        answer = finish(client, session, 1)["result"]
        busy = web_cli(source, "--backup-to", backup)
        assert busy.returncode and "busy" in busy.stderr and not backup.exists()
    assert web_cli(source, "--check-data").returncode == 0
    saved = web_cli(source, "--backup-to", backup)
    assert saved.returncode == 0, saved.stderr
    assert not (backup / "server.log").exists()
    assert web_cli(tmp_path / "wrong-path", "--restore-from", backup).returncode != 0
    source.rename(tmp_path / "original")
    restored = web_cli(target, "--restore-from", backup)
    assert restored.returncode == 0, restored.stderr
    assert web_cli(target, "--restore-from", backup).returncode != 0
    with serve(target) as client:
        turn = client.get(session).raise_for_status().json()["turns"][0]
        assert (turn["run_id"], turn["text"], turn["result"]) == (run["run_id"], "保留会话", answer)
        assert submit(client, session, "继续对话").raise_for_status().json()["seq"] == 2
        assert "保留会话" in finish(client, session, 2)["result"]
    (backup / "web.sqlite").write_bytes(b"bad")
    target.rename(tmp_path / "verified")
    broken = web_cli(target, "--restore-from", backup)
    assert broken.returncode and "checksum" in broken.stderr
    assert not target.exists()


def test_missing_stores_do_not_start_empty_over_publication_history(tmp_path):
    task = tmp_path / "repository-tasks" / ("f" * 32)
    task.mkdir(parents=True)
    (task / "publication.json").write_text('{"pr":{"number":1}}')
    result = web_cli(tmp_path, "--check-data")
    assert result.returncode and "web.sqlite" in result.stderr and "runs.sqlite" in result.stderr
    assert "publication.json" in result.stderr
    assert not (tmp_path / "web.sqlite").exists()
    with pytest.raises(pytest.fail.Exception, match="web.sqlite"):
        with serve(tmp_path):
            pytest.fail("incomplete storage accepted")
    assert not (tmp_path / "runs.sqlite").exists()


def test_corrupt_sqlite_does_not_pass_data_check(tmp_path):
    for name in ("web.sqlite", "runs.sqlite"):
        (tmp_path / name).write_bytes(b"not a database")
    result = web_cli(tmp_path, "--check-data")
    assert result.returncode and "database" in result.stderr


def test_backup_limits_files_and_preserves_publication_cache(tmp_path):
    folder = tmp_path / "source"
    folder.mkdir()
    with serve(folder) as client:
        create_session(client)
    task = folder / "repository-tasks" / ("1" * 32)
    task.mkdir(parents=True)
    (task / "publication.json").write_text('{"pr":{"number":1}}')
    (task / "request.json").write_text('{"repo":"sample"}')
    (task / ".env").write_text("untouched")
    (folder / "repository-native").mkdir()
    backup = tmp_path / "snapshot"
    assert web_cli(folder, "--backup-to", backup).returncode == 0
    target = folder
    folder.rename(tmp_path / "retained")
    assert web_cli(target, "--restore-from", backup).returncode == 0
    copied = target / task.relative_to(folder)
    assert json.loads((copied / "publication.json").read_text())["pr"]["number"] == 1
    assert not (copied / ".env").exists()
    assert (target / "history-only").exists()
    (task / "ci.json").symlink_to(task / ".env")
    assert web_cli(folder, "--backup-to", tmp_path / "unsafe").returncode != 0


def test_sidebar_tracks_background_run_and_persists_session_management(tmp_path):
    with serve(tmp_path) as client:
        session = create_session(client)
        edit = session + "/settings"
        assert client.post(edit, json={"title": "  "}).status_code == 400
        assert client.post(edit, json={"archived": 1}).status_code == 400
        assert client.post(edit, json={"title": "  数据校验  "}).json()["title"] == "数据校验"
        run = submit(client, session, "执行一次" * 200).raise_for_status().json()
        another = create_session(client)
        index = client.get("/api/sessions").json()["sessions"]
        current = next(s for s in index if s["id"] == session.split("/")[-1])
        assert current["busy"] and current["state"] in ("queued", "running")
        assert client.post(edit, json={"archived": True}).status_code == 409
        assert not client.get(another).json()["busy"]
        client.post(session + "/turns/1/cancel", json={}).raise_for_status()
        assert finish(client, session, 1)["state"] == "cancelled"
        assert client.post(edit, json={"archived": True}).json()["archived"]
        assert submit(client, session, "不可写入").status_code == 409
    with serve(tmp_path) as client:
        current = next(s for s in client.get("/api/sessions").json()["sessions"] if s["archived"])
        assert current["state"] == "cancelled" and not current["busy"]
        assert current["title"] == "数据校验"
        detail = client.get(session).json()
        assert detail["archived"] and detail["turns"][0]["run_id"] == run["run_id"]
        assert not client.post(edit, json={"archived": False}).json()["archived"]
        assert submit(client, session, "继续").json()["seq"] == 2
        assert finish(client, session, 2)["state"] == "succeeded"


def test_restored_repository_keeps_review_and_cached_ci_without_executor(tmp_path):
    from apps.web.server import create_app

    app = create_app(tmp_path)
    command = "web-turn:test"
    directory = tmp_path / "repository-tasks" / app.repository_task_id(command)
    directory.mkdir(parents=True)
    (directory / "request.json").write_text('{"repo":"demo","test_command":"pytest"}')
    pr = {"url": "https://github.com/example/project/pull/1", "number": 1, "draft": True}
    saved = {"target": {"repository": "example/project"}, "state": "published", "pr": pr}
    (directory / "publication.json").write_text(json.dumps(saved))
    (directory / "ci.json").write_text(json.dumps({"checked_at": 1, "checks": [], "pr": pr}))
    turn = app.repository_turn(command, "repository")
    assert turn["publication_status"]["pr"] == pr
    assert turn["repository_input"]["test_command"] == "pytest"
    checks = asyncio.run(app.pull_request_checks(command, None))
    assert checks["stale"] and checks["pr"] == pr
    (directory / "request.json").unlink()
    assert app.repository_turn(command, "repository")["publication_status"]["pr"] == pr


@pytest.mark.parametrize("exit_code", [0, 1])
def test_verified_record_survives_restart_but_never_authorizes_another_run(tmp_path, exit_code):
    import hashlib

    bundle = tmp_path / "bundle"
    bundle.mkdir()
    sid = uuid4().hex
    pr = {"url": "https://github.com/example/project/pull/7", "number": 7, "draft": True}
    patch = b"diff --git a/sample.py b/sample.py\n"
    record = {
        "session_id": sid,
        "run_id": uuid4().hex,
        "state": "succeeded",
        "worktree": "/example",
        "verification": {"test_exit": exit_code, "test_command": "pytest"},
        "publication_status": {"pr": pr, "state": "published"},
    }
    journal = {
        "title": "Repair sample",
        "commit": "a" * 40,
        "state": "published",
        "target": {"repository": "example/project"},
        "pr": pr,
        "body": ("> **测试未通过**（退出码 1）。已确认以草稿形式发布。\n\n" if exit_code else "")
        + "## Report",
        "test_exit": exit_code,
        "patch_sha256": hashlib.sha256(patch).hexdigest(),
    }
    for name, value in (
        ("run", record),
        ("publication", journal),
        ("ci", {"pr": {**pr, "sha": "a" * 40}, "checked_at": 1, "checks": []}),
    ):
        (bundle / f"{name}.json").write_text(json.dumps(value))
    (bundle / "changes.patch").write_bytes(b"wrong")
    (bundle / "tests.txt").write_text(f"$ pytest\nTest log\nExit status: {exit_code}\n")
    (bundle / "CHANGELOG.md").write_text("## Report")
    invalid = web_cli(tmp_path, "--import-record", bundle)
    assert invalid.returncode and "patch" in invalid.stderr
    (bundle / "changes.patch").write_bytes(patch)
    result = web_cli(tmp_path, "--import-record", bundle)
    assert result.returncode == 0, result.stderr
    assert web_cli(tmp_path, "--import-record", bundle).returncode == 0
    workspace_key = hashlib.sha256(str(tmp_path.resolve()).encode()).hexdigest()[:16]
    snapshots = tmp_path.parent / "automatic" / workspace_key
    assert len(list(snapshots.glob("*-shutdown/manifest.json"))) == 1
    assert len(list(snapshots.glob("*-startup/manifest.json"))) == 1
    cache = tmp_path / f"checks-{sid}.json"
    cache.write_text(json.dumps({"pr": {**pr, "sha": "a" * 40}, "checked_at": 2, "checks": []}))
    target = tmp_path.parent / f"copy-{sid}"
    assert web_cli(tmp_path, "--backup-to", target).returncode == 0
    assert (target / cache.name).read_bytes() == cache.read_bytes()
    with serve(tmp_path) as client:
        path = "/api/sessions/" + sid
        assert len(client.get("/api/sessions").json()["sessions"]) == 1
        data = client.get(path).raise_for_status().json()
        assert data["recovered"] and data["read_only"]
        assert data["turns"][0]["run_id"] == record["run_id"]
        assert client.get(path + "/turns/1/artifacts/changes.patch").content == patch
        cached = client.get(path + "/turns/1/checks").json()
        assert cached["stale"] and cached["checked_at"] == 2
        assert client.post("/api/sessions", json={"id": sid}).status_code == 409
        assert submit(client, path, "no").status_code == 409
        assert client.post(path + "/turns/1/publication", json={}).status_code == 409
        assert client.get(path + "/turns/1/artifacts/run.json").status_code == 404


def test_plain_chat_rejects_repository_continuation(tmp_path):
    with serve(tmp_path) as client:
        session = create_session(client)
        assert (
            client.post(
                session + "/turns", json={"id": uuid4().hex, "text": "change", "previous_seq": 1}
            ).status_code
            == 400
        )


def test_history_without_an_executor_rejects_run_commands(tmp_path):
    with serve(tmp_path) as client:
        session = create_session(client)
    # A stored native session can be viewed when that executor is not registered.
    with closing(sqlite3.connect(tmp_path / "web.sqlite")) as db, db:
        db.execute("UPDATE sessions SET mode='native'")
    with serve(tmp_path) as client:
        assert client.get(session).raise_for_status().json()["read_only"]
        response = submit(client, session, "must stay read only")
        assert response.status_code == 409 and response.json()["error"] == "read_only"
        assert not client.get(session).raise_for_status().json()["turns"]


def test_changed_executor_binding_is_a_json_conflict(tmp_path, monkeypatch):
    from apps.web.server import create_app
    from relf_agent.errors import SessionBindingMismatch

    async def changed(*args):
        raise SessionBindingMismatch(None)

    async def request():
        app = create_app(tmp_path)
        monkeypatch.setattr(app, "route", changed)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://127.0.0.1:8765"
        ) as client:
            response = await client.post("/api/sessions")
            assert response.status_code == 409
            assert response.json() == {"error": "session_binding_mismatch"}

    asyncio.run(request())
