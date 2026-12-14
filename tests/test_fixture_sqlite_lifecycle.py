import asyncio
import io
import json
import runpy
import sqlite3
import sys

import pytest

from relf_agent.demo import DemoService
from relf_agent.starter import create_starter


@pytest.fixture
def connections(monkeypatch):
    opened = []
    connect = sqlite3.connect

    class TrackedConnection(sqlite3.Connection):
        closed = False

        def close(self):
            super().close()
            self.closed = True

    def track(*args, **kwargs):
        # Failed tests still close connections opened by worker-thread fixtures.
        kwargs.setdefault("check_same_thread", False)
        connection = connect(*args, factory=TrackedConnection, **kwargs)
        opened.append(connection)
        return connection

    monkeypatch.setattr(sqlite3, "connect", track)
    try:
        yield opened
    finally:
        for connection in opened:
            if not connection.closed:
                connection.close()


@pytest.mark.parametrize("starter", [False, True], ids=["demo", "generated-oncall"])
def test_oncall_closes_business_connections_including_rollback(tmp_path, connections, starter):
    service_class = DemoService
    if starter:
        app = tmp_path / "app"
        create_starter(app)
        service_class = runpy.run_path(str(app / "agent_app" / "runtime.py"))["ChangeService"]
    service = service_class(tmp_path / "business.sqlite")
    with pytest.raises(KeyError):
        service.apply({}, "bad-effect")
    assert service.lookup("bad-effect") is None
    receipt = service.apply({"ticket": "TEST-1"}, "effect")
    assert service.apply({"ticket": "TEST-1"}, "effect") == receipt
    assert service.verify("TEST-1")["change_id"] == "effect"
    assert len(connections) == 6 and all(connection.closed for connection in connections)


def test_generated_cli_tool_closes_reads_and_writes(tmp_path, monkeypatch, connections, capsys):
    app = tmp_path / "app"
    create_starter(app, template="cli")
    script = str(app / "business_tool.py")
    database = str(tmp_path / "business.sqlite")
    args = {"value": 5, "effect_key": "effect"}
    monkeypatch.setattr(sys, "argv", [script, database])
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(args)))
    runpy.run_path(script)
    assert json.loads(capsys.readouterr().out) == args
    monkeypatch.setattr(sys, "argv", [script, database, "read"])
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"value": 5})))
    with pytest.raises(SystemExit) as stopped:
        runpy.run_path(script)
    assert stopped.value.code == 0
    assert json.loads(capsys.readouterr().out) == {"value": 5, "applied_count": 1}
    assert len(connections) == 2 and all(connection.closed for connection in connections)


def test_generated_mcp_peer_closes_each_call(tmp_path, monkeypatch, connections, capsys):
    app = tmp_path / "app"
    create_starter(app, template="mcp")
    script = str(app / "mcp_server.py")
    args = {"value": 5, "effect_key": "effect"}
    call = {"method": "tools/call", "params": {"name": "apply_change", "arguments": args}}
    requests = [{"method": "notifications/initialized"}, {**call, "id": 1}, {**call, "id": 2}]
    monkeypatch.setattr(sys, "argv", [script, str(tmp_path / "business.sqlite")])
    monkeypatch.setattr(sys, "stdin", io.StringIO("\n".join(map(json.dumps, requests))))
    runpy.run_path(script)
    replies = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [reply["result"]["structuredContent"] for reply in replies] == [args, args]
    assert len(connections) == 2 and all(connection.closed for connection in connections)


def test_business_evaluator_closes_ledger_and_runtime_connections(connections):
    from relf_agent.business_evaluation import evaluate_business
    from relf_agent.business_evaluation_cli import _OfflineBusinessProvider
    from relf_agent.planning_evaluation import EvaluationLimits

    report = asyncio.run(
        evaluate_business(
            _OfflineBusinessProvider(), limits=EvaluationLimits(max_cases=1), offline=True
        )
    )
    assert report["passed"] == report["total"] == 1
    assert connections and all(connection.closed for connection in connections)
