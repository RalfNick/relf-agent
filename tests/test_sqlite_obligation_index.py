"""Historical Runs must not crowd out, or conceal, outstanding obligations."""

import sqlite3
from contextlib import closing
from dataclasses import asdict

import pytest

from relf_agent import AgentSpec, LocalEngine, Scope, SQLiteStore, ToolRegistry
from relf_agent.types import canonical

from .helpers import ScriptedProvider


def record(run_id, *, state="succeeded", actions=None, **extras):
    return {
        "id": run_id,
        "revision": 0,
        "state": state,
        "scope": asdict(Scope()),
        "manifest": {"session_backend": "memory"},
        "session_id": "chat",
        "actions": actions or [],
        **extras,
    }


def action(status, **extras):
    return {
        "id": "original",
        "kind": "tool",
        "tool": "save",
        "arguments": {"value": 1},
        "status": status,
        **extras,
    }


def test_settled_history_is_not_materialized_on_submit_effect_check_or_close(tmp_path):
    store = SQLiteStore(tmp_path / "history.sqlite")
    with LocalEngine(
        store, providers={"default": ScriptedProvider([])}, tools=ToolRegistry()
    ) as engine:
        with store.transaction():
            for i in range(100):
                store.insert_run(record(f"history-{i}", actions=[action("completed")]))
        history = []

        def observe(cursor, row):
            if any(isinstance(v, str) and '"id":"history-' in v for v in row):
                history.append(row)
            return sqlite3.Row(cursor, row)

        store.conn.row_factory = observe
        engine.submit(AgentSpec("a", "Answer"), "task", command_id="new")
        assert store.session_owner(Scope(), "chat") is None
        assert store.unresolved_effect(Scope(), "save", {"value": 1}, "next") is None
        assert store.create_session_admission().remote_owner(Scope(), "chat") is None
    assert len(history) == 0


@pytest.mark.parametrize("state", ["failed", "succeeded", "cancelled"])
@pytest.mark.parametrize("field", ["workflow", "orchestration"])
def test_terminal_run_holds_session_until_quiescent(tmp_path, field, state):
    with SQLiteStore(tmp_path / "history.sqlite") as store:
        run = record("holder", state=state, **{field: {"quiescent": False}})
        store.insert_run(run)
        assert store.session_owner(Scope(), "chat") == "holder"
        resource = {"session_id": "chat", "backend_id": "threaded:memory"}
        assert store.session_resource_owner(Scope(), resource) == "holder"
        run[field]["quiescent"] = True
        store.save_run(run)
        assert store.session_resource_owner(Scope(), resource) is None


@pytest.mark.parametrize(
    ("tool", "busy", "blocked", "pending"),
    [
        (action("executing"), True, True, False),
        (action("outcome_unknown"), True, True, False),
        (action("receipt_received"), True, False, False),
        (action("waiting_input", mcp_form_pending_id="p"), False, True, False),
        (action("ready", mcp_form_pending_id="p"), False, True, False),
        (action("completed", delegated_execution={"pending_stop": True}), True, True, True),
        (action("failed", delegated_execution={"pending_stop": False}), True, True, True),
        (
            action(
                "failed",
                delegated_execution={
                    "pending_stop": False,
                    "fenced": True,
                    "effect_case": "unknown",
                },
            ),
            False,
            True,
            False,
        ),
    ],
)
def test_original_obligation_survives_upgrade_rollback_and_restart(
    tmp_path, tool, busy, blocked, pending
):
    path = tmp_path / "legacy.sqlite"
    run = record("original", state="cancelled", actions=[tool])
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("INSERT INTO metadata VALUES ('schema_version','1')")
        conn.execute(
            "CREATE TABLE runs(id TEXT PRIMARY KEY, revision INTEGER NOT NULL, data TEXT NOT NULL)"
        )
        conn.execute("INSERT INTO runs VALUES ('original',0,?)", (canonical(run),))

    def check(store):
        owner = store.create_session_admission().remote_owner(Scope(), "chat")
        assert owner == ("original" if busy else None)
        effect = store.unresolved_effect(Scope(), "save", {"value": 1}, "next")
        assert effect == ({"run_id": "original", "action_id": "original"} if blocked else None)
        assert (
            store.unresolved_effect(Scope("other", "owner"), "save", {"value": 1}, "next") is None
        )
        assert store.delegated_pending(Scope()) == (("original",) if pending else ())

    with SQLiteStore(path, readonly=True) as reader:
        check(reader)
    with SQLiteStore(path) as store:
        check(store)
        with pytest.raises(RuntimeError), store.transaction():
            working = store.run("original")
            working["actions"] = [action("completed")]
            store.save_run(working)
            assert store.unresolved_effect(Scope(), "save", {"value": 1}, "next") is None
            raise RuntimeError("rollback")
        check(store)
    with SQLiteStore(path) as store:
        check(store)
        # A legacy writer changes only the original Run JSON.
        with closing(sqlite3.connect(path)) as other, other:
            other.execute("UPDATE runs SET data=?", (canonical(record("original")),))
        assert store.unresolved_effect(Scope(), "save", {"value": 1}, "next") is None
        with closing(sqlite3.connect(path)) as other, other:
            other.execute("UPDATE runs SET data=?", (canonical(run),))
        check(store)


def test_store_initialization_does_not_call_subclass_transaction_before_ready(tmp_path):
    class ExtendedStore(SQLiteStore):
        def __init__(self, path):
            super().__init__(path)
            self.ready = True

        def transaction(self):
            assert self.ready
            return super().transaction()

    with ExtendedStore(tmp_path / "history.sqlite") as store, store.transaction():
        store.insert_run(record("first"))


def test_incomplete_index_uses_original_runs_until_rebuilt(tmp_path):
    path = tmp_path / "old.sqlite"
    with SQLiteStore(path) as store:
        store.insert_run(record("first"))
        store.conn.execute("DROP TRIGGER run_obligations_v1_update")
        store.save_run(record("first", state="running"))

    with SQLiteStore(path, readonly=True) as reader:
        assert reader.session_owner(Scope(), "chat") == "first"
    with SQLiteStore(path) as store:
        assert store.session_owner(Scope(), "chat") == "first"
        store.insert_run(record("second", state="running"))
        assert store.session_owner(Scope(), "chat") == "first"
        store.conn.execute("DELETE FROM runs WHERE id='first'")
        assert store.session_owner(Scope(), "chat") == "second"
        store.save_run(record("second"))
        assert store.session_owner(Scope(), "chat") is None
        assert not store.conn.execute("SELECT 1 FROM run_obligations_v1").fetchall()
