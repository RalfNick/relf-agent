"""Independent SQLite fixture for ToolSource contract checks."""

import json
import sqlite3

from .tool_source_adapter_contract import ToolSourceContractSession
from .tool_sources import ToolDescriptor, ToolPolicy


class _LedgerSource:
    def __init__(self, path, *, lose_result):
        self.identity = {"kind": "tool-probe-sqlite", "version": "1", "writes": lose_result}
        self.lose_result = lose_result
        self.connection = sqlite3.connect(path)
        try:
            self.connection.executescript("""
                CREATE TABLE calls (kind TEXT NOT NULL, effect_key TEXT NOT NULL);
                CREATE TABLE effects (effect_key TEXT PRIMARY KEY, result TEXT NOT NULL);
            """)
        except BaseException:
            self.connection.close()
            raise

    async def list_tools(self):
        return (
            ToolDescriptor(
                "inventory",
                "Process a fixture inventory command",
                {
                    "type": "object",
                    "properties": {
                        "quantity": {"type": "integer"},
                        "request_key": {"type": "string"},
                    },
                    "required": ["quantity", "request_key"],
                    "additionalProperties": False,
                },
            ),
        )

    async def call_tool(self, descriptor, arguments, context):
        key = arguments["request_key"]
        result = {"quantity": arguments["quantity"]}
        with self.connection:
            self.connection.execute("INSERT INTO calls VALUES ('tool', ?)", (key,))
            if self.lose_result:
                self.connection.execute(
                    "INSERT INTO effects VALUES (?, ?)", (key, json.dumps(result))
                )
        if self.lose_result:
            raise OSError("Fixture lost the response after commit")
        return result

    async def reconcile(self, arguments, context):
        with self.connection:
            self.connection.execute(
                "INSERT INTO calls VALUES ('reconcile', ?)", (context.effect_key,)
            )
            row = self.connection.execute(
                "SELECT result FROM effects WHERE effect_key=?", (context.effect_key,)
            ).fetchone()
        return None if row is None else json.loads(row[0])

    async def audit(self):
        counts = dict(self.connection.execute("SELECT kind, COUNT(*) FROM calls GROUP BY kind"))
        (effect_count,) = self.connection.execute("SELECT COUNT(*) FROM effects").fetchone()
        observed = self.connection.execute(
            "SELECT effect_key FROM calls ORDER BY rowid DESC LIMIT 1"
        ).fetchone()
        return {
            "tool_calls": counts.get("tool", 0),
            "effect_count": effect_count,
            "reconcile_calls": counts.get("reconcile", 0),
            "last_effect_key": observed[0] if observed else None,
        }

    async def aclose(self):
        self.connection.close()


class _OfflineToolSourceFixture:
    async def prepare(self, case_id, workspace):
        write = case_id == "T04"
        source = _LedgerSource(workspace / "tool-ledger.sqlite", lose_result=write)
        try:
            return ToolSourceContractSession(
                source=source,
                tool_name="inventory",
                policy=ToolPolicy(
                    "1",
                    effect="queryable_write" if write else "read_only",
                    effect_key_argument="request_key",
                    reconciler=source.reconcile if write else None,
                ),
                arguments={"quantity": 2},
                expected_result={"quantity": 2},
                invalid_arguments={"quantity": "two"},
                audit=source.audit,
                aclose=source.aclose,
            )
        except BaseException:
            await source.aclose()
            raise


def offline_tool_source_fixture():
    """Select the offline reference without opening any database."""
    return _OfflineToolSourceFixture()
