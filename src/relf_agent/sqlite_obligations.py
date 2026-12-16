"""Derived candidate IDs only. The original Run decides ownership and effects."""

# Include the union of Session, tool-effect and physical-stop blockers. Keep
# nonterminal Runs unconditionally, so ordinary progress needs no action scan.
# SQL triggers also cover older writers which know only the runs table.
_CANDIDATE = """
CASE WHEN json_extract({data}, '$.state') IN ('succeeded','failed','cancelled')
THEN json_type({data}, '$.workflow.quiescent') = 'false'
  OR json_type({data}, '$.orchestration.quiescent') = 'false'
  OR EXISTS (
      SELECT 1 FROM json_each({data}, '$.actions') AS a
      WHERE json_extract(a.value, '$.status') IN ('executing','outcome_unknown','receipt_received')
         OR (json_type(a.value, '$.mcp_form_pending_id') IS NOT NULL
             AND json_extract(a.value, '$.status') IN ('waiting_input','ready'))
         OR (json_type(a.value, '$.delegated_execution') IS NOT NULL AND (
                 json_type(a.value, '$.delegated_execution.pending_stop') IS NOT 'false'
              OR json_type(a.value, '$.delegated_execution.fenced') IS NOT 'true'
              OR json_extract(a.value, '$.delegated_execution.effect_case') = 'unknown'
         ))
  )
ELSE 1 END
"""

_TABLE = "run_obligations_v1"
_EVENTS = ("insert", "update", "delete")


def available(conn):
    return (
        conn.execute(
            "SELECT count(*) FROM sqlite_master WHERE "
            "(type='table' AND name=?) OR (type='trigger' AND tbl_name='runs' AND name IN (?,?,?))",
            (_TABLE, *(f"{_TABLE}_{event}" for event in _EVENTS)),
        ).fetchone()[0]
        == 4
    )


def prepare(conn):
    """Install and backfill atomically on the first writable open."""
    if available(conn):
        return
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        if available(conn):
            return
        conn.execute(f"CREATE TABLE IF NOT EXISTS {_TABLE} (run_id TEXT PRIMARY KEY)")
        for event in _EVENTS:
            statements = []
            if event != "insert":
                statements.append(f"DELETE FROM {_TABLE} WHERE run_id = OLD.id;")
            if event != "delete":
                statements.append(
                    f"INSERT OR REPLACE INTO {_TABLE} SELECT NEW.id "
                    f"WHERE {_CANDIDATE.format(data='NEW.data')};"
                )
            conn.execute(
                f"CREATE TRIGGER IF NOT EXISTS {_TABLE}_{event} AFTER {event} ON runs "
                f"BEGIN {' '.join(statements)} END"
            )
        conn.execute(f"DELETE FROM {_TABLE}")
        conn.execute(
            f"INSERT INTO {_TABLE} SELECT id FROM runs WHERE {_CANDIDATE.format(data='data')}"
        )


def candidates(conn):
    # Keep the small set on the outside of the join. Use the original Run
    # order when several obligations can block the same operation.
    return conn.execute(
        f"SELECT r.data FROM {_TABLE} AS c CROSS JOIN runs AS r "
        "WHERE r.id=c.run_id ORDER BY r.rowid"
    )
