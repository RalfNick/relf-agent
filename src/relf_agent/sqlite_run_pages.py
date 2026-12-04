"""Keyset reads of root Runs owned by the original SQLite authority."""

import json

from .errors import AuthorizationDenied
from .run_listing import STATUS_TIMESTAMP_KEY, RootRunPage
from .run_timing import TIMING_KEY
from .types import RunSnapshot, canonical

_WORKSPACE = "json_extract(data,'$.scope.workspace')"
_PRINCIPAL = "json_extract(data,'$.scope.principal')"
_ROOT = "json_type(data,'$.parent_id') IS NULL"
_STATE = "json_extract(data,'$.state')"
_SESSION_KEY = "json_extract(data,'$.session_turn.session.key')"
_STAMP = (
    f"COALESCE(json_extract(data,'$.{STATUS_TIMESTAMP_KEY}'),"
    f"json_extract(data,'$.{TIMING_KEY}.terminal_at_ns'),"
    f"json_extract(data,'$.{TIMING_KEY}.accepted_at_ns'),0)"
)


def prepare(conn):
    conn.execute(
        f"CREATE INDEX IF NOT EXISTS root_run_scope_order ON runs "
        f"({_WORKSPACE},{_PRINCIPAL},{_STAMP} DESC,id DESC) WHERE {_ROOT}"
    )
    conn.execute(
        f"CREATE INDEX IF NOT EXISTS root_run_session_order ON runs "
        f"({_WORKSPACE},{_PRINCIPAL},{_SESSION_KEY},{_STAMP} DESC,id DESC) "
        f"WHERE {_ROOT} AND {_SESSION_KEY} IS NOT NULL"
    )


def page(conn, scope, query):
    if query.states == ():
        return RootRunPage(scope, (), 0)
    conditions = [_ROOT, f"{_WORKSPACE}=?", f"{_PRINCIPAL}=?"]
    args = [scope.workspace, scope.principal]
    if query.states is not None:
        conditions.append(f"{_STATE} IN ({','.join('?' * len(query.states))})")
        args.extend(query.states)
    if query.run_id is not None:
        conditions.append("id=?")
        args.append(query.run_id)
    if query.session_ref is not None:
        key = query.session_ref.key
        if (key.workspace, key.principal) != (scope.workspace, scope.principal):
            raise AuthorizationDenied("Session page belongs to another trusted Scope")
        conditions.append(f"{_SESSION_KEY}=?")
        args.append(canonical(key.to_dict()))
    if query.timestamp_after_ns is not None:
        conditions.extend((f"{_STAMP}>=?", f"{_STAMP}>0"))
        args.append(query.timestamp_after_ns)

    where = " AND ".join(conditions)
    boundary = ""
    keys = ()
    if query.before is not None:
        # The first predicate gives SQLite an index range even for a JSON expression.
        boundary = f" AND {_STAMP}<=? AND ({_STAMP},id)<(?,?)"
        keys = (query.before[0], *query.before)
    payload = "data" if query.include_result else "json_set(data,'$.result',NULL)"
    rows = conn.execute(
        f"""WITH items AS (
                SELECT id,{_STAMP} AS stamp,{payload} AS payload
                FROM runs WHERE {where}{boundary}
                ORDER BY {_STAMP} DESC,id DESC LIMIT ?
            ), totals AS (SELECT count(*) AS total FROM runs WHERE {where})
            SELECT stamp,payload,total FROM totals LEFT JOIN items ON 1=1
            ORDER BY stamp DESC,id DESC""",
        (*args, *keys, query.limit, *args),
    ).fetchall()
    entries = tuple(
        (row[0], RunSnapshot.from_record(json.loads(row[1]))) for row in rows if row[1] is not None
    )
    return RootRunPage(scope, entries, rows[0][2])
