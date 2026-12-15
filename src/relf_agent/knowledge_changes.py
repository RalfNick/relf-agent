"""Ordered knowledge mutations committed with their original command receipts."""

from dataclasses import dataclass
from typing import Literal

from .errors import KnowledgeCursorExpired, ValidationError
from .retrieval import _integer, _scope, _text


@dataclass(frozen=True)
class KnowledgeChange:
    sequence: int
    kind: Literal["ingest", "delete"]
    command_id: str
    document_id: str
    document_version: int

    def __post_init__(self):
        _integer(self.sequence, "Knowledge change sequence", minimum=1)
        if self.kind not in ("ingest", "delete"):
            raise ValidationError("Unsupported knowledge change")
        _text(self.command_id, "Knowledge command ID")
        _text(self.document_id, "Document identity")
        _integer(self.document_version, "Knowledge document version", minimum=1)


@dataclass(frozen=True)
class KnowledgeIndexProgress:
    next_sequence: int
    published: int
    already_indexed: int
    superseded: int
    purged: int


def _page_selection(scope, namespace, after, limit):
    prefix = _scope(scope, namespace)
    _integer(after, "Knowledge change cursor")
    _integer(limit, "Knowledge change page size", minimum=1)
    if after >= 2**63 or limit > 128:
        raise ValidationError("Knowledge change cursor or page size exceeds its limit")
    return prefix


def require_retained(after, retained_after):
    if after < retained_after:
        raise KnowledgeCursorExpired(retained_after)


def memory_floor(feed):
    return feed[0].sequence - 1 if feed else 0


def memory_append(store, prefix, kind, command_id, document_id, version):
    feed = store._changes.setdefault(prefix, [])
    next_sequence = feed[-1].sequence + 1 if feed else 1
    feed.append(KnowledgeChange(next_sequence, kind, command_id, document_id, version))


def memory_changes(store, scope, namespace, after, limit):
    prefix = _page_selection(scope, namespace, after, limit)
    with store._lock:
        feed = store._changes.get(prefix, ())
        floor = memory_floor(feed)
        require_retained(after, floor)
        start = after - floor
        return tuple(feed[start : start + limit])


def _partition_sql(marker):
    return f"workspace={marker} AND principal={marker} AND namespace={marker}"


def feed_floor_sql(table, marker):
    return (
        f"SELECT COALESCE(MIN(sequence)-1,0) AS floor FROM {table} WHERE {_partition_sql(marker)}"
    )


def _page_sql(table, marker):
    where = _partition_sql(marker)
    # The floor and the page share a statement snapshot, even if another
    # connection compacts the feed. The LEFT JOIN reports an empty page's floor.
    return (
        "SELECT bounds.floor,page.* FROM ("
        + feed_floor_sql(table, marker)
        + ") AS bounds LEFT JOIN ("
        f"SELECT sequence,kind,command_id,document_id,document_version FROM {table} "
        f"WHERE {where} AND sequence>{marker} ORDER BY sequence LIMIT {marker}"
        ") AS page ON TRUE ORDER BY page.sequence"
    )


def _page(rows, after):
    require_retained(after, rows[0][0])
    return tuple(KnowledgeChange(*row[1:]) for row in rows if row[1] is not None)


def sqlite_append(conn, prefix, kind, command_id, document_id, version):
    conn.execute(
        "INSERT INTO knowledge_changes VALUES (?,?,?,"
        "(SELECT COALESCE(MAX(sequence),0)+1 FROM knowledge_changes "
        "WHERE workspace=? AND principal=? AND namespace=?),?,?,?,?)",
        (*prefix, *prefix, kind, command_id, document_id, version),
    )


def sqlite_changes(store, scope, namespace, after, limit):
    prefix = _page_selection(scope, namespace, after, limit)
    store.store._assert_file_identity()
    return _page(
        store.store.conn.execute(
            _page_sql("knowledge_changes", "?"), (*prefix, *prefix, after, limit)
        ).fetchall(),
        after,
    )


def feed_partition_lock(prefix):
    return ("knowledge-changes", *prefix)


async def lock_postgres_feed(store, prefix):
    from .postgres import _advisory_key

    await store._execute(
        "SELECT pg_advisory_xact_lock(%s)", (_advisory_key(feed_partition_lock(prefix)),)
    )


async def postgres_append(store, prefix, kind, command_id, document_id, version):
    # Keep cross-document publication ordered by commit.
    await lock_postgres_feed(store, prefix)
    await store._execute(
        "INSERT INTO ralf_knowledge_changes VALUES (%s,%s,%s,"
        "(SELECT COALESCE(MAX(sequence),0)+1 FROM ralf_knowledge_changes "
        "WHERE workspace=%s AND principal=%s AND namespace=%s),%s,%s,%s,%s)",
        (*prefix, *prefix, kind, command_id, document_id, version),
    )


async def postgres_changes(store, scope, namespace, after, limit):
    prefix = _page_selection(scope, namespace, after, limit)
    async with store._transaction():
        rows = await store._execute(
            _page_sql("ralf_knowledge_changes", "%s"),
            (*prefix, *prefix, after, limit),
            fetch="all",
        )
    return _page(rows, after)
