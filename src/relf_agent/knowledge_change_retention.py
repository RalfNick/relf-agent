"""Explicit, bounded retention of acknowledged knowledge change records."""

from dataclasses import dataclass

from .errors import ValidationError
from .knowledge_changes import (
    _page_selection,
    _partition_sql,
    feed_floor_sql,
    feed_partition_lock,
    memory_floor,
)


@dataclass(frozen=True)
class KnowledgeChangeCompaction:
    """Number of removed records and the oldest usable exclusive cursor."""

    removed: int
    retained_after: int


def memory_compact(store, scope, namespace, through, limit):
    prefix = _page_selection(scope, namespace, through, limit)
    with store._lock:
        feed = store._changes.get(prefix, [])
        acknowledged = min(
            (
                position
                for key, (_, position) in store._index_checkpoints.items()
                if key[:3] == prefix
                and key not in store._index_bootstrap_aborts
                and key not in store._index_retirements
            ),
            default=0,
        )
        floor = memory_floor(feed)
        # Retain the last record as the monotone sequence anchor.
        removed = max(0, min(through, acknowledged, floor + len(feed) - 1) - floor)
        removed = min(removed, limit)
        del feed[:removed]
        return KnowledgeChangeCompaction(removed, floor + removed)


def _retention_bounds_sql(changes, checkpoints, marker, *, exclusions):
    where = _partition_sql(marker)
    checkpoint_where = where
    for table in exclusions:
        checkpoint_where += (
            f" AND NOT EXISTS (SELECT 1 FROM {table} a WHERE "
            "a.workspace=c.workspace AND a.principal=c.principal "
            "AND a.namespace=c.namespace AND a.consumer=c.consumer)"
        )
    return (
        f"SELECT (SELECT MIN(sequence) FROM {checkpoints} c WHERE {checkpoint_where}), "
        f"(SELECT MAX(sequence) FROM {changes} WHERE {where})"
    )


def _delete_sql(table, marker):
    where = _partition_sql(marker)
    return (
        f"DELETE FROM {table} WHERE {where} AND sequence IN "
        f"(SELECT sequence FROM {table} WHERE {where} "
        f"AND sequence<={marker} ORDER BY sequence LIMIT {marker})"
    )


def sqlite_compact(store, scope, namespace, through, limit):
    prefix = _page_selection(scope, namespace, through, limit)
    conn = store.store.conn
    if conn.in_transaction:
        raise ValidationError("Knowledge change retention must own its transaction boundary")
    changes, checkpoints = "knowledge_changes", "knowledge_index_checkpoints"
    with store.store.transaction():
        acknowledged, head = conn.execute(
            _retention_bounds_sql(
                changes,
                checkpoints,
                "?",
                exclusions=("knowledge_index_bootstrap_aborts", "knowledge_index_retirements"),
            ),
            (*prefix, *prefix),
        ).fetchone()
        removed = 0
        if acknowledged is not None and head is not None:
            removed = conn.execute(
                _delete_sql(changes, "?"),
                (*prefix, *prefix, min(through, acknowledged, head - 1), limit),
            ).rowcount
        (floor,) = conn.execute(feed_floor_sql(changes, "?"), prefix).fetchone()
    return KnowledgeChangeCompaction(removed, floor)


async def postgres_compact(store, scope, namespace, through, limit):
    prefix = _page_selection(scope, namespace, through, limit)
    changes, checkpoints = "ralf_knowledge_changes", "ralf_knowledge_index_checkpoints"
    async with store._transaction(feed_partition_lock(prefix)):
        exclusions = ("ralf_knowledge_index_bootstrap_aborts", "ralf_knowledge_index_retirements")
        if not store._bootstrap_schema_ready:
            available = await store._execute(
                "SELECT to_regclass(%s) IS NOT NULL, to_regclass(%s) IS NOT NULL",
                exclusions,
                fetch="one",
            )
            exclusions = tuple(
                table for table, found in zip(exclusions, available, strict=True) if found
            )
        acknowledged, head = await store._execute(
            _retention_bounds_sql(changes, checkpoints, "%s", exclusions=exclusions),
            (*prefix, *prefix),
            fetch="one",
        )
        removed = 0
        if acknowledged is not None and head is not None:
            rows = await store._execute(
                _delete_sql(changes, "%s") + " RETURNING sequence",
                (*prefix, *prefix, min(through, acknowledged, head - 1), limit),
                fetch="all",
            )
            removed = len(rows)
        (floor,) = await store._execute(feed_floor_sql(changes, "%s"), prefix, fetch="one")
    return KnowledgeChangeCompaction(removed, floor)
