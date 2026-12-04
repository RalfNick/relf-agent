"""Short, scoped transactions for durable knowledge index positions."""

import math
from time import monotonic, time

from .errors import (
    CoordinatorBusy,
    DefinitionMismatch,
    IdempotencyConflict,
    KnowledgeIndexRetired,
    ValidationError,
)
from .knowledge_changes import (
    _page_selection,
    _partition_sql,
    feed_floor_sql,
    lock_postgres_feed,
    memory_floor,
    require_retained,
)
from .retrieval import _scope, _text
from .types import digest


def _key(scope, namespace, consumer, binding, advance):
    prefix = _scope(scope, namespace)
    _text(consumer, "Knowledge index consumer")
    try:
        size = len(consumer.encode("utf-8"))
    except UnicodeError as exc:
        raise ValidationError("Knowledge index consumer requires UTF-8") from exc
    if size > 256 or "\x00" in consumer:
        raise ValidationError("Knowledge index consumer exceeds its name boundary")
    if (
        type(binding) is not str
        or len(binding) != 64
        or any(char not in "0123456789abcdef" for char in binding)
    ):
        raise ValidationError("Knowledge index binding requires a SHA-256 digest")
    if advance is not None:
        if type(advance) is not tuple or len(advance) != 2:
            raise ValidationError("Knowledge index advance requires two cursor positions")
        previous, proposed = advance
        _page_selection(scope, namespace, previous, 1)
        _page_selection(scope, namespace, proposed, 1)
        if proposed <= previous:
            raise ValidationError("Knowledge index checkpoint must move forward")
    return (*prefix, consumer)


def _advance(row, binding, advance):
    if row is None:
        raise ValidationError("Knowledge index checkpoint has no original binding")
    pinned, current = row
    if pinned != binding:
        raise DefinitionMismatch("Knowledge index consumer uses a different index configuration")
    if advance is None:
        return current, current
    previous, proposed = advance
    if current == proposed:
        return current, current
    if current != previous:
        raise IdempotencyConflict("Knowledge index checkpoint moved")
    return current, proposed


def _require_committed(found):
    if not found:
        raise ValidationError("Knowledge index position must identify a committed change")


def _update_memory_position(store, key, binding, proposed):
    feed = store._changes.get(key[:3], ())
    _require_committed(bool(feed) and feed[0].sequence <= proposed <= feed[-1].sequence)
    store._index_checkpoints[key] = (binding, proposed)


def _update_sqlite_position(conn, key, proposed):
    row = conn.execute(
        "SELECT 1 FROM knowledge_changes WHERE workspace=? AND principal=? "
        "AND namespace=? AND sequence=?",
        (*key[:3], proposed),
    ).fetchone()
    _require_committed(row is not None)
    conn.execute(
        "UPDATE knowledge_index_checkpoints SET sequence=? "
        "WHERE workspace=? AND principal=? AND namespace=? AND consumer=?",
        (proposed, *key),
    )


async def _update_postgres_position(store, key, proposed):
    row = await store._execute(
        "SELECT 1 FROM ralf_knowledge_changes WHERE workspace=%s AND principal=%s "
        "AND namespace=%s AND sequence=%s",
        (*key[:3], proposed),
        fetch="one",
    )
    _require_committed(row is not None)
    await store._execute(
        "UPDATE ralf_knowledge_index_checkpoints SET sequence=%s "
        "WHERE workspace=%s AND principal=%s AND namespace=%s AND consumer=%s",
        (proposed, *key),
    )


def _sqlite_lease_row(conn, key):
    row = conn.execute(
        "SELECT token,expires_at FROM knowledge_index_leases "
        "WHERE workspace=? AND principal=? AND namespace=? AND consumer=?",
        key,
    ).fetchone()
    return None if row is None else tuple(row)


async def _postgres_lease_row(store, key):
    return await store._execute(
        "SELECT token,expires_at FROM ralf_knowledge_index_leases "
        "WHERE workspace=%s AND principal=%s AND namespace=%s AND consumer=%s",
        key,
        fetch="one",
    )


async def _postgres_time(store):
    (value,) = await store._execute(
        "SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision",
        fetch="one",
    )
    return value


def _reject_active(row, now):
    if row is not None and row[1] > now:
        raise CoordinatorBusy("Knowledge index consumer already has an active lease")


def lease_duration(seconds):
    if type(seconds) not in (int, float) or not 0.1 <= seconds <= 600 or not math.isfinite(seconds):
        raise ValidationError("Knowledge index lease requires seconds in [0.1,600]")
    return seconds


def _lease_request(scope, namespace, consumer, binding, operation, token, seconds, advance):
    key = _key(scope, namespace, consumer, binding, advance)
    if operation not in ("acquire", "renew", "settle", "release"):
        raise ValidationError("Unknown knowledge index lease operation")
    if advance is not None and operation != "settle":
        raise ValidationError("Only lease settlement can advance a checkpoint")
    if (
        type(token) is not str
        or len(token) != 32
        or any(char not in "0123456789abcdef" for char in token)
    ):
        raise ValidationError("Knowledge index lease requires an ownership token")
    lease_duration(seconds)
    return key


def _lease_change(row, operation, token, now, seconds):
    if operation == "release":
        return None if row is not None and row[0] == token else row
    if operation == "acquire":
        _reject_active(row, now)
        return token, now + seconds
    if row is None or row[0] != token or row[1] <= now:
        raise CoordinatorBusy("Knowledge index lease expired or was replaced")
    return (token, now + seconds) if operation == "renew" else None


def _staging_binding(binding):
    return digest({"kind": "knowledge-index-bootstrap-v1", "binding": binding})


def _matches_staging(row, binding):
    return row is not None and row[0] != binding and row[0] == _staging_binding(binding)


def _retired_position_sql(table, marker):
    return f"SELECT sequence FROM {table} WHERE {_partition_sql(marker)} AND consumer={marker} AND binding={marker}"


def _reject_memory_retirement(store, key, row, binding):
    if _matches_staging(row, binding):
        receipt = store._index_retirements.get(key)
        if receipt is not None and receipt.binding == binding:
            raise KnowledgeIndexRetired(receipt.sequence)


def _reject_sqlite_retirement(conn, key, row, binding):
    if _matches_staging(row, binding):
        retired = conn.execute(
            _retired_position_sql("knowledge_index_retirements", "?"), (*key, binding)
        ).fetchone()
        if retired is not None:
            raise KnowledgeIndexRetired(retired[0])


async def _reject_postgres_retirement(store, key, row, binding):
    if not _matches_staging(row, binding):
        return
    table = "ralf_knowledge_index_retirements"
    if not store._bootstrap_schema_ready:
        (available,) = await store._execute(
            "SELECT to_regclass(%s) IS NOT NULL", (table,), fetch="one"
        )
        if not available:
            return
    retired = await store._execute(_retired_position_sql(table, "%s"), (*key, binding), fetch="one")
    if retired is not None:
        raise KnowledgeIndexRetired(retired[0])


def _reserved_binding_sql(table, marker):
    return f"SELECT 1 FROM {table} WHERE {_partition_sql(marker)} AND binding={marker} LIMIT 1"


def _reject_reserved_destination(found):
    if found:
        raise DefinitionMismatch("Knowledge index destination is reserved by a staged baseline")


def memory_checkpoint(store, scope, namespace, consumer, binding, advance):
    key = _key(scope, namespace, consumer, binding, advance)
    with store._lock:
        if advance is None and key not in store._index_checkpoints:
            staging = _staging_binding(binding)
            _reject_reserved_destination(
                any(
                    name[:3] == key[:3] and pinned == staging
                    for name, (pinned, _) in store._index_checkpoints.items()
                )
            )
            require_retained(0, memory_floor(store._changes.get(key[:3], ())))
            store._index_checkpoints[key] = (binding, 0)
        row = store._index_checkpoints.get(key)
        _reject_memory_retirement(store, key, row, binding)
        current, proposed = _advance(row, binding, advance)
        if proposed != current:
            _reject_active(store._index_leases.get(key), monotonic())
            _update_memory_position(store, key, binding, proposed)
        return proposed


def sqlite_checkpoint(store, scope, namespace, consumer, binding, advance):
    key = _key(scope, namespace, consumer, binding, advance)
    conn = store.store.conn
    if conn.in_transaction:
        raise ValidationError("Knowledge index checkpoint must own its transaction boundary")
    with store.store.transaction():
        row = conn.execute(
            "SELECT binding, sequence FROM knowledge_index_checkpoints "
            "WHERE workspace=? AND principal=? AND namespace=? AND consumer=?",
            key,
        ).fetchone()
        if row is None and advance is None:
            reserved = conn.execute(
                _reserved_binding_sql("knowledge_index_checkpoints", "?"),
                (*key[:3], _staging_binding(binding)),
            ).fetchone()
            _reject_reserved_destination(reserved)
            (floor,) = conn.execute(feed_floor_sql("knowledge_changes", "?"), key[:3]).fetchone()
            require_retained(0, floor)
            conn.execute(
                "INSERT INTO knowledge_index_checkpoints VALUES (?,?,?,?,?,0)",
                (*key, binding),
            )
            row = (binding, 0)
        _reject_sqlite_retirement(conn, key, row, binding)
        current, proposed = _advance(row, binding, advance)
        if proposed != current:
            _reject_active(_sqlite_lease_row(conn, key), time())
            _update_sqlite_position(conn, key, proposed)
        return proposed


async def postgres_checkpoint(store, scope, namespace, consumer, binding, advance):
    key = _key(scope, namespace, consumer, binding, advance)
    select = (
        "SELECT binding, sequence FROM ralf_knowledge_index_checkpoints "
        "WHERE workspace=%s AND principal=%s AND namespace=%s AND consumer=%s FOR UPDATE"
    )
    async with store._transaction():
        row = await store._execute(select, key, fetch="one")
        if row is None and advance is None:
            # Bind a new reader in the same lock domain as compaction. The
            # second read accounts for another registration at this key.
            await lock_postgres_feed(store, key[:3])
            row = await store._execute(select, key, fetch="one")
            if row is None:
                reserved = await store._execute(
                    _reserved_binding_sql("ralf_knowledge_index_checkpoints", "%s"),
                    (*key[:3], _staging_binding(binding)),
                    fetch="one",
                )
                _reject_reserved_destination(reserved)
                (floor,) = await store._execute(
                    feed_floor_sql("ralf_knowledge_changes", "%s"), key[:3], fetch="one"
                )
                require_retained(0, floor)
                await store._execute(
                    "INSERT INTO ralf_knowledge_index_checkpoints VALUES (%s,%s,%s,%s,%s,0) "
                    "ON CONFLICT(workspace,principal,namespace,consumer) DO NOTHING",
                    (*key, binding),
                )
                row = await store._execute(select, key, fetch="one")
        await _reject_postgres_retirement(store, key, row, binding)
        current, proposed = _advance(row, binding, advance)
        if proposed != current:
            _reject_active(await _postgres_lease_row(store, key), await _postgres_time(store))
            await _update_postgres_position(store, key, proposed)
        return proposed


def memory_lease(store, scope, namespace, consumer, binding, operation, token, seconds, advance):
    key = _lease_request(scope, namespace, consumer, binding, operation, token, seconds, advance)
    with store._lock:
        checkpoint = store._index_checkpoints.get(key)
        _reject_memory_retirement(store, key, checkpoint, binding)
        _advance(checkpoint, binding, None)
        existing = store._index_leases.get(key)
        desired = _lease_change(existing, operation, token, monotonic(), seconds)
        current, proposed = _advance(checkpoint, binding, advance)
        if proposed != current:
            _update_memory_position(store, key, binding, proposed)
        if desired is None:
            store._index_leases.pop(key, None)
        else:
            store._index_leases[key] = desired
        return proposed


def sqlite_lease(store, scope, namespace, consumer, binding, operation, token, seconds, advance):
    key = _lease_request(scope, namespace, consumer, binding, operation, token, seconds, advance)
    conn = store.store.conn
    if conn.in_transaction:
        raise ValidationError("Knowledge index lease must own its transaction boundary")
    with store.store.transaction():
        checkpoint = conn.execute(
            "SELECT binding, sequence FROM knowledge_index_checkpoints "
            "WHERE workspace=? AND principal=? AND namespace=? AND consumer=?",
            key,
        ).fetchone()
        _reject_sqlite_retirement(conn, key, checkpoint, binding)
        _advance(checkpoint, binding, None)
        existing = _sqlite_lease_row(conn, key)
        desired = _lease_change(existing, operation, token, time(), seconds)
        current, proposed = _advance(checkpoint, binding, advance)
        if proposed != current:
            _update_sqlite_position(conn, key, proposed)
        if desired != existing:
            if desired is None:
                conn.execute(
                    "DELETE FROM knowledge_index_leases "
                    "WHERE workspace=? AND principal=? AND namespace=? AND consumer=?",
                    key,
                )
            else:
                conn.execute(
                    "INSERT INTO knowledge_index_leases VALUES (?,?,?,?,?,?) "
                    "ON CONFLICT(workspace,principal,namespace,consumer) DO UPDATE SET "
                    "token=excluded.token,expires_at=excluded.expires_at",
                    (*key, *desired),
                )
        return proposed


async def postgres_lease(
    store, scope, namespace, consumer, binding, operation, token, seconds, advance
):
    key = _lease_request(scope, namespace, consumer, binding, operation, token, seconds, advance)
    async with store._transaction():
        checkpoint = await store._execute(
            "SELECT binding, sequence FROM ralf_knowledge_index_checkpoints "
            "WHERE workspace=%s AND principal=%s AND namespace=%s AND consumer=%s FOR UPDATE",
            key,
            fetch="one",
        )
        await _reject_postgres_retirement(store, key, checkpoint, binding)
        _advance(checkpoint, binding, None)
        existing = await _postgres_lease_row(store, key)
        desired = _lease_change(existing, operation, token, await _postgres_time(store), seconds)
        current, proposed = _advance(checkpoint, binding, advance)
        if proposed != current:
            await _update_postgres_position(store, key, proposed)
        if desired != existing:
            if desired is None:
                await store._execute(
                    "DELETE FROM ralf_knowledge_index_leases "
                    "WHERE workspace=%s AND principal=%s AND namespace=%s AND consumer=%s",
                    key,
                )
            else:
                await store._execute(
                    "INSERT INTO ralf_knowledge_index_leases VALUES (%s,%s,%s,%s,%s,%s) "
                    "ON CONFLICT(workspace,principal,namespace,consumer) DO UPDATE SET "
                    "token=EXCLUDED.token,expires_at=EXCLUDED.expires_at",
                    (*key, *desired),
                )
        return proposed
