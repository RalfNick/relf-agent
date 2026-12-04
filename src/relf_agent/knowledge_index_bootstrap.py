"""Durable baseline scans using the existing named position and index lease."""

from dataclasses import dataclass
from heapq import nsmallest
from time import monotonic, time

from .errors import (
    DefinitionMismatch,
    IdempotencyConflict,
    KnowledgeIndexBootstrapAborted,
    NotFound,
    ValidationError,
)
from .knowledge_changes import _page_selection, _partition_sql, feed_partition_lock
from .knowledge_index_checkpoint import (
    _key,
    _lease_change,
    _postgres_lease_row,
    _postgres_time,
    _reject_active,
    _sqlite_lease_row,
    _staging_binding,
)
from .retrieval import _integer, _text

_BOOTSTRAP_SCHEMA = """
CREATE TABLE IF NOT EXISTS {} (
    workspace TEXT NOT NULL, principal TEXT NOT NULL, namespace TEXT NOT NULL,
    consumer TEXT NOT NULL, feed_after BIGINT NOT NULL, last_document TEXT,
    upper_document TEXT, complete BOOLEAN NOT NULL,
    PRIMARY KEY(workspace,principal,namespace,consumer)
)
"""
SQLITE_BOOTSTRAP_SCHEMA = _BOOTSTRAP_SCHEMA.format("knowledge_index_bootstraps")
POSTGRES_BOOTSTRAP_SCHEMA = _BOOTSTRAP_SCHEMA.format("ralf_knowledge_index_bootstraps")
_ABORT_SCHEMA = """
CREATE TABLE IF NOT EXISTS {} (
    workspace TEXT NOT NULL, principal TEXT NOT NULL, namespace TEXT NOT NULL,
    consumer TEXT NOT NULL,
    PRIMARY KEY(workspace,principal,namespace,consumer)
)
"""
SQLITE_BOOTSTRAP_ABORT_SCHEMA = _ABORT_SCHEMA.format("knowledge_index_bootstrap_aborts")
POSTGRES_BOOTSTRAP_ABORT_SCHEMA = _ABORT_SCHEMA.format("ralf_knowledge_index_bootstrap_aborts")
SQLITE_ROUTABLE_INDEX_SCHEMA = _ABORT_SCHEMA.format("knowledge_index_routable")
POSTGRES_ROUTABLE_INDEX_SCHEMA = _ABORT_SCHEMA.format("ralf_knowledge_index_routable")


@dataclass(frozen=True)
class KnowledgeIndexBootstrap:
    """Baseline position, last processed document and whether the scan is complete."""

    feed_after: int
    last_document: str | None
    complete: bool

    def __post_init__(self):
        _validate_position(self.feed_after, self.last_document)
        if type(self.complete) is not bool:
            raise ValidationError("Invalid knowledge index bootstrap progress")


@dataclass(frozen=True)
class KnowledgeIndexBootstrapAbort:
    """Durable receipt for abandoning a staged vector target."""

    feed_after: int
    last_document: str | None

    def __post_init__(self):
        _validate_position(self.feed_after, self.last_document)


@dataclass(frozen=True)
class _BootstrapPage:
    progress: KnowledgeIndexBootstrap
    upper_document: str | None
    documents: tuple[str, ...]


def _validate_position(feed_after, last_document):
    _integer(feed_after, "Knowledge index bootstrap position")
    if feed_after >= 2**63:
        raise ValidationError("Invalid knowledge index bootstrap position")
    if last_document is not None:
        _text(last_document, "Knowledge index bootstrap document")


def _bootstrap_request(scope, namespace, consumer, binding, operation, limit):
    _page_selection(scope, namespace, 0, limit)
    if operation not in ("begin", "begin_routable", "page", "settle", "status", "abort"):
        raise ValidationError("Unknown knowledge index bootstrap operation")
    return _key(scope, namespace, consumer, binding, None)


def _progress(row):
    return KnowledgeIndexBootstrap(row[0], row[1], bool(row[3]))


def _control_state(row, checkpoint, aborted, binding, operation):
    if row is None and operation == "status":
        return None, False
    if row is None and operation == "abort":
        raise NotFound("Knowledge index baseline does not exist")
    if row is None or checkpoint is None:
        raise DefinitionMismatch("Knowledge index name is unavailable for a new baseline")
    # An abandoned destination retains the staging binding. Older readers
    # require the ready binding before resuming incremental processing.
    staged = aborted or not row[3]
    expected = _staging_binding(binding) if staged else binding
    if checkpoint[0] != expected or (staged and checkpoint[1] != row[0]):
        raise DefinitionMismatch("Knowledge index baseline uses a different configuration")
    if aborted:
        if operation in ("status", "abort"):
            return KnowledgeIndexBootstrapAbort(row[0], row[1]), False
        raise KnowledgeIndexBootstrapAborted("Knowledge index baseline was abandoned")
    if operation == "abort":
        if row[3]:
            raise ValidationError("Knowledge index baseline is already complete")
        return KnowledgeIndexBootstrapAbort(row[0], row[1]), True
    if operation in ("begin", "begin_routable", "status"):
        return _progress(row), False
    return None, False


def _require_new_destination(checkpoints, binding):
    if any(value in (binding, _staging_binding(binding)) for value in checkpoints):
        raise DefinitionMismatch("Knowledge index bootstrap requires a new destination")


def _page_bounds(page, limit):
    if (
        type(page) is not _BootstrapPage
        or type(page.progress) is not KnowledgeIndexBootstrap
        or type(page.documents) is not tuple
    ):
        raise ValidationError("Invalid knowledge index baseline page")
    floor, upper = page.progress.last_document, page.upper_document
    documents = page.documents
    if (
        len(documents) > limit
        or any(
            not isinstance(name, str)
            or not name.strip()
            or (floor is not None and name <= floor)
            or upper is None
            or name > upper
            for name in documents
        )
        or any(a >= b for a, b in zip(documents, documents[1:], strict=False))
    ):
        raise ValidationError("Knowledge index baseline returned an invalid document sequence")
    last = documents[-1] if documents else floor
    complete = len(documents) < limit or last == upper
    return KnowledgeIndexBootstrap(page.progress.feed_after, last, complete)


def _settled(row, page, limit):
    if (
        type(page) is not _BootstrapPage
        or page.progress != _progress(row)
        or page.upper_document != row[2]
    ):
        raise IdempotencyConflict("Knowledge index baseline page changed")
    if row[3]:
        raise IdempotencyConflict("Knowledge index baseline is already complete")
    return _page_bounds(page, limit)


def _reject_unlogged(found):
    if found:
        raise ValidationError(
            "Knowledge index maintenance requires writes with an ingestion or deletion receipt"
        )


def memory_require_logged(store, prefix):
    _reject_unlogged(
        any(key[:3] == prefix and not row[3] for key, row in store._index_bootstraps.items())
        or any(key[:3] == prefix for key in store._index_routable)
    )


def _require_routable(registered):
    if not registered:
        raise DefinitionMismatch("Knowledge index baseline was created without routable tracking")


def memory_bootstrap(store, scope, namespace, consumer, binding, operation, limit, token, page):
    key = _bootstrap_request(scope, namespace, consumer, binding, operation, limit)
    prefix = key[:3]
    with store._lock:
        row, checkpoint = store._index_bootstraps.get(key), store._index_checkpoints.get(key)
        if operation in ("begin", "begin_routable") and row is None and checkpoint is None:
            _require_new_destination(
                (
                    pinned
                    for name, (pinned, _) in store._index_checkpoints.items()
                    if name[:3] == prefix
                ),
                binding,
            )
            feed = store._changes.get(prefix, ())
            head = feed[-1].sequence if feed else 0
            upper = max((name[3] for name in store._documents if name[:3] == prefix), default=None)
            row = (head, None, upper, False)
            checkpoint = (_staging_binding(binding), head)
            store._index_bootstraps[key], store._index_checkpoints[key] = row, checkpoint
            if operation == "begin_routable":
                store._index_routable.add(key)
        result, aborting = _control_state(
            row, checkpoint, key in store._index_bootstrap_aborts, binding, operation
        )
        if operation == "begin_routable":
            _require_routable(key in store._index_routable)
        if aborting:
            _reject_active(store._index_leases.get(key), monotonic())
            store._index_bootstrap_aborts.add(key)
            store._index_routable.discard(key)
            store._index_bootstraps[key] = (*row[:3], True)
            store._index_leases.pop(key, None)
        if operation in ("begin", "begin_routable", "status", "abort"):
            return result
        if operation == "page":
            docs = nsmallest(
                limit,
                (
                    name[3]
                    for name, record in store._documents.items()
                    if name[:3] == prefix
                    and record is not None
                    and row[2] is not None
                    and name[3] <= row[2]
                    and (row[1] is None or name[3] > row[1])
                ),
            )
            return _BootstrapPage(_progress(row), row[2], tuple(docs))
        result = _settled(row, page, limit)
        _lease_change(store._index_leases.get(key), "settle", token, monotonic(), 30)
        store._index_bootstraps[key] = (row[0], result.last_document, row[2], result.complete)
        if result.complete:
            store._index_checkpoints[key] = (binding, row[0])
        store._index_leases.pop(key, None)
        return result


def _queries(postgres):
    prefix, m = ("ralf_", "%s") if postgres else ("", "?")
    part = _partition_sql(m)
    key = part + f" AND consumer={m}"
    doc = 'document_id COLLATE "C"' if postgres else "document_id COLLATE BINARY"
    locked = " FOR UPDATE" if postgres else ""
    boots = prefix + "knowledge_index_bootstraps"
    aborts = prefix + "knowledge_index_bootstrap_aborts"
    tracked = prefix + "knowledge_index_routable"
    checks = prefix + "knowledge_index_checkpoints"
    docs = prefix + "knowledge_documents"
    leases = prefix + "knowledge_index_leases"
    values = ",".join([m] * 8)
    return {
        "state": (
            f"SELECT feed_after,last_document,upper_document,complete,a.consumer IS NOT NULL "
            f"FROM {boots} LEFT JOIN {aborts} a USING (workspace,principal,namespace,consumer) "
            f"WHERE {key}"
        ),
        "abort": f"INSERT INTO {aborts} VALUES ({','.join([m] * 4)})",
        "checkpoint": f"SELECT binding,sequence FROM {checks} WHERE {key}" + locked,
        "destination": f"SELECT binding FROM {checks} WHERE {part} AND binding IN ({m},{m}) LIMIT 1",
        "tracked": f"SELECT 1 FROM {tracked} WHERE {key}",
        "track": f"INSERT INTO {tracked} VALUES ({','.join([m] * 4)})",
        "untrack": f"DELETE FROM {tracked} WHERE {key}",
        "guard": (
            f"SELECT EXISTS(SELECT 1 FROM {boots} WHERE {part} AND complete=FALSE) "
            f"OR EXISTS(SELECT 1 FROM {tracked} WHERE {part})"
        ),
        "pending": f"SELECT 1 FROM {boots} WHERE {part} AND complete=FALSE LIMIT 1",
        "head": f"SELECT COALESCE(MAX(sequence),0) FROM {prefix}knowledge_changes WHERE {part}",
        "upper": f"SELECT MAX({doc}) FROM {docs} WHERE {part}",
        "insert": f"INSERT INTO {boots} VALUES ({values})",
        "reserve": f"INSERT INTO {checks} VALUES ({','.join([m] * 6)})",
        "page": f"SELECT document_id FROM {docs} WHERE {part} AND deleted=FALSE AND {doc}<={m} "
        f"AND {doc}>{m} ORDER BY {doc} LIMIT {m}",
        "update": f"UPDATE {boots} SET last_document={m},complete={m} WHERE {key}",
        "ready": f"UPDATE {checks} SET binding={m} WHERE {key}",
        "release": f"DELETE FROM {leases} WHERE {key}",
    }


_SQLITE = _queries(False)
_POSTGRES = _queries(True)


def sqlite_require_logged(conn, prefix):
    _reject_unlogged(conn.execute(_SQLITE["guard"], (*prefix, *prefix)).fetchone()[0])


def sqlite_bootstrap(store, scope, namespace, consumer, binding, operation, limit, token, page):
    key = _bootstrap_request(scope, namespace, consumer, binding, operation, limit)
    prefix, staging = key[:3], _staging_binding(binding)
    conn = store.store.conn
    if conn.in_transaction:
        raise ValidationError("Knowledge index bootstrap must own its transaction boundary")
    with store.store.transaction():
        row = conn.execute(_SQLITE["state"], key).fetchone()
        checkpoint = conn.execute(_SQLITE["checkpoint"], key).fetchone()
        if operation in ("begin", "begin_routable") and row is None and checkpoint is None:
            original = conn.execute(_SQLITE["destination"], (*prefix, binding, staging)).fetchone()
            _require_new_destination(original or (), binding)
            (head,) = conn.execute(_SQLITE["head"], prefix).fetchone()
            (upper,) = conn.execute(_SQLITE["upper"], prefix).fetchone()
            row, checkpoint = (head, None, upper, False, False), (staging, head)
            conn.execute(_SQLITE["reserve"], (*key, *checkpoint))
            conn.execute(_SQLITE["insert"], (*key, *row[:4]))
            if operation == "begin_routable":
                conn.execute(_SQLITE["track"], key)
        result, aborting = _control_state(row, checkpoint, bool(row and row[4]), binding, operation)
        if operation == "begin_routable":
            _require_routable(conn.execute(_SQLITE["tracked"], key).fetchone())
        if aborting:
            _reject_active(_sqlite_lease_row(conn, key), time())
            conn.execute(_SQLITE["abort"], key)
            conn.execute(_SQLITE["untrack"], key)
            conn.execute(_SQLITE["update"], (result.last_document, True, *key))
            conn.execute(_SQLITE["release"], key)
        if operation in ("begin", "begin_routable", "status", "abort"):
            return result
        if operation == "page":
            docs = conn.execute(_SQLITE["page"], (*prefix, row[2], row[1] or "", limit)).fetchall()
            return _BootstrapPage(_progress(row), row[2], tuple(item[0] for item in docs))
        result = _settled(row, page, limit)
        _lease_change(_sqlite_lease_row(conn, key), "settle", token, time(), 30)
        conn.execute(_SQLITE["update"], (result.last_document, result.complete, *key))
        if result.complete:
            conn.execute(_SQLITE["ready"], (binding, *key))
        conn.execute(_SQLITE["release"], key)
        return result


async def postgres_require_logged(store, prefix):
    from .postgres import _advisory_key

    await store._execute(
        "SELECT pg_advisory_xact_lock_shared(%s)", (_advisory_key(feed_partition_lock(prefix)),)
    )
    if not store._bootstrap_schema_ready:
        (ready,) = await store._execute(
            "SELECT to_regclass('ralf_knowledge_index_bootstraps') IS NOT NULL", fetch="one"
        )
        if not ready:
            return
    if await _postgres_tracking_ready(store):
        (guarded,) = await store._execute(_POSTGRES["guard"], (*prefix, *prefix), fetch="one")
    else:
        guarded = await store._execute(_POSTGRES["pending"], prefix, fetch="one")
    _reject_unlogged(guarded)


async def _postgres_tracking_ready(store):
    if store._bootstrap_schema_ready:
        return True
    (ready,) = await store._execute(
        "SELECT to_regclass('ralf_knowledge_index_routable') IS NOT NULL", fetch="one"
    )
    return ready


async def postgres_bootstrap(
    store, scope, namespace, consumer, binding, operation, limit, token, page
):
    key = _bootstrap_request(scope, namespace, consumer, binding, operation, limit)
    prefix, staging = key[:3], _staging_binding(binding)
    lock = (
        feed_partition_lock(prefix) if operation in ("begin", "begin_routable", "abort") else None
    )
    async with store._transaction(lock):
        checkpoint = await store._execute(_POSTGRES["checkpoint"], key, fetch="one")
        row = await store._execute(_POSTGRES["state"], key, fetch="one")
        if operation == "begin_routable" and not await _postgres_tracking_ready(store):
            raise ValidationError("Initialize the PostgreSQL knowledge index routing schema")
        if operation in ("begin", "begin_routable") and row is None and checkpoint is None:
            original = await store._execute(
                _POSTGRES["destination"], (*prefix, binding, staging), fetch="one"
            )
            _require_new_destination(original or (), binding)
            (head,) = await store._execute(_POSTGRES["head"], prefix, fetch="one")
            (upper,) = await store._execute(_POSTGRES["upper"], prefix, fetch="one")
            row, checkpoint = (head, None, upper, False, False), (staging, head)
            await store._execute(_POSTGRES["reserve"], (*key, *checkpoint))
            await store._execute(_POSTGRES["insert"], (*key, *row[:4]))
            if operation == "begin_routable":
                await store._execute(_POSTGRES["track"], key)
        result, aborting = _control_state(row, checkpoint, bool(row and row[4]), binding, operation)
        if operation == "begin_routable":
            _require_routable(await store._execute(_POSTGRES["tracked"], key, fetch="one"))
        if aborting:
            lease = await _postgres_lease_row(store, key)
            _reject_active(lease, await _postgres_time(store))
            await store._execute(_POSTGRES["abort"], key)
            if await _postgres_tracking_ready(store):
                await store._execute(_POSTGRES["untrack"], key)
            await store._execute(_POSTGRES["update"], (result.last_document, True, *key))
            await store._execute(_POSTGRES["release"], key)
        if operation in ("begin", "begin_routable", "status", "abort"):
            return result
        if operation == "page":
            docs = await store._execute(
                _POSTGRES["page"], (*prefix, row[2], row[1] or "", limit), fetch="all"
            )
            return _BootstrapPage(_progress(row), row[2], tuple(item[0] for item in docs))
        result = _settled(row, page, limit)
        lease = await _postgres_lease_row(store, key)
        _lease_change(lease, "settle", token, await _postgres_time(store), 30)
        await store._execute(_POSTGRES["update"], (result.last_document, result.complete, *key))
        if result.complete:
            await store._execute(_POSTGRES["ready"], (binding, *key))
        await store._execute(_POSTGRES["release"], key)
        return result
