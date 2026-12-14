"""Retire a named index under the same transaction that protects route selection."""

from dataclasses import dataclass
from time import monotonic, time

from .errors import DefinitionMismatch, IdempotencyConflict, NotFound, ValidationError
from .knowledge_changes import _partition_sql, feed_partition_lock
from .knowledge_index_checkpoint import (
    _key,
    _postgres_lease_row,
    _postgres_time,
    _reject_active,
    _sqlite_lease_row,
    _staging_binding,
)
from .knowledge_index_routing import _check_revision, _from_row, _name, _promotion_key
from .retrieval import _integer, _scope
from .types import Scope

_RETIREMENT_SCHEMA = """
CREATE TABLE IF NOT EXISTS {} (
    workspace TEXT NOT NULL, principal TEXT NOT NULL, namespace TEXT NOT NULL,
    consumer TEXT NOT NULL, binding TEXT NOT NULL, sequence BIGINT NOT NULL,
    route_name TEXT NOT NULL, route_revision BIGINT NOT NULL, command_id TEXT NOT NULL,
    PRIMARY KEY(workspace,principal,namespace,consumer),
    UNIQUE(workspace,principal,namespace,route_name,command_id)
)
"""
SQLITE_INDEX_RETIREMENTS_SCHEMA = _RETIREMENT_SCHEMA.format("knowledge_index_retirements")
POSTGRES_INDEX_RETIREMENTS_SCHEMA = _RETIREMENT_SCHEMA.format("ralf_knowledge_index_retirements")


@dataclass(frozen=True)
class KnowledgeIndexRetirement:
    """The original consumer position and route version that authorized retirement."""

    scope: Scope
    namespace: str
    consumer: str
    binding: str
    sequence: int
    route: str
    route_revision: int
    command_id: str

    def __post_init__(self):
        _key(self.scope, self.namespace, self.consumer, self.binding, None)
        _name(self.route, "Knowledge index route name")
        _name(self.command_id, "Knowledge index retirement command")
        _integer(self.sequence, "Knowledge index retirement sequence")
        _integer(self.route_revision, "Knowledge index retirement route revision", minimum=1)
        if max(self.sequence, self.route_revision) >= 2**63:
            raise ValidationError("Knowledge index retirement position exceeds its range")


def _consumer_key(scope, namespace, consumer):
    return (*_scope(scope, namespace), _name(consumer, "Knowledge index consumer"))


def _from_retirement(scope, namespace, row):
    return KnowledgeIndexRetirement(scope, namespace, *row) if row else None


def _replay_retirement(receipt, consumer, binding, expected_revision):
    if (receipt.consumer, receipt.binding, receipt.route_revision) != (
        consumer,
        binding,
        expected_revision,
    ):
        raise IdempotencyConflict(
            "Knowledge index retirement command was reused with different input"
        )
    return receipt


def _check_retirement_route(latest, expected_revision):
    _check_revision(latest, expected_revision)
    if latest is None:
        raise NotFound("Knowledge index retirement requires an active route")


def _reject_active_route(found):
    if found:
        raise ValidationError("An active route still uses this knowledge index")


def _check_retirement_target(candidate, binding):
    # Completed routable targets carry the ready binding. Replace it with the
    # reserved staging binding so older SDKs also refuse the retired target.
    if candidate is None or not candidate[0] or candidate[1] != binding:
        raise DefinitionMismatch("Retirement requires a complete, unretired routable baseline")
    return candidate[2]


def memory_index_retirement(store, scope, namespace, consumer):
    key = _consumer_key(scope, namespace, consumer)
    with store._lock:
        return store._index_retirements.get(key)


def memory_retire_index(
    store, scope, namespace, route, *, consumer, binding, expected_revision, command_id
):
    key = _promotion_key(scope, namespace, route, consumer, binding, expected_revision, command_id)
    prefix, candidate_key = key[:3], (*key[:3], consumer)
    with store._lock:
        original = store._index_retirement_commands.get((*key, command_id))
        if original is not None:
            return _replay_retirement(original, consumer, binding, expected_revision)

        history = store._index_routes.get(key, ())
        _check_retirement_route(history[-1] if history else None, expected_revision)
        _reject_active_route(
            any(
                name[:3] == prefix
                and (rows[-1].consumer == consumer or rows[-1].binding == binding)
                for name, rows in store._index_routes.items()
            )
        )
        baseline = store._index_bootstraps.get(candidate_key)
        checkpoint = store._index_checkpoints.get(candidate_key)
        candidate = None
        if (
            candidate_key in store._index_routable
            and baseline is not None
            and checkpoint is not None
        ):
            candidate = (baseline[3], *checkpoint)
        position = _check_retirement_target(candidate, binding)
        _reject_active(store._index_leases.get(candidate_key), monotonic())

        receipt = KnowledgeIndexRetirement(
            scope, namespace, consumer, binding, position, route, expected_revision, command_id
        )
        store._index_checkpoints[candidate_key] = (_staging_binding(binding), position)
        store._index_routable.remove(candidate_key)
        store._index_leases.pop(candidate_key, None)
        store._index_retirements[candidate_key] = receipt
        store._index_retirement_commands[(*key, command_id)] = receipt
        return receipt


def _queries(postgres):
    prefix, m = ("ralf_", "%s") if postgres else ("", "?")
    partition = _partition_sql(m)
    route_key = f"{partition} AND route_name={m}"
    consumer_key = f"{partition} AND consumer={m}"
    retired = prefix + "knowledge_index_retirements"
    routes = prefix + "knowledge_index_routes"
    candidates = prefix + "knowledge_index_checkpoints"
    tracked = prefix + "knowledge_index_routable"
    select = f"SELECT consumer,binding,sequence,route_name,route_revision,command_id FROM {retired}"
    return {
        "read": f"{select} WHERE {consumer_key}",
        "replay": f"{select} WHERE {route_key} AND command_id={m}",
        "active": (
            f"SELECT 1 FROM {routes} r WHERE r.workspace={m} AND r.principal={m} AND r.namespace={m} "
            f"AND (r.consumer={m} OR r.binding={m}) AND NOT EXISTS (SELECT 1 FROM {routes} c "
            "WHERE c.workspace=r.workspace AND c.principal=r.principal AND c.namespace=r.namespace "
            "AND c.route_name=r.route_name AND c.revision>r.revision) LIMIT 1"
        ),
        "reserve": f"UPDATE {candidates} SET binding={m} WHERE {consumer_key}",
        "untrack": f"DELETE FROM {tracked} WHERE {consumer_key}",
        "release": f"DELETE FROM {prefix}knowledge_index_leases WHERE {consumer_key}",
        "commit": f"INSERT INTO {retired} VALUES ({','.join([m] * 9)})",
    }


_SQLITE = _queries(False)
_POSTGRES = _queries(True)


def sqlite_index_retirement(store, scope, namespace, consumer):
    key = _consumer_key(scope, namespace, consumer)
    store.store._assert_file_identity()
    row = store.store.conn.execute(_SQLITE["read"], key).fetchone()
    return _from_retirement(scope, namespace, row)


def sqlite_retire_index(
    store, scope, namespace, route, *, consumer, binding, expected_revision, command_id
):
    from .knowledge_index_routing import _SQLITE as routing

    key = _promotion_key(scope, namespace, route, consumer, binding, expected_revision, command_id)
    prefix, candidate_key = key[:3], (*key[:3], consumer)
    conn = store.store.conn
    if conn.in_transaction:
        raise ValidationError("Knowledge index retirement must own its transaction boundary")
    with store.store.transaction():
        original = conn.execute(_SQLITE["replay"], (*key, command_id)).fetchone()
        if original is not None:
            return _replay_retirement(
                _from_retirement(scope, namespace, original), consumer, binding, expected_revision
            )
        latest = conn.execute(routing["read"], key).fetchone()
        _check_retirement_route(_from_row(scope, namespace, route, latest), expected_revision)
        _reject_active_route(
            conn.execute(_SQLITE["active"], (*prefix, consumer, binding)).fetchone()
        )
        candidate = conn.execute(routing["candidate"], candidate_key).fetchone()
        position = _check_retirement_target(candidate, binding)
        _reject_active(_sqlite_lease_row(conn, candidate_key), time())

        row = (consumer, binding, position, route, expected_revision, command_id)
        conn.execute(_SQLITE["reserve"], (_staging_binding(binding), *candidate_key))
        conn.execute(_SQLITE["untrack"], candidate_key)
        conn.execute(_SQLITE["release"], candidate_key)
        conn.execute(_SQLITE["commit"], (*prefix, *row))
        return _from_retirement(scope, namespace, row)


async def postgres_index_retirement(store, scope, namespace, consumer):
    key = _consumer_key(scope, namespace, consumer)
    async with store._transaction():
        row = await store._execute(_POSTGRES["read"], key, fetch="one")
        return _from_retirement(scope, namespace, row)


async def postgres_retire_index(
    store, scope, namespace, route, *, consumer, binding, expected_revision, command_id
):
    from .knowledge_index_routing import _POSTGRES as routing

    key = _promotion_key(scope, namespace, route, consumer, binding, expected_revision, command_id)
    prefix, candidate_key = key[:3], (*key[:3], consumer)
    async with store._transaction(feed_partition_lock(prefix)):
        original = await store._execute(_POSTGRES["replay"], (*key, command_id), fetch="one")
        if original is not None:
            return _replay_retirement(
                _from_retirement(scope, namespace, original), consumer, binding, expected_revision
            )
        latest = await store._execute(routing["read"], key, fetch="one")
        _check_retirement_route(_from_row(scope, namespace, route, latest), expected_revision)
        _reject_active_route(
            await store._execute(_POSTGRES["active"], (*prefix, consumer, binding), fetch="one")
        )
        candidate = await store._execute(routing["candidate"], candidate_key, fetch="one")
        position = _check_retirement_target(candidate, binding)
        lease = await _postgres_lease_row(store, candidate_key)
        _reject_active(lease, await _postgres_time(store))

        row = (consumer, binding, position, route, expected_revision, command_id)
        await store._execute(_POSTGRES["reserve"], (_staging_binding(binding), *candidate_key))
        await store._execute(_POSTGRES["untrack"], candidate_key)
        await store._execute(_POSTGRES["release"], candidate_key)
        await store._execute(_POSTGRES["commit"], (*prefix, *row))
        return _from_retirement(scope, namespace, row)
