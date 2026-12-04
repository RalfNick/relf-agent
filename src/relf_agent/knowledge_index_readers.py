"""Durable reader capabilities in the same authority as knowledge index routes."""

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from time import monotonic, time
from typing import TYPE_CHECKING

from .errors import (
    AuthorizationDenied,
    CoordinatorBusy,
    DefinitionMismatch,
    KnowledgeIndexReadersNotReady,
    ValidationError,
)
from .knowledge_changes import _partition_sql, feed_partition_lock
from .knowledge_index_checkpoint import _lease_change, _postgres_time, lease_duration
from .types import canonical

if TYPE_CHECKING:
    from .knowledge_index_routing import RoutedVectorRetriever

_POLICY_SCHEMA = """
CREATE TABLE IF NOT EXISTS {} (
    workspace TEXT NOT NULL, principal TEXT NOT NULL, namespace TEXT NOT NULL,
    route_name TEXT NOT NULL, readers TEXT NOT NULL,
    PRIMARY KEY(workspace,principal,namespace,route_name)
)
"""
_LEASE_SCHEMA = """
CREATE TABLE IF NOT EXISTS {} (
    workspace TEXT NOT NULL, principal TEXT NOT NULL, namespace TEXT NOT NULL,
    route_name TEXT NOT NULL, reader_id TEXT NOT NULL, owner_token TEXT NOT NULL,
    expires_at DOUBLE PRECISION NOT NULL, catalog TEXT NOT NULL,
    PRIMARY KEY(workspace,principal,namespace,route_name,reader_id)
)
"""
SQLITE_READER_SCHEMA = (
    _POLICY_SCHEMA.format("knowledge_index_reader_policies"),
    _LEASE_SCHEMA.format("knowledge_index_reader_leases"),
)
POSTGRES_READER_SCHEMA = (
    _POLICY_SCHEMA.format("ralf_knowledge_index_reader_policies"),
    _LEASE_SCHEMA.format("ralf_knowledge_index_reader_leases"),
)


def _reader_names(readers):
    from .knowledge_index_routing import _name

    if not isinstance(readers, (list, tuple)) or not 1 <= len(readers) <= 64:
        raise ValidationError("Knowledge index reader policy requires between 1 and 64 slots")
    names = tuple(sorted(_name(name, "Knowledge index reader") for name in readers))
    if len(set(names)) != len(names):
        raise ValidationError("Knowledge index reader slots must be unique")
    return names


def _catalog(capabilities):
    from .knowledge_index_routing import _name

    if not isinstance(capabilities, dict) or not capabilities:
        raise ValidationError("Knowledge index reader requires a target catalog")
    for consumer, binding in capabilities.items():
        _name(consumer, "Knowledge index consumer")
        if (
            type(binding) is not str
            or len(binding) != 64
            or any(char not in "0123456789abcdef" for char in binding)
        ):
            raise ValidationError("Knowledge index reader catalog contains an invalid binding")
    result = canonical(capabilities)
    if len(result.encode("utf-8")) > 65536:
        raise ValidationError("Knowledge index reader catalog exceeds its size limit")
    return result


def _request(scope, namespace, route, operation, reader, token, readers, capabilities, seconds):
    from .knowledge_index_routing import _name, _route_key

    key = _route_key(scope, namespace, route)
    if operation == "configure":
        return key, _reader_names(readers), None
    if operation not in ("acquire", "renew", "release", "select"):
        raise ValidationError("Unknown knowledge index reader operation")
    if operation != "select" or reader is not None or token is not None:
        _name(reader, "Knowledge index reader")
        if (
            type(token) is not str
            or len(token) != 32
            or any(char not in "0123456789abcdef" for char in token)
        ):
            raise ValidationError("Knowledge index reader requires a lease token")
    catalog = None
    if operation in ("acquire", "renew"):
        lease_duration(seconds)
        catalog = _catalog(capabilities)
    return key, None, catalog


def _match_catalog(catalog, consumer, binding):
    return json.loads(catalog).get(consumer) == binding


def _gate(policy, slots, now, consumer, binding):
    missing = tuple(
        name
        for name in policy
        if (row := slots.get(name)) is None
        or row[1] <= now
        or not _match_catalog(row[2], consumer, binding)
    )
    if missing:
        raise KnowledgeIndexReadersNotReady(missing)


def _check_policy(current, requested):
    if current is not None and current != requested:
        raise DefinitionMismatch("Knowledge index reader policy is already configured")


def _check_slot(policy, reader):
    if policy is not None and reader not in policy:
        raise AuthorizationDenied("Knowledge index query requires a declared reader")


def _select(policy, row, token, reader, now, current):
    _check_slot(policy, reader)
    if reader is not None:
        if row is None or row[0] != token or row[1] <= now:
            raise CoordinatorBusy("Knowledge index reader lease expired or was replaced")
        if current is not None and not _match_catalog(row[2], current.consumer, current.binding):
            raise DefinitionMismatch("Knowledge index reader catalog differs from the active route")
    return current


def _change(policy, current, row, operation, reader, token, seconds, catalog, now):
    if operation == "release":
        return None if row is not None and row[0] == token else row
    _check_slot(policy, reader)
    if current is not None and not _match_catalog(catalog, current.consumer, current.binding):
        raise DefinitionMismatch("Knowledge index reader catalog does not include the active route")
    if operation == "renew" and row is not None and row[2] != catalog:
        if row[0] != token or row[1] <= now:
            raise CoordinatorBusy("Knowledge index reader lease expired or was replaced")
        raise DefinitionMismatch("Knowledge index reader catalog changed during its lease")
    owner, expires = _lease_change(row, operation, token, now, seconds)
    return owner, expires, catalog


def memory_check_readers(store, key, consumer, binding):
    policy = store._index_reader_policies.get(key)
    if policy:
        _gate(
            policy,
            {name: store._index_reader_leases.get((*key, name)) for name in policy},
            monotonic(),
            consumer,
            binding,
        )


def memory_index_reader(
    store, scope, namespace, route, operation, reader, token, readers, capabilities, seconds
):
    key, requested, catalog = _request(
        scope, namespace, route, operation, reader, token, readers, capabilities, seconds
    )
    slot = (*key, reader)
    with store._lock:
        policy = store._index_reader_policies.get(key)
        history = store._index_routes.get(key, ())
        current = history[-1] if history else None
        row = store._index_reader_leases.get(slot)
        if operation == "configure":
            _check_policy(policy, requested)
            if policy is None:
                if current is not None:
                    _gate(
                        requested,
                        {name: store._index_reader_leases.get((*key, name)) for name in requested},
                        monotonic(),
                        current.consumer,
                        current.binding,
                    )
                store._index_reader_policies[key] = requested
            return requested
        if operation == "select":
            return _select(policy, row, token, reader, monotonic(), current)
        desired = _change(
            policy, current, row, operation, reader, token, seconds, catalog, monotonic()
        )
        if desired is None:
            store._index_reader_leases.pop(slot, None)
        elif desired != row:
            store._index_reader_leases[slot] = desired
        return None


def _queries(postgres):
    prefix, m = ("ralf_", "%s") if postgres else ("", "?")
    where = _partition_sql(m) + f" AND route_name={m}"
    key = f"{where} AND reader_id={m}"
    policies = prefix + "knowledge_index_reader_policies"
    leases = prefix + "knowledge_index_reader_leases"
    routes = prefix + "knowledge_index_routes"
    clock = ",EXTRACT(EPOCH FROM clock_timestamp())::double precision" if postgres else ""
    return {
        "policy": f"SELECT readers FROM {policies} WHERE {where}",
        "configure": f"INSERT INTO {policies} VALUES ({','.join([m] * 5)})",
        "lease": f"SELECT owner_token,expires_at,catalog FROM {leases} WHERE {key}",
        "route": (
            f"SELECT revision,command_id,consumer,binding,sequence FROM {routes} "
            f"WHERE {where} ORDER BY revision DESC LIMIT 1"
        ),
        "snapshot": (
            f"SELECT p.readers,r.*,l.owner_token,l.expires_at,l.catalog{clock} FROM (SELECT 1) anchor "
            f"LEFT JOIN (SELECT readers FROM {policies} WHERE {where}) p ON TRUE "
            f"LEFT JOIN (SELECT revision,command_id,consumer,binding,sequence FROM {routes} "
            f"WHERE {where} ORDER BY revision DESC LIMIT 1) r ON TRUE "
            f"LEFT JOIN (SELECT owner_token,expires_at,catalog FROM {leases} WHERE {key}) l ON TRUE"
        ),
        "save": (
            f"INSERT INTO {leases} VALUES ({','.join([m] * 8)}) "
            "ON CONFLICT(workspace,principal,namespace,route_name,reader_id) DO UPDATE SET "
            "owner_token=excluded.owner_token,expires_at=excluded.expires_at,catalog=excluded.catalog"
        ),
        "release": f"DELETE FROM {leases} WHERE {key}",
        "fleet": f"SELECT reader_id,owner_token,expires_at,catalog FROM {leases} WHERE {where}",
        "marker": m,
    }


_SQLITE = _queries(False)
_POSTGRES = _queries(True)


def _policy(row):
    return tuple(json.loads(row[0])) if row else None


def _snapshot(scope, namespace, route, row):
    from .knowledge_index_routing import _from_row

    policy = _policy((row[0],)) if row[0] is not None else None
    current = _from_row(scope, namespace, route, row[1:6]) if row[1] is not None else None
    lease = row[6:9] if row[6] is not None else None
    return policy, current, lease


def _fleet_query(queries, names):
    markers = ",".join([queries["marker"]] * len(names))
    return queries["fleet"] + f" AND reader_id IN ({markers})"


def _as_slots(rows):
    return {row[0]: row[1:] for row in rows}


def sqlite_check_readers(conn, key, consumer, binding):
    policy = _policy(conn.execute(_SQLITE["policy"], key).fetchone())
    if policy:
        rows = conn.execute(_fleet_query(_SQLITE, policy), (*key, *policy)).fetchall()
        _gate(policy, _as_slots(rows), time(), consumer, binding)


def sqlite_index_reader(
    store, scope, namespace, route, operation, reader, token, readers, capabilities, seconds
):
    key, requested, catalog = _request(
        scope, namespace, route, operation, reader, token, readers, capabilities, seconds
    )
    slot = (*key, reader)
    conn = store.store.conn
    store.store._assert_file_identity()
    if operation == "select":
        row = conn.execute(_SQLITE["snapshot"], (*key, *key, *slot)).fetchone()
        policy, current, lease = _snapshot(scope, namespace, route, row)
        return _select(policy, lease, token, reader, time(), current)
    if conn.in_transaction:
        raise ValidationError("Knowledge index reader must own its transaction boundary")
    with store.store.transaction():
        row = conn.execute(_SQLITE["snapshot"], (*key, *key, *slot)).fetchone()
        policy, current, lease = _snapshot(scope, namespace, route, row)
        if operation == "configure":
            _check_policy(policy, requested)
            if policy is None:
                if current is not None:
                    rows = conn.execute(
                        _fleet_query(_SQLITE, requested), (*key, *requested)
                    ).fetchall()
                    _gate(requested, _as_slots(rows), time(), current.consumer, current.binding)
                conn.execute(_SQLITE["configure"], (*key, canonical(requested)))
            return requested
        desired = _change(
            policy, current, lease, operation, reader, token, seconds, catalog, time()
        )
        if desired is None:
            conn.execute(_SQLITE["release"], slot)
        elif desired != lease:
            conn.execute(_SQLITE["save"], (*slot, *desired))
        return None


async def _postgres_schema_ready(store):
    if store._bootstrap_schema_ready:
        return True
    (ready,) = await store._execute(
        "SELECT to_regclass('ralf_knowledge_index_reader_policies') IS NOT NULL "
        "AND to_regclass('ralf_knowledge_index_reader_leases') IS NOT NULL",
        fetch="one",
    )
    return ready


async def postgres_check_readers(store, key, consumer, binding):
    if not await _postgres_schema_ready(store):
        return
    policy = _policy(await store._execute(_POSTGRES["policy"], key, fetch="one"))
    if policy:
        rows = await store._execute(_fleet_query(_POSTGRES, policy), (*key, *policy), fetch="all")
        _gate(policy, _as_slots(rows), await _postgres_time(store), consumer, binding)


async def postgres_index_reader(
    store, scope, namespace, route, operation, reader, token, readers, capabilities, seconds
):
    from .knowledge_index_routing import _from_row

    key, requested, catalog = _request(
        scope, namespace, route, operation, reader, token, readers, capabilities, seconds
    )
    slot = (*key, reader)
    lock = None if operation == "select" else feed_partition_lock(key[:3])
    async with store._transaction(lock):
        if not await _postgres_schema_ready(store):
            if operation == "select" and reader is None:
                row = await store._execute(_POSTGRES["route"], key, fetch="one")
                return _from_row(scope, namespace, route, row)
            raise ValidationError("Initialize the PostgreSQL knowledge index reader schema")
        row = await store._execute(_POSTGRES["snapshot"], (*key, *key, *slot), fetch="one")
        policy, current, lease = _snapshot(scope, namespace, route, row)
        now = row[9]
        if operation == "select":
            return _select(policy, lease, token, reader, now, current)
        if operation == "configure":
            _check_policy(policy, requested)
            if policy is None:
                if current is not None:
                    rows = await store._execute(
                        _fleet_query(_POSTGRES, requested), (*key, *requested), fetch="all"
                    )
                    _gate(requested, _as_slots(rows), now, current.consumer, current.binding)
                await store._execute(_POSTGRES["configure"], (*key, canonical(requested)))
            return requested
        desired = _change(policy, current, lease, operation, reader, token, seconds, catalog, now)
        if desired is None:
            await store._execute(_POSTGRES["release"], slot)
        elif desired != lease:
            await store._execute(_POSTGRES["save"], (*slot, *desired))
        return None


class RoutedIndexReader:
    """A scoped retriever admitted by a renewable directory lease."""

    def __init__(self, router: "RoutedVectorRetriever", scope, namespace, reader, token):
        self._router, self._scope, self._namespace = router, scope, namespace
        self._reader, self._token = reader, token
        self._heartbeat = None
        self._closed = False

    @property
    def identity(self):
        return {
            "kind": "routed-index-reader",
            "version": "1",
            "router": self._router.identity,
            "workspace": self._scope.workspace,
            "principal": self._scope.principal,
            "namespace": self._namespace,
            "reader": self._reader,
        }

    def _check_scope(self, scope, namespace):
        if (scope, namespace) != (self._scope, self._namespace):
            raise AuthorizationDenied("Knowledge index reader is bound to a different scope")

    async def retrieve(self, scope, namespace, query):
        self._check_scope(scope, namespace)
        if self._closed:
            raise CoordinatorBusy("Knowledge index reader has closed its lease")
        if self._heartbeat is not None and self._heartbeat.done():
            self._heartbeat.result()
        route = await self._router._reader_operation(
            scope,
            namespace,
            "select",
            reader=self._reader,
            token=self._token,
        )
        return await self._router._retrieve_route(scope, namespace, query, route)

    async def validate(self, scope, namespace, items):
        self._check_scope(scope, namespace)
        await self._router.validate(scope, namespace, items)


@asynccontextmanager
async def open_index_reader(router, scope, namespace, reader, seconds):
    token = uuid.uuid4().hex
    lease_duration(seconds)
    await router._reader_operation(
        scope,
        namespace,
        "acquire",
        reader=reader,
        token=token,
        capabilities=router._reader_catalog(),
        seconds=seconds,
    )
    client = RoutedIndexReader(router, scope, namespace, reader, token)

    async def heartbeat():
        while True:
            await asyncio.sleep(seconds / 3)
            await router._reader_operation(
                scope,
                namespace,
                "renew",
                reader=reader,
                token=token,
                capabilities=router._reader_catalog(),
                seconds=seconds,
            )

    pulse = client._heartbeat = asyncio.create_task(heartbeat())
    try:
        yield client
    finally:
        client._closed = True
        pulse.cancel()
        await asyncio.gather(pulse, return_exceptions=True)
        await router._reader_operation(scope, namespace, "release", reader=reader, token=token)
