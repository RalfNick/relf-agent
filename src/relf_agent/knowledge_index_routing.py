"""Source-authoritative, versioned routing of ready named vector consumers."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .errors import (
    DefinitionMismatch,
    IdempotencyConflict,
    KnowledgeIndexNotCaughtUp,
    NotFound,
    ValidationError,
)
from .knowledge_changes import _partition_sql, feed_partition_lock
from .knowledge_index_checkpoint import _key
from .knowledge_index_readers import (
    _reader_names,
    memory_check_readers,
    open_index_reader,
    postgres_check_readers,
    sqlite_check_readers,
)
from .memory import memory_call
from .retrieval import (
    _check_method_bindings,
    _integer,
    _method_bindings,
    _scope,
    _store_identity,
    _text,
    _validate_chunks,
)
from .types import Scope
from .vector import VectorRetriever

if TYPE_CHECKING:
    from .knowledge_index_retirement import KnowledgeIndexRetirement

_ROUTE_SCHEMA = """
CREATE TABLE IF NOT EXISTS {} (
    workspace TEXT NOT NULL, principal TEXT NOT NULL, namespace TEXT NOT NULL,
    route_name TEXT NOT NULL, revision BIGINT NOT NULL, command_id TEXT NOT NULL,
    consumer TEXT NOT NULL, binding TEXT NOT NULL, sequence BIGINT NOT NULL,
    PRIMARY KEY(workspace,principal,namespace,route_name,revision),
    UNIQUE(workspace,principal,namespace,route_name,command_id)
)
"""
SQLITE_INDEX_ROUTES_SCHEMA = _ROUTE_SCHEMA.format("knowledge_index_routes")
POSTGRES_INDEX_ROUTES_SCHEMA = _ROUTE_SCHEMA.format("ralf_knowledge_index_routes")


def _name(value, label):
    _text(value, label)
    try:
        valid = len(value.encode("utf-8")) <= 256 and "\x00" not in value
    except UnicodeError:
        valid = False
    if not valid:
        raise ValidationError(f"{label} must use at most 256 UTF-8 bytes without NUL")
    return value


@dataclass(frozen=True)
class KnowledgeIndexRoute:
    """Immutable receipt for one committed route revision."""

    scope: Scope
    namespace: str
    route: str
    revision: int
    command_id: str
    consumer: str
    binding: str
    sequence: int

    def __post_init__(self):
        _route_key(self.scope, self.namespace, self.route)
        _key(self.scope, self.namespace, self.consumer, self.binding, None)
        _name(self.command_id, "Knowledge index route command")
        _integer(self.revision, "Knowledge index route revision", minimum=1)
        _integer(self.sequence, "Knowledge index route sequence")
        if max(self.revision, self.sequence) >= 2**63:
            raise ValidationError("Knowledge index route position exceeds its range")


def _route_key(scope, namespace, route):
    return (*_scope(scope, namespace), _name(route, "Knowledge index route name"))


def _promotion_key(scope, namespace, route, consumer, binding, expected_revision, command_id):
    key = _route_key(scope, namespace, route)
    _key(scope, namespace, consumer, binding, None)
    _integer(expected_revision, "Expected knowledge index route revision")
    if expected_revision >= 2**63 - 1:
        raise ValidationError("Expected knowledge index route revision exceeds its range")
    _name(command_id, "Knowledge index route command")
    return key


def _replay(original, consumer, binding, expected_revision):
    if (original.consumer, original.binding, original.revision) != (
        consumer,
        binding,
        expected_revision + 1,
    ):
        raise IdempotencyConflict("Knowledge index route command was reused with different input")
    return original


def _check_revision(latest, expected_revision):
    current_revision = latest.revision if latest else 0
    if current_revision != expected_revision:
        raise IdempotencyConflict("Knowledge index route revision has changed")


def _check_candidate(candidate, binding, head):
    if candidate is None or not candidate[0]:
        raise DefinitionMismatch("Knowledge index routing requires a complete routable baseline")
    _, current_binding, position = candidate
    if current_binding != binding:
        raise DefinitionMismatch("Knowledge index route candidate binding does not match")
    if position < head:
        raise KnowledgeIndexNotCaughtUp(position, head)
    if position != head:
        raise DefinitionMismatch("Knowledge index checkpoint exceeds the source feed head")


def memory_index_route(store, scope, namespace, route):
    key = _route_key(scope, namespace, route)
    with store._lock:
        history = store._index_routes.get(key, ())
        return history[-1] if history else None


def memory_promote_index_route(
    store, scope, namespace, route, *, consumer, binding, expected_revision, command_id
):
    key = _promotion_key(scope, namespace, route, consumer, binding, expected_revision, command_id)
    prefix, candidate_key = key[:3], (*key[:3], consumer)
    with store._lock:
        history = store._index_routes.get(key, ())
        for original in history:
            if original.command_id == command_id:
                return _replay(original, consumer, binding, expected_revision)
        _check_revision(history[-1] if history else None, expected_revision)
        baseline = store._index_bootstraps.get(candidate_key)
        checkpoint = store._index_checkpoints.get(candidate_key)
        candidate = None
        if (
            candidate_key in store._index_routable
            and baseline is not None
            and checkpoint is not None
        ):
            candidate = (baseline[3], *checkpoint)
        feed = store._changes.get(prefix, ())
        head = feed[-1].sequence if feed else 0
        _check_candidate(candidate, binding, head)
        memory_check_readers(store, key, consumer, binding)
        receipt = KnowledgeIndexRoute(
            scope, namespace, route, expected_revision + 1, command_id, consumer, binding, head
        )
        store._index_routes.setdefault(key, []).append(receipt)
        return receipt


def _queries(postgres):
    prefix, m = ("ralf_", "%s") if postgres else ("", "?")
    scope = _partition_sql(m)
    key = f"{scope} AND route_name={m}"
    routes = prefix + "knowledge_index_routes"
    select = f"SELECT revision,command_id,consumer,binding,sequence FROM {routes} WHERE {key}"
    columns = "workspace,principal,namespace,consumer"
    locked = " FOR UPDATE OF c" if postgres else ""
    return {
        "read": select + " ORDER BY revision DESC LIMIT 1",
        "replay": select + f" AND command_id={m}",
        "head": f"SELECT COALESCE(MAX(sequence),0) FROM {prefix}knowledge_changes WHERE {scope}",
        "candidate": (
            f"SELECT b.complete,c.binding,c.sequence FROM {prefix}knowledge_index_checkpoints c "
            f"JOIN {prefix}knowledge_index_bootstraps b USING ({columns}) "
            f"JOIN {prefix}knowledge_index_routable r USING ({columns}) "
            f"WHERE {scope} AND consumer={m}" + locked
        ),
        "commit": f"INSERT INTO {routes} VALUES ({','.join([m] * 9)})",
    }


_SQLITE = _queries(False)
_POSTGRES = _queries(True)


def _from_row(scope, namespace, route, row):
    return KnowledgeIndexRoute(scope, namespace, route, *row) if row else None


def sqlite_index_route(store, scope, namespace, route):
    key = _route_key(scope, namespace, route)
    store.store._assert_file_identity()
    row = store.store.conn.execute(_SQLITE["read"], key).fetchone()
    return _from_row(scope, namespace, route, row)


def sqlite_promote_index_route(
    store, scope, namespace, route, *, consumer, binding, expected_revision, command_id
):
    key = _promotion_key(scope, namespace, route, consumer, binding, expected_revision, command_id)
    prefix = key[:3]
    conn = store.store.conn
    if conn.in_transaction:
        raise ValidationError("Knowledge index routing must own its transaction boundary")
    with store.store.transaction():
        original = conn.execute(_SQLITE["replay"], (*key, command_id)).fetchone()
        if original is not None:
            return _replay(
                _from_row(scope, namespace, route, original), consumer, binding, expected_revision
            )
        latest = conn.execute(_SQLITE["read"], key).fetchone()
        _check_revision(_from_row(scope, namespace, route, latest), expected_revision)
        candidate = conn.execute(_SQLITE["candidate"], (*prefix, consumer)).fetchone()
        (head,) = conn.execute(_SQLITE["head"], prefix).fetchone()
        _check_candidate(candidate, binding, head)
        sqlite_check_readers(conn, key, consumer, binding)
        row = (expected_revision + 1, command_id, consumer, binding, head)
        conn.execute(_SQLITE["commit"], (*key, *row))
        return _from_row(scope, namespace, route, row)


async def postgres_index_route(store, scope, namespace, route):
    key = _route_key(scope, namespace, route)
    async with store._transaction():
        row = await store._execute(_POSTGRES["read"], key, fetch="one")
        return _from_row(scope, namespace, route, row)


async def postgres_promote_index_route(
    store, scope, namespace, route, *, consumer, binding, expected_revision, command_id
):
    key = _promotion_key(scope, namespace, route, consumer, binding, expected_revision, command_id)
    prefix = key[:3]
    async with store._transaction(feed_partition_lock(prefix)):
        original = await store._execute(_POSTGRES["replay"], (*key, command_id), fetch="one")
        if original is not None:
            return _replay(
                _from_row(scope, namespace, route, original), consumer, binding, expected_revision
            )
        latest = await store._execute(_POSTGRES["read"], key, fetch="one")
        _check_revision(_from_row(scope, namespace, route, latest), expected_revision)
        candidate = await store._execute(_POSTGRES["candidate"], (*prefix, consumer), fetch="one")
        (head,) = await store._execute(_POSTGRES["head"], prefix, fetch="one")
        _check_candidate(candidate, binding, head)
        await postgres_check_readers(store, key, consumer, binding)
        row = (expected_revision + 1, command_id, consumer, binding, head)
        await store._execute(_POSTGRES["commit"], (*key, *row))
        return _from_row(scope, namespace, route, row)


class RoutedVectorRetriever:
    """Resolve one committed route per search while validating sources in the original store."""

    def __init__(self, store, targets: Mapping[str, VectorRetriever], *, route="default"):
        self._route = _name(route, "Knowledge index route name")
        if not isinstance(targets, Mapping) or not targets:
            raise ValidationError("Knowledge index routing requires a nonempty target catalog")
        ports = ("knowledge_index_route", "promote_knowledge_index_route", "get_chunk")
        if not all(callable(getattr(store, name, None)) for name in ports):
            raise ValidationError("Knowledge store must implement index routing and source reads")
        self.store = self._store = store
        self._source = _store_identity(store)
        optional_ports = (
            "knowledge_index_retirement",
            "retire_knowledge_index_route",
            "knowledge_index_reader",
        )
        self._ports = _method_bindings(
            store,
            (*ports, *(name for name in optional_ports if callable(getattr(store, name, None)))),
        )
        self._targets = {}
        for consumer, retriever in targets.items():
            _name(consumer, "Knowledge index consumer")
            if not isinstance(retriever, VectorRetriever) or retriever.store is not store:
                raise ValidationError(
                    "Knowledge index targets must use the router's knowledge store"
                )
            captured = retriever._capture()
            binding = retriever._checkpoint_binding(captured)
            self._targets[consumer] = (
                retriever,
                captured,
                binding,
                _method_bindings(retriever, ("retrieve",)),
            )

    def _check(self):
        if self.store is not self._store or _store_identity(self.store) != self._source:
            raise DefinitionMismatch("Knowledge index router source changed")
        _check_method_bindings(self.store, self._ports)

    def _target(self, consumer):
        _name(consumer, "Knowledge index consumer")
        selected = self._targets.get(consumer)
        if selected is None:
            raise DefinitionMismatch("Knowledge index consumer is unavailable in this router")
        retriever, captured, binding, operations = selected
        retriever._check(captured)
        _check_method_bindings(retriever, operations)
        if retriever._checkpoint_binding(captured) != binding:
            raise DefinitionMismatch("Knowledge index route target changed")
        return retriever, binding

    @property
    def identity(self):
        self._check()
        targets = {name: self._target(name)[0].identity for name in sorted(self._targets)}
        return {
            "kind": "routed-vector-retriever",
            "version": "1",
            "route": self._route,
            "source": copy.deepcopy(self._source),
            "targets": targets,
        }

    def _validate_route(self, route, scope, namespace):
        if type(route) is not KnowledgeIndexRoute or (
            route.scope,
            route.namespace,
            route.route,
        ) != (scope, namespace, self._route):
            raise DefinitionMismatch("Knowledge index store returned a different route")
        return route

    async def current_route(self, scope, namespace) -> KnowledgeIndexRoute | None:
        self._check()
        _route_key(scope, namespace, self._route)
        route = await memory_call(self.store.knowledge_index_route, scope, namespace, self._route)
        self._check()
        return self._validate_route(route, scope, namespace) if route is not None else None

    async def promote(
        self, scope, namespace, *, consumer, expected_revision, command_id
    ) -> KnowledgeIndexRoute:
        """Atomically adopt a caught-up target and retain the command's original receipt."""
        self._check()
        _, binding = self._target(consumer)
        _promotion_key(
            scope, namespace, self._route, consumer, binding, expected_revision, command_id
        )
        receipt = await memory_call(
            self.store.promote_knowledge_index_route,
            scope,
            namespace,
            self._route,
            consumer=consumer,
            binding=binding,
            expected_revision=expected_revision,
            command_id=command_id,
        )
        self._check()
        self._target(consumer)
        receipt = self._validate_route(receipt, scope, namespace)
        if receipt.command_id != command_id:
            raise DefinitionMismatch("Knowledge index store returned a different promotion command")
        return _replay(receipt, consumer, binding, expected_revision)

    @staticmethod
    def _validate_retirement(receipt, scope, namespace, consumer, binding=None):
        from .knowledge_index_retirement import KnowledgeIndexRetirement

        if (
            type(receipt) is not KnowledgeIndexRetirement
            or (receipt.scope, receipt.namespace, receipt.consumer) != (scope, namespace, consumer)
            or (binding is not None and receipt.binding != binding)
        ):
            raise DefinitionMismatch("Knowledge index store returned a different retirement")
        return receipt

    async def retirement(self, scope, namespace, *, consumer) -> KnowledgeIndexRetirement | None:
        """Look up a receipt even after the host removes the target from its catalog."""
        self._check()
        _scope(scope, namespace)
        _name(consumer, "Knowledge index consumer")
        if "knowledge_index_retirement" not in self._ports:
            raise ValidationError("Knowledge index store does not provide retirement")
        receipt = await memory_call(
            self.store.knowledge_index_retirement, scope, namespace, consumer
        )
        self._check()
        if receipt is None:
            return None
        return self._validate_retirement(receipt, scope, namespace, consumer)

    async def retire(
        self, scope, namespace, *, consumer, expected_revision, command_id
    ) -> KnowledgeIndexRetirement:
        """Retire a completed target after all routes and live leases release it."""
        from .knowledge_index_retirement import _replay_retirement

        self._check()
        _, binding = self._target(consumer)
        _promotion_key(
            scope, namespace, self._route, consumer, binding, expected_revision, command_id
        )
        if "retire_knowledge_index_route" not in self._ports:
            raise ValidationError("Knowledge index store does not provide retirement")
        receipt = await memory_call(
            self.store.retire_knowledge_index_route,
            scope,
            namespace,
            self._route,
            consumer=consumer,
            binding=binding,
            expected_revision=expected_revision,
            command_id=command_id,
        )
        self._check()
        self._target(consumer)
        receipt = self._validate_retirement(receipt, scope, namespace, consumer, binding)
        if (receipt.route, receipt.command_id) != (self._route, command_id):
            raise DefinitionMismatch(
                "Knowledge index store returned a different retirement command"
            )
        return _replay_retirement(receipt, consumer, binding, expected_revision)

    def _reader_catalog(self):
        self._check()
        return {consumer: self._target(consumer)[1] for consumer in self._targets}

    async def _reader_operation(self, scope, namespace, operation, **options):
        self._check()
        _route_key(scope, namespace, self._route)
        if "knowledge_index_reader" not in self._ports:
            raise ValidationError("Knowledge index store does not provide reader admission")
        result = await memory_call(
            self.store.knowledge_index_reader,
            scope,
            namespace,
            self._route,
            operation=operation,
            **options,
        )
        self._check()
        if operation == "select" and result is not None:
            return self._validate_route(result, scope, namespace)
        return result

    async def configure_readers(self, scope, namespace, *, readers):
        """Declare the reader slots required for future promotions of this route."""
        names = _reader_names(readers)
        configured = await self._reader_operation(scope, namespace, "configure", readers=names)
        if configured != names:
            raise DefinitionMismatch("Knowledge index store returned a different reader policy")
        return configured

    def reader(self, scope, namespace, *, reader_id, lease_seconds=30):
        """Open a scoped reader that renews its lease while the context is active."""
        return open_index_reader(self, scope, namespace, reader_id, lease_seconds)

    async def retrieve(self, scope, namespace, query):
        if "knowledge_index_reader" in self._ports:
            route = await self._reader_operation(scope, namespace, "select")
        else:
            route = await self.current_route(scope, namespace)
        return await self._retrieve_route(scope, namespace, query, route)

    async def _retrieve_route(self, scope, namespace, query, route):
        if route is None:
            raise NotFound("Knowledge index route is not configured")
        target, binding = self._target(route.consumer)
        if binding != route.binding:
            raise DefinitionMismatch("Routed knowledge index binding does not match this catalog")
        result = await target.retrieve(scope, namespace, query)
        self._check()
        self._target(route.consumer)
        return result

    async def validate(self, scope, namespace, items):
        _scope(scope, namespace)
        self._check()
        await _validate_chunks(self.store, scope, namespace, tuple(items), check=self._check)
        self._check()
