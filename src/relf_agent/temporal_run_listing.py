"""Discover roots through their Registry and read status from their original Histories."""

import asyncio
from dataclasses import asdict

from .errors import DefinitionMismatch, NotFound, ValidationError
from .run_listing import RootRunPage, RootRunQuery, valid_timestamp
from .run_timing import RUN_STATES

_PARALLEL_READS = 16
_HEAD_FIELDS = {"run_id", "execution_epoch", "revision", "state", "timestamp"}


def _identity(value):
    return type(value) is str and 0 < len(value) <= 1024


async def _catalog(engine, client, scope, registry_id, target):
    from .temporal import _sdk
    from .temporal_deployment_protocol import public_selected
    from .temporal_deployment_submissions import _namespace, _policy, _query, _registry
    from .temporal_state import COMMAND_REGISTRY_CAPACITY

    request = {"kind": "root_run_catalog", "scope": asdict(scope), "run_id": target}
    sdk = _sdk()
    try:
        if public_selected(engine.release):
            policy = _policy(engine)
            namespace = await _namespace(engine, client, request["scope"], policy)
            handle = await _registry(
                engine, client, request["scope"], namespace, policy, start=False
            )
            request.update(namespace=namespace, admission_policy=policy)
        else:
            handle = client.get_workflow_handle(registry_id)
        value = await _query(handle, request)
    except sdk[6] as exc:
        if exc.status == sdk[7].NOT_FOUND:
            return ()
        raise
    if (
        type(value) is not dict
        or set(value) != {"scope", "registry_id", "entries"}
        or value["scope"] != asdict(scope)
        or value["registry_id"] != registry_id
        or type(value["entries"]) is not list
        or len(value["entries"]) > COMMAND_REGISTRY_CAPACITY
    ):
        raise DefinitionMismatch("Task catalog differs from the pinned Registry or Scope")
    entries = {}
    for item in value["entries"]:
        if (
            type(item) is not dict
            or set(item) != {"run_id", "execution_epoch"}
            or not _identity(item["run_id"])
            or item["execution_epoch"] is not None
            and not _identity(item["execution_epoch"])
            or target is not None
            and item["run_id"] != target
            or item["run_id"] in entries
        ):
            raise DefinitionMismatch("Invalid original root in Task catalog")
        entries[item["run_id"]] = item["execution_epoch"]
    return tuple(entries.items())


async def _batches(values, read):
    results = []
    for start in range(0, len(values), _PARALLEL_READS):
        batch = await asyncio.gather(
            *(read(item) for item in values[start : start + _PARALLEL_READS]),
            return_exceptions=True,
        )
        for value in batch:
            if isinstance(value, BaseException):
                raise value
            results.append(value)
    return results


async def _session_catalog(engine, ref):
    from .session_types import TurnAdmission
    from .temporal_state import COMMAND_REGISTRY_CAPACITY

    session = await engine._task_session_client()
    candidates, sequence = [], 0
    while True:
        limit = min(100, COMMAND_REGISTRY_CAPACITY + 1 - len(candidates))
        rows = await session.view(ref, "turns", after=sequence, limit=limit)
        if type(rows) is not list or len(rows) > limit:
            raise DefinitionMismatch("Original Session returned an invalid Turn page")
        for item in rows:
            turn = TurnAdmission.from_dict(item)
            if turn.turn_seq <= sequence or turn.session.key != ref.key:
                raise DefinitionMismatch("Original Session task catalog changed")
            sequence = turn.turn_seq
            candidates.append((turn.run.run_id, None))
        if len(candidates) > COMMAND_REGISTRY_CAPACITY:
            raise ValidationError("Original Session task catalog exceeds its observation bound")
        if len(rows) < limit:
            return tuple(candidates)


async def page(engine, query):
    from .temporal import _snapshot

    if not isinstance(query, RootRunQuery) or engine._closed:
        raise ValidationError("Root Run listing requires an open TemporalEngine and original query")
    client, scope, namespace, registry_id = (
        engine.client,
        engine.scope,
        engine.namespace,
        engine.command_registry_id,
    )

    def verify():
        if (
            engine._closed
            or engine.client is not client
            or engine.scope != scope
            or engine.namespace != namespace
            or client.namespace != namespace
            or engine.command_registry_id != registry_id
        ):
            raise DefinitionMismatch("Task catalog authority changed during observation")

    async def view(run_id, epoch, **request):
        verify()
        if query.session_ref is not None:
            request["session_key"] = query.session_ref.key.to_dict()
        try:
            value = await engine._view(
                run_id, "root_run_listing", _execution_epoch=epoch, **request
            )
        except NotFound:
            value = None
        verify()
        return value

    async def read_head(address):
        run_id, epoch = address
        head = await view(run_id, epoch, projection="header")
        if head is None:
            return None
        if (
            type(head) is not dict
            or set(head) != _HEAD_FIELDS
            or head["run_id"] != run_id
            or not _identity(head["execution_epoch"])
            or epoch is not None
            and head["execution_epoch"] != epoch
            or type(head["revision"]) is not int
            or head["revision"] < 0
            or type(head["state"]) is not str
            or head["state"] not in RUN_STATES
            or not valid_timestamp(head["timestamp"])
        ):
            raise DefinitionMismatch("Task header differs from its original root execution")
        return head

    async def read_detail(head):
        value = await view(
            head["run_id"],
            head["execution_epoch"],
            projection="task",
            expected_revision=head["revision"],
            include_result=query.include_result,
        )
        if value is None:
            return None
        if type(value) is not dict or set(value) not in ({"head"}, {"head", "snapshot"}):
            raise DefinitionMismatch("Invalid original root Task projection")
        if value["head"] != head:
            return None
        if "snapshot" not in value:
            raise DefinitionMismatch("Original root Task projection omitted its snapshot")
        item = _snapshot(value["snapshot"])
        if (
            item.run_id != head["run_id"]
            or item.state != head["state"]
            or item.state_revision != head["revision"]
            or item.consistency != "authoritative"
        ):
            raise DefinitionMismatch("Task snapshot differs from its pinned header")
        return head["timestamp"], item

    def key(head):
        return head["timestamp"], head["run_id"]

    verify()
    if query.states == ():
        return RootRunPage(scope, (), 0)
    for _ in range(2):
        candidates = (
            await _catalog(engine, client, scope, registry_id, query.run_id)
            if query.session_ref is None
            else await _session_catalog(engine, query.session_ref)
        )
        verify()
        headers = await _batches(candidates, read_head)
        matching = [
            head
            for head in headers
            if head is not None
            and (query.states is None or head["state"] in query.states)
            and (
                query.timestamp_after_ns is None
                or head["timestamp"] > 0
                and head["timestamp"] >= query.timestamp_after_ns
            )
        ]
        selected = sorted(
            (head for head in matching if query.before is None or key(head) < query.before),
            key=key,
            reverse=True,
        )[: query.limit]
        entries = await _batches(selected, read_detail)
        if all(entry is not None for entry in entries):
            return RootRunPage(scope, tuple(entries), len(matching))
    raise DefinitionMismatch("Task status changed during both observations")
