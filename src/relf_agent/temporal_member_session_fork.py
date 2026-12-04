"""Read settled member pages from their original Temporal Histories."""

import asyncio
import json

from .errors import DefinitionMismatch, ValidationError
from .session_types import SessionRef
from .temporal_deployment_admission import _exact
from .temporal_session_data_state import validate_page, validate_snapshot
from .temporal_session_topology import seal_member_address
from .types import RUN_TERMINAL_STATES, canonical, digest

MEMBER_RECALL = "checkpoint_member_recall"
PUBLIC_PROTOCOL = "deployment_session_member_checkpoint_protocol"
QUERY = "session_checkpoint_members"


def supported(manifest):
    return "session_tree_protocol" in manifest and (
        "deployment_admission_protocol" not in manifest
        or type(manifest.get(PUBLIC_PROTOCOL)) is int
        and manifest[PUBLIC_PROTOCOL] == 1
    )


def _refuse():
    raise DefinitionMismatch("Member checkpoint differs from its original Session or dataset")


def _dataset(manifest, registration):
    physical = registration.get("physical")
    if type(physical) is not dict or not physical:
        _refuse()
    value = manifest["session_save_protocol"]["dataset_ids"].get(digest(physical))
    if type(value) is not str:
        _refuse()
    return value


def _owner(entry):
    ref = SessionRef.from_dict(entry["session_ref"])
    return ref.key, ref.binding_revision, entry["evidence"]["address"], entry["dataset_id"]


def validate_recall(entries, manifest, scope, destination, path):
    from .temporal_graph_fork import MAX_SOURCE_BYTES

    if (
        not supported(manifest)
        or type(entries) is not list
        or len(canonical(entries).encode("utf-8")) > MAX_SOURCE_BYTES
    ):
        _refuse()
    seen = set()
    for entry in entries:
        _exact(
            entry,
            {"session_ref", "path", "definition_digest", "registration", "dataset_id", "evidence"},
        )
        ref = SessionRef.from_dict(entry["session_ref"])
        registration, evidence, member_path = (
            entry["registration"],
            entry["evidence"],
            entry["path"],
        )
        _exact(
            registration,
            {"version", "identity", "physical", "port", "query", "namespace", "receipt_version"},
        )
        _exact(
            evidence,
            {
                "version",
                "scope",
                "run_id",
                "node",
                "registration_digest",
                "address",
                "query",
                "page",
                "revision",
            },
        )
        if (
            ref.key == destination
            or (ref.key.workspace, ref.key.principal) != (scope["workspace"], scope["principal"])
            or ref.key.resource_id != destination.resource_id
            or ref.key.namespace != destination.namespace
            or ref.coordination_ref
            != digest(["temporal-session-coordination-v1", ref.key.resource_id, scope])
            or type(member_path) is not list
            or member_path[: len(path)] != path
            or type(registration) is not dict
            or entry["dataset_id"] != _dataset(manifest, registration)
            or type(evidence["version"]) is not int
            or evidence["version"] != 1
            or evidence["scope"] != scope
            or type(evidence["node"]) is not int
            or evidence["node"] < 0
            or type(evidence["run_id"]) is not str
            or not evidence["run_id"]
            or evidence["registration_digest"] != digest(registration)
            or type(evidence["query"]) is not dict
            or type(registration.get("query")) is not dict
        ):
            _refuse()
        query, policy = evidence["query"], registration["query"]
        if (
            type(query.get("max_chars")) is not int
            or type(policy.get("max_chars")) is not int
            or query["max_chars"] > policy["max_chars"]
            or {**query, "max_chars": policy["max_chars"]} != policy
        ):
            _refuse()
        seal_member_address(
            ref,
            member_path,
            entry["definition_digest"],
            evidence["address"],
            namespace=registration["namespace"],
        )
        validate_page(evidence, query)
        identity = _owner(entry)
        if identity in seen:
            _refuse()
        seen.add(identity)


def _pages(state, lineage):
    from .temporal_bindings import effective_manifest, effective_step
    from .temporal_session_tree import execution_fields, member_projection

    pages = []
    for key, snapshot in getattr(state, "session_private_snapshots", {}).items():
        node = int(key)
        projection = member_projection(state.request, state.manifest, state.scope, node)
        descriptor = projection["bindings"]
        selected = effective_manifest(state.manifest, descriptor)
        step = effective_step(
            state.request["definition"]["steps"][node], state.manifest, descriptor
        )
        validate_snapshot(
            snapshot,
            selected,
            {
                "scope": state.scope,
                "run_id": state.run_id,
                "step": step,
                "session_data_node": node,
                **execution_fields(state.request),
            },
        )
        registration = selected["session_data"]
        pages.append(
            {
                "session_ref": lineage["root_turn"]["session_ref"],
                "path": projection["path"],
                "definition_digest": projection["definition_digest"],
                "registration": registration,
                "dataset_id": _dataset(state.manifest, registration),
                "evidence": snapshot["session_data"],
            }
        )
    return pages


def project(state, request, info):
    from .temporal_graph_fork import MAX_SOURCE_BYTES

    _exact(
        request,
        {"scope", "kind", "root_run_id", "manifest_digest", "parent", "request_digest"},
    )
    state.authorize(request["scope"])
    lineage = state.request.get("session_lineage", {})
    parent = None if info.parent is None else [info.parent.workflow_id, info.parent.run_id]
    if (
        request["kind"] != QUERY
        or not supported(state.manifest)
        or state.state not in RUN_TERMINAL_STATES
        or not state.quiescent
        or info.workflow_id != state.run_id
        or info.run_id != state.epoch
        or info.run_id != info.first_execution_run_id
        or info.run_id != info.original_execution_run_id
        or lineage.get("root_run_id") != request["root_run_id"]
        or request["manifest_digest"] != digest(state.manifest)
        or request["parent"] != parent
        or request["request_digest"] is not None
        and request["request_digest"] != digest(state.request)
    ):
        _refuse()
    children = [
        {"run_id": child["run_id"], "request_digest": digest(child["request"])}
        for child in getattr(state, "children", ())
        if child.get("dispatch_started") and "session_lineage" in child["request"]
    ]
    value = {
        "epoch": info.run_id,
        "children": children,
        "pages": _pages(state, lineage),
    }
    body = canonical(value).encode("utf-8")
    if len(body) > MAX_SOURCE_BYTES:
        raise ValidationError("Member checkpoint exceeds the original capsule byte limit")
    return body


def _accept(pages, entry):
    identity = _owner(entry)
    previous = pages.get(identity)
    if previous is None or entry["evidence"]["revision"] < previous["evidence"]["revision"]:
        pages[identity] = entry
    elif (
        entry["evidence"]["revision"] == previous["evidence"]["revision"]
        and entry["evidence"]["page"] != previous["evidence"]["page"]
    ):
        _refuse()


async def collect(engine, source, manifest, parent):
    """Traverse immutable original child intents with bounded concurrent SDK reads."""
    from .temporal_graph_fork import MAX_SOURCE_BYTES

    root = source["provenance"]["source_run_id"]
    identity = {"root_run_id": root, "manifest_digest": digest(manifest)}

    async def read(item):
        run_id, parent, request_digest = item
        raw = await engine._view(
            run_id,
            QUERY,
            _query=QUERY,
            _execution_epoch=source["epoch"] if run_id == root else None,
            parent=parent,
            request_digest=request_digest,
            **identity,
        )
        if type(raw) is not bytes or len(raw) > MAX_SOURCE_BYTES:
            _refuse()
        value = json.loads(raw)
        _exact(value, {"epoch", "children", "pages"})
        return value

    pending, seen, pages = [(root, parent, None)], {root}, {}
    while pending:
        batch, pending = pending[:16], pending[16:]
        results = await asyncio.gather(*(read(item) for item in batch), return_exceptions=True)
        for (run_id, _, _), value in zip(batch, results, strict=True):
            if isinstance(value, BaseException):
                raise value
            for entry in value["pages"]:
                _accept(pages, entry)
            for child in value["children"]:
                target = child["run_id"]
                if target in seen or len(seen) >= 4096:
                    raise ValidationError("Member checkpoint descendants exceed original bounds")
                seen.add(target)
                pending.append((target, [run_id, value["epoch"]], child["request_digest"]))
        if len(canonical(list(pages.values())).encode("utf-8")) > MAX_SOURCE_BYTES:
            raise ValidationError("Member recall exceeds the original capsule byte limit")
    return [
        *source["request"]["session_lineage"].get(MEMBER_RECALL, []),
        *(page for page in pages.values() if page["evidence"]["page"]["items"]),
    ]


def references(request):
    from .temporal_bindings import effective_manifest
    from .temporal_session_tree import member_projection

    lineage = request.get("session_lineage", {})
    entries, node = lineage.get(MEMBER_RECALL), request.get("session_data_node")
    if not entries or type(node) is not int:
        return []
    manifest = lineage["root_binding"]["manifest"]
    ref = SessionRef.from_dict(lineage["root_turn"]["session_ref"])
    scope = {"workspace": ref.key.workspace, "principal": ref.key.principal}
    declaration = request.get("session_declaration", request)
    projection = member_projection(
        {**declaration, "session_lineage": lineage}, manifest, scope, node
    )
    registration = effective_manifest(manifest, projection["bindings"]).get("session_data")
    if registration is None:
        return []
    references = []
    for entry in entries:
        if (
            entry["path"] == projection["path"]
            and entry["definition_digest"] == projection["definition_digest"]
            and entry["registration"] == registration
        ):
            evidence = entry["evidence"]
            references.append(
                {
                    "key": "session:checkpoint-member:" + digest([scope, evidence["address"]]),
                    "version": evidence["revision"],
                    "session": evidence["page"]["items"],
                    "source_digest": digest(evidence),
                }
            )
    return references
