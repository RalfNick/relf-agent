"""Bounded original external root recall, separate from the branch's write address."""

from .errors import DefinitionMismatch
from .session_types import SessionRef
from .temporal_session_data_state import validate_page, validate_snapshot
from .temporal_session_identity import data_resource_id
from .temporal_session_state import detached
from .types import canonical, digest

ROOT_RECALL = "checkpoint_root_recall"
PUBLIC_PROTOCOL = "deployment_session_external_checkpoint_protocol"


def external_root(manifest):
    return "session_tree_protocol" in manifest and "session_data" in manifest


def supported(manifest):
    return external_root(manifest) and (
        "deployment_admission_protocol" not in manifest
        or type(manifest.get(PUBLIC_PROTOCOL)) is int
        and manifest[PUBLIC_PROTOCOL] == 1
    )


def resource_for_binding(namespace_id, binding):
    from .temporal_session_identity import selected_source

    manifest = binding["manifest"]
    source = selected_source(binding["request"], manifest)
    if source is not None and not supported(manifest):
        raise DefinitionMismatch("Original publication lacks external Session checkpoint support")
    return data_resource_id(namespace_id, source)


def project(state):
    """Project only the actual root read adopted in the original Run's History."""
    if "session_data_binding" not in state.request:
        return None
    lineage = state.request["session_lineage"]
    snapshot = state.root_session_snapshot
    if not supported(state.manifest) or snapshot is None or state.root_read_request is None:
        raise DefinitionMismatch("The original Turn lacks an adopted external root snapshot")
    validate_snapshot(snapshot, state.manifest, state.root_read_request)
    pages = detached(lineage.get(ROOT_RECALL, []))
    if snapshot["session_data"]["page"]["items"]:
        pages.append(
            {
                "session_ref": detached(lineage["root_turn"]["session_ref"]),
                "registration": detached(state.manifest["session_data"]),
                "evidence": detached(snapshot["session_data"]),
            }
        )
    return pages


def validate_recall(value, manifest, scope, *, namespace_id, destination):
    from .temporal_graph_fork import MAX_SOURCE_BYTES
    from .temporal_session_tree import root_source

    if (
        not supported(manifest)
        or type(value) is not list
        or len(canonical(value).encode("utf-8")) > MAX_SOURCE_BYTES
    ):
        raise DefinitionMismatch("Invalid original external checkpoint recall")
    root = root_source(manifest)
    resource = data_resource_id(namespace_id, root)
    if destination.resource_id != resource or destination.namespace != root["namespace"]:
        raise DefinitionMismatch("External checkpoint lost its original dataset")
    seen = {destination}
    for entry in value:
        if type(entry) is not dict or set(entry) != {"session_ref", "registration", "evidence"}:
            raise DefinitionMismatch("External checkpoint recall requires complete page evidence")
        ref = SessionRef.from_dict(entry["session_ref"])
        registration, evidence = entry["registration"], entry["evidence"]
        if (
            ref.key in seen
            or (ref.key.workspace, ref.key.principal) != (scope["workspace"], scope["principal"])
            or ref.key.resource_id != resource
            or ref.key.namespace != destination.namespace
            or ref.coordination_ref != digest(["temporal-session-coordination-v1", resource, scope])
            or type(registration) is not dict
            or registration.get("physical") != root["physical"]
            or registration.get("namespace") != root["namespace"]
            or type(evidence) is not dict
            or set(evidence)
            != {
                "version",
                "scope",
                "run_id",
                "node",
                "registration_digest",
                "address",
                "query",
                "page",
                "revision",
            }
            or type(evidence["version"]) is not int
            or evidence["version"] != 1
            or type(evidence["run_id"]) is not str
            or not evidence["run_id"]
            or evidence["scope"] != scope
            or evidence["node"] != "root"
            or evidence["address"] != ref.key.storage_key
            or evidence["registration_digest"] != digest(registration)
            or evidence["query"] != registration.get("query")
        ):
            raise DefinitionMismatch("Inherited root page changed its original address or binding")
        seen.add(ref.key)
        validate_page(evidence, evidence["query"])


def references(value):
    result = []
    for entry in value:
        evidence = entry["evidence"]
        result.append(
            {
                "key": "session:checkpoint-root:"
                + digest([evidence["scope"], evidence["address"]]),
                "version": evidence["revision"],
                "session": detached(evidence["page"]["items"]),
                "source_digest": digest(evidence),
            }
        )
    return result
