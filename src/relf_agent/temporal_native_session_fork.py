"""Bounded native publication inherited through the original Session lineage."""

from .errors import DefinitionMismatch, ValidationError
from .session_model_history import validate_native_history_envelope
from .session_types import SessionRef, sha
from .types import canonical

NATIVE_RECALL = "checkpoint_native_recall"
PUBLIC_PROTOCOL = "deployment_session_native_checkpoint_protocol"


def eligible(manifest):
    from .temporal_session_model_history import enabled

    return (
        enabled(manifest)
        and manifest.get("session_protocol") == 1
        and "coding_execution_protocol" not in manifest
        and "coding_composition_protocol" not in manifest
    )


def supported(manifest):
    if not eligible(manifest):
        return False
    deployment = manifest.get("deployment_admission_protocol")
    if deployment is None:
        return PUBLIC_PROTOCOL not in manifest
    return (
        type(deployment) is dict
        and deployment.get("version") == 4
        and manifest.get("session_deployment_protocol") == 1
        and manifest.get("deployment_session_checkpoint_fork_protocol") == 1
        and type(manifest.get(PUBLIC_PROTOCOL)) is int
        and manifest[PUBLIC_PROTOCOL] == 1
    )


def from_source(request):
    native = request.get("session_native_history")
    ancestors = request.get("session_lineage", {}).get(NATIVE_RECALL, [])
    if native is None or not native["published"]:
        return ancestors
    return [*ancestors, {"session_ref": native["session_ref"], "published": native["published"]}]


def validate_recall(entries, manifest, destination):
    from .temporal_graph_fork import MAX_SOURCE_BYTES
    from .temporal_session_model_history import MAX_TURNS

    if (
        not supported(manifest)
        or type(entries) is not list
        or not 0 < len(entries) <= MAX_TURNS
        or len(canonical(entries).encode("utf-8")) > MAX_SOURCE_BYTES
    ):
        raise ValidationError("Native checkpoint recall requires bounded original publication")

    key = destination.key
    seen = {key.session_id}
    for entry in entries:
        if type(entry) is not dict or set(entry) != {"session_ref", "published"}:
            raise ValidationError("Native checkpoint recall requires exact original fields")
        ref = SessionRef.from_dict(entry["session_ref"])
        if (
            ref.key.workspace != key.workspace
            or ref.key.principal != key.principal
            or ref.key.resource_id != key.resource_id
            or ref.key.namespace != key.namespace
            or ref.coordination_ref != destination.coordination_ref
            or ref.definition_digest != destination.definition_digest
            or ref.key.session_id in seen
        ):
            raise DefinitionMismatch("Native checkpoint changed original Session ownership")
        seen.add(ref.key.session_id)
        published = entry["published"]
        if type(published) is not dict or not published:
            raise ValidationError("Native checkpoint requires original published streams")
        for stream, records in published.items():
            sha(stream)
            if type(records) is not list or not 0 < len(records) <= MAX_TURNS:
                raise ValidationError("Native checkpoint requires complete published Turns")
            for record in records:
                validate_native_history_envelope(record, stream=stream)
