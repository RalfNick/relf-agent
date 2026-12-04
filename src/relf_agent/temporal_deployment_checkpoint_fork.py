"""Public deployment fork intent bound to the existing root submission proof."""

from .errors import DefinitionMismatch, IdempotencyConflict, ValidationError
from .local_session_model_history import _uses_session_history
from .temporal_deployment_admission import _detached, _exact, _sha, _text
from .types import credits, digest
from .workflow_node_checkpoint import validate_location

PUBLIC_WORKFLOW = "ralf.temporal.deployment-fork.v1"
MARKER = "deployment_checkpoint_fork"
PROTOCOL = "deployment_checkpoint_fork_protocol"


def supported(manifest):
    version = manifest.get("deployment_admission_protocol", {}).get("version")
    return (
        manifest.get(PROTOCOL) == 1
        and (version == 2 or (version == 3 and "coding_composition_protocol" in manifest))
        and not _uses_session_history(manifest)
    )


def validate_intent(intent):
    fields = {"source", "budget"}
    if type(intent) is not dict or set(intent) not in (fields, fields | {"input"}):
        raise ValidationError("Invalid original deployment fork intent")
    source = intent["source"]
    fields = {"run_id", "node_id", "release_digest"}
    if type(source) is not dict or set(source) not in (fields, fields | {"plan_revision"}):
        raise ValidationError("Invalid original deployment fork source")
    _text(source["run_id"])
    _sha(source["release_digest"])
    if "plan_revision" in source and source["plan_revision"] is None:
        raise ValidationError("Deployment dynamic forks require a plan revision")
    validate_location(source["node_id"], source.get("plan_revision"))
    credits(intent["budget"])


def validate_request(request, manifest):
    if not supported(manifest):
        raise DefinitionMismatch("Deployment fork requires its published protocol")
    fork = request[MARKER]
    _exact(fork, {"version", "intent", "epoch", "digest"})
    _text(fork["epoch"])
    _sha(fork["digest"])
    intent = fork["intent"]
    validate_intent(intent)
    dynamic = "plan_revision" in intent["source"]
    definition = request["definition"]
    if (
        type(fork["version"]) is not int
        or fork["version"] != 1
        or request["budget"] != intent["budget"]
        or ("input" in intent and intent["input"] != request["input"])
        or definition["kind"] != ("dynamic" if dynamic else "graph")
        or (dynamic and definition.get("plan_mode") != "dag")
        or any(
            key in request
            for key in ("session_turn", "session_lineage", "session_observer", "vision_images")
        )
    ):
        raise DefinitionMismatch("Deployment fork differs from its sealed request")
    return fork


def require_retired_source(registry, scope, fork, manifest_digest):
    source_run_id = fork["intent"]["source"]["run_id"]
    for retirement in registry.retirements.values():
        root = retirement["root"]
        if (
            retirement["released"] is True
            and root["scope"] == scope
            and root["run_id"] == source_run_id
            and root["execution_epoch"] == fork["epoch"]
            and root["manifest_digest"] == manifest_digest
        ):
            return
    raise ValidationError("Deployment fork requires its original retired source capacity")


def original_submission(registry, request):
    _exact(request, {"scope", "command_id", "intent", "admission_policy", "namespace"})
    scope = registry._authority(request)
    _text(request["command_id"])
    validate_intent(request["intent"])
    key = digest([scope, request["command_id"]])
    command = registry.commands.get(key)
    if command is None:
        return None
    record = registry.submissions.get(key)
    if (
        command["identity"]["kind"] != "submit"
        or record is None
        or record["submission"]["request"].get(MARKER, {}).get("intent") != request["intent"]
    ):
        raise IdempotencyConflict("Original deployment submission identifies another request")
    submission = record["submission"]
    validate_request(submission["request"], submission["manifest"])
    return _detached(record)


async def prepare_request(engine, intent, manifest):
    from .temporal_bindings import request_release_digest
    from .temporal_graph_fork import branch_request, read_source

    original = await read_source(engine, intent["source"])
    request = branch_request(original, intent)
    if request_release_digest(request, manifest) != original["base_release"]:
        raise DefinitionMismatch("Deployment fork requires the original source release")
    request[MARKER] = {
        "version": 1,
        "intent": intent,
        "epoch": original["epoch"],
        "digest": digest(original),
    }
    validate_request(request, manifest)
    return request


def validate_actual_workflow(proof, actual_type):
    from .temporal_absolute_deadlines import (
        CHILD_WORKFLOW as DEADLINE_CHILD,
    )
    from .temporal_absolute_deadlines import (
        PARENT_PROOF,
        public_workflow,
    )
    from .temporal_absolute_deadlines import (
        PARENT_WORKFLOW as DEADLINE_PARENT,
    )
    from .temporal_absolute_deadlines import (
        WORKFLOW as DEADLINE_ROOT,
    )
    from .temporal_session_checkpoint_fork import CHILD_WORKFLOW, validate_public_request
    from .temporal_session_checkpoint_fork import MARKER as SESSION_MARKER

    deadline_type = public_workflow(proof["request"], proof["manifest"])
    if deadline_type is not None:
        lineage = proof["admission"]["lineage"]
        if actual_type != deadline_type or bool(lineage) != (PARENT_PROOF in proof["request"]):
            raise DefinitionMismatch(
                "Public deadline requires its original Workflow type and ancestry"
            )
    elif actual_type in {DEADLINE_ROOT, DEADLINE_PARENT, DEADLINE_CHILD}:
        raise DefinitionMismatch("Public deadline Workflow lost its original request")

    if SESSION_MARKER in proof["request"]:
        validate_public_request(proof["request"], proof["manifest"])
        if actual_type != CHILD_WORKFLOW or proof["admission"]["lineage"]:
            raise DefinitionMismatch("Session branch requires its registered Workflow type")
    elif actual_type == CHILD_WORKFLOW:
        raise DefinitionMismatch("Session branch lost its sealed intent")
    if MARKER in proof["request"]:
        validate_request(proof["request"], proof["manifest"])
        if actual_type != PUBLIC_WORKFLOW or proof["admission"]["lineage"]:
            raise DefinitionMismatch("Original fork root requires its registered Workflow type")
    elif actual_type == PUBLIC_WORKFLOW:
        raise DefinitionMismatch("Deployment fork Workflow requires the original sealed intent")
