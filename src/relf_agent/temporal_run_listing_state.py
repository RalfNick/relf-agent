"""Read-only Temporal Registry and root Workflow query projections."""

from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .run_listing import STATUS_TIMESTAMP_KEY
from .types import digest


def _is_original(info):
    return info.run_id == info.original_execution_run_id == info.first_execution_run_id


def registry_catalog(state, request, info):
    fields = {"kind", "scope", "run_id"}
    deployment = state.deployment
    if deployment is not None:
        fields |= {"admission_policy", "namespace"}
    if set(request) != fields:
        raise ValidationError("Invalid original Registry task catalog read")
    target = request["run_id"]
    if target is not None and (type(target) is not str or not target or len(target) > 1024):
        raise ValidationError("Invalid task catalog root identity")

    entries = []
    if deployment is None:
        scope = request["scope"]
        if scope != state.scope:
            raise AuthorizationDenied("Registry catalog belongs to another trusted Scope")
        registry_id = "ralf-temporal-commands-" + digest(scope)
        for command_id, identity in state.identities.items():
            if identity["kind"] != "submit" or (
                target is not None and identity["target"] != target
            ):
                continue
            run_id = "ralf-temporal-" + digest([scope, command_id])
            if identity["target"] == run_id:
                entries.append({"run_id": run_id, "execution_epoch": None})
    else:
        scope = deployment._authority(request)
        registry_id = deployment.registry_id
        if info.namespace != deployment.namespace["name"]:
            raise DefinitionMismatch("Task catalog requires the original deployment namespace")
        for record in deployment.submissions.values():
            root = record["reservation"]["root_admission"]
            run_id = root["run_id"]
            if root["scope"] == scope and (target is None or run_id == target):
                entries.append({"run_id": run_id, "execution_epoch": record["execution_epoch"]})

    if info.workflow_id != registry_id or not _is_original(info):
        raise DefinitionMismatch("Task catalog requires the original Registry execution")
    return {"scope": scope, "registry_id": registry_id, "entries": entries}


def workflow_projection(state, request, info):
    projection = request.get("projection")
    fields = {"kind", "scope", "projection"}
    if "session_key" in request:
        fields.add("session_key")
    if projection == "task":
        fields |= {"expected_revision", "include_result"}
    if projection not in {"header", "task"} or set(request) != fields:
        raise ValidationError("Invalid original root listing projection")
    if "session_key" in request:
        turn = state.request.get("session_turn")
        if (
            turn is None
            or info.parent is None
            or info.parent.workflow_id != turn["coordinator_id"]
            or turn["session_ref"]["key"] != request["session_key"]
        ):
            raise DefinitionMismatch("Task listing differs from its original Session Turn")
    elif info.parent is not None:
        return None
    if not _is_original(info) or info.workflow_id != state.run_id:
        raise DefinitionMismatch("Task listing requires the original root execution")
    timing = getattr(state, "run_timing_v1", {})
    stamp = (
        timing.get(STATUS_TIMESTAMP_KEY)
        or timing.get("terminal_at_ns")
        or timing.get("accepted_at_ns")
        or 0
    )
    head = {
        "run_id": state.run_id,
        "execution_epoch": info.run_id,
        "state": state.state,
        "revision": state.revision,
        "timestamp": stamp,
    }
    if projection == "header":
        return head
    revision, include = request["expected_revision"], request["include_result"]
    if type(revision) is not int or revision < 0 or type(include) is not bool:
        raise ValidationError("Invalid original root listing task read")
    if revision != state.revision:
        return {"head": head}
    return {
        "head": head,
        "snapshot": state.snapshot(include_result=include, include_actions=False),
    }
