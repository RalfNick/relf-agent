"""Absolute-deadline admission for scoped Runs and Session Turns."""

from dataclasses import asdict

from .errors import NotFound, ValidationError
from .local_deadlines import epoch
from .temporal_state import WORKFLOW_NAME, text, validate_request
from .types import CommandReceipt, RunHandle, digest, submission_request

WORKFLOW = "ralf.temporal.deadline-run.v1"
CHILD_WORKFLOW = "ralf.temporal.deadline-child.v1"
PARENT_WORKFLOW = "ralf.temporal.deadline-parent.v1"
PARENT_KINDS = frozenset({"graph", "team", "dynamic"})
PARENT_PROOF = "deadline_parent"
PUBLIC_MARKER = "deployment_absolute_deadline"
PUBLIC_PROTOCOL = "deployment_absolute_deadline_protocol"
TURN_COMMAND = "submit_deadline"
TURN_UPDATE = "submit_deadline_v2"
PUBLIC_TURN_UPDATE = "submit_deployment_deadline"
CODING_START = "coding_deadline_request_v1"


def supported(manifest):
    return not any(
        field in manifest
        for field in (
            "deployment_admission_protocol",
            "coding_execution_protocol",
            "coding_composition_protocol",
        )
    )


def _public_session(manifest):
    return all(
        type(manifest.get(name)) is int and manifest[name] == 1
        for name in ("session_deployment_protocol", "session_protocol")
    )


def coding_publication(manifest):
    protocol = manifest.get("deployment_admission_protocol")
    return (
        type(protocol) is dict
        and type(protocol.get("version")) is int
        and (protocol["version"] == 3 or protocol["version"] == 4 and _public_session(manifest))
        and coding_binding_supported(manifest)
    )


def public_supported(manifest):
    protocol = manifest.get("deployment_admission_protocol", {})
    if (
        type(manifest.get(PUBLIC_PROTOCOL)) is not int
        or manifest[PUBLIC_PROTOCOL] != 1
        or type(protocol) is not dict
        or type(protocol.get("version")) is not int
    ):
        return False
    return coding_publication(manifest) or (
        (protocol["version"] == 2 or protocol["version"] == 4 and _public_session(manifest))
        and "coding_execution_protocol" not in manifest
        and "coding_composition_protocol" not in manifest
    )


def coding_binding_supported(manifest):
    protocol = manifest.get("binding_protocol")
    composition = manifest.get("coding_composition_protocol")
    return (
        type(protocol) is int
        and "coding_execution_protocol" in manifest
        and (
            protocol == 22
            and "coding_composition_protocol" not in manifest
            or protocol == 23
            and type(composition) is dict
            and type(composition.get("version")) is int
            and composition["version"] == 7
        )
    )


def coding_supported(manifest):
    if "deployment_admission_protocol" in manifest:
        return public_supported(manifest) and coding_publication(manifest)
    return coding_binding_supported(manifest)


def registered(manifest, *, public=False, coding=False):
    if public:
        selected = public_supported(manifest)
    elif coding:
        selected = coding_supported(manifest)
    else:
        selected = supported(manifest)
    if not selected:
        return False
    try:
        from temporalio.plugin import SimplePlugin  # noqa: F401 -- optional Worker registration API
    except ImportError:
        return False
    return True


def workflow_name(kind, *, inherited=False):
    if kind in PARENT_KINDS:
        return PARENT_WORKFLOW
    return CHILD_WORKFLOW if inherited else WORKFLOW


def coding_workflow_name(kind):
    from .temporal_parent_state import PARENT_WORKFLOW_NAME

    return PARENT_WORKFLOW_NAME if kind in PARENT_KINDS else WORKFLOW_NAME


def parent_proof(run_id, execution_epoch):
    return {"run_id": run_id, "execution_epoch": execution_epoch}


def validate(request, manifest, *, session_turn=False, composite_session=False):
    from .temporal_node_protocol import MARKER

    kind = request["definition"]["kind"]
    inherited = PARENT_PROOF in request
    valid_kind = (
        kind in {"agent", "sequence"}
        or kind in PARENT_KINDS
        and "orchestration" in manifest
        and (not session_turn or composite_session)
        or kind == "executor"
        and inherited
        and not session_turn
    )
    public = PUBLIC_MARKER in request
    public_session = (
        public and manifest.get("deployment_admission_protocol", {}).get("version") == 4
    )
    coding = coding_supported(manifest)
    valid_coding = (
        public == ("deployment_admission_protocol" in manifest)
        and (not session_turn or public_session)
        and (
            kind in {"agent", "sequence"}
            and not inherited
            or manifest.get("binding_protocol") == 23
            and kind in PARENT_KINDS | {"agent", "sequence"}
        )
    )
    selected = public_supported(manifest) if public else supported(manifest) or coding
    if not valid_kind or not selected or coding and not valid_coding:
        raise ValidationError("Absolute deadlines require their registered Run definition")
    required = {"deadline_at", "definition", "input", "budget", "session_id"}
    optional = {"agent_bindings", "vision_images"}
    if public:
        if (
            session_turn != (public_session and not inherited)
            or type(request[PUBLIC_MARKER]) is not int
            or request[PUBLIC_MARKER] != 1
        ):
            raise ValidationError("Public deadline does not match its original Run publication")
        required.add(PUBLIC_MARKER)
    if inherited:
        required.add(PARENT_PROOF)
        if coding:
            required.add("coding_parent")
        if kind == "executor":
            required.add(MARKER)
        proof = request[PARENT_PROOF]
        if type(proof) is not dict or set(proof) != {"run_id", "execution_epoch"}:
            raise ValidationError("Deadline requires its exact original parent identity")
        text(proof["run_id"], "Deadline parent Run")
        text(proof["execution_epoch"], "Deadline parent execution epoch")
        if public_session or not public and manifest.get("session_protocol") == 1:
            optional |= {
                "session_history",
                "session_observer",
                "session_native_history",
                "session_lineage",
                "session_root_snapshot",
            }
    if session_turn:
        if inherited or manifest.get("session_protocol") != 1:
            raise ValidationError("Absolute Turn deadline requires its original Session History")
        required |= {"session_turn", "session_history"}
        optional |= {"session_native_history", "session_data_binding"}
        if kind in PARENT_KINDS:
            optional.add("session_lineage")
    if not required <= request.keys() <= required | optional:
        raise ValidationError("Absolute deadline requires its original scoped request")
    epoch(request["deadline_at"])


def public_workflow(request, manifest):
    if PUBLIC_MARKER not in request:
        return None
    validate(request, manifest, session_turn="session_turn" in request, composite_session=True)
    if coding_supported(manifest):
        return coding_workflow_name(request["definition"]["kind"])
    return workflow_name(request["definition"]["kind"], inherited=PARENT_PROOF in request)


def public_start_request_field(request, manifest):
    if PUBLIC_MARKER in request and coding_supported(manifest):
        return CODING_START
    return "request"


def validate_turn_command(request):
    required = {"kind", "scope", "command_id", "session_ref", "input", "budget", "deadline_at"}
    if not required <= request.keys() <= required | {"vision_images"}:
        raise ValidationError("Session deadline requires its exact Turn submission fields")
    epoch(request["deadline_at"])


async def submit(engine, spec, input, *, command_id, budget, deadline_at):
    from .temporal_bindings import normalize_request
    from .temporal_deployment_protocol import public_selected
    from .temporal_managed_context import check_scope

    cutoff = epoch(deadline_at)
    manifest = engine.release
    if public_selected(manifest):
        from .temporal_deployment_submissions import submit as submit_public

        return await submit_public(
            engine, spec, input, command_id=command_id, budget=budget, deadline_at=cutoff
        )
    coding = coding_supported(manifest)
    if not registered(manifest, coding=coding):
        raise ValidationError("Absolute deadlines require their registered scoped Worker release")
    scope = asdict(engine.scope)
    check_scope(manifest, scope)
    text(command_id, "Command ID")
    request = normalize_request(submission_request(spec, input, budget=budget), manifest)
    request["deadline_at"] = cutoff
    validate(request, manifest)

    async def accept():
        return await _submit_scoped(engine, manifest, scope, command_id, request, coding=coding)

    owner = getattr(engine, "_coding_submission_owner", None)
    if coding and owner is not None:
        return await owner.execute(
            accept,
            scope=scope,
            release_digest=digest(manifest),
            request_digest=digest(request),
        )
    return await accept()


async def _submit_scoped(engine, manifest, scope, command_id, request, *, coding):
    from .temporal import _sdk
    from .temporal_bindings import validate_bindings

    run_id = "ralf-temporal-" + digest([scope, command_id])
    await engine._guard("submit", command_id, run_id, request)
    try:
        prior = await engine._view(run_id, "submission", request=request, command_id=command_id)
    except NotFound:
        pass
    else:
        return RunHandle(run_id, CommandReceipt(**prior))

    validate_request(request, manifest, fresh_handoffs=True)
    validate_bindings(request, manifest, scope)
    sdk = _sdk()
    try:
        await engine.client.start_workflow(
            (coding_workflow_name if coding else workflow_name)(request["definition"]["kind"]),
            {
                "scope": scope,
                "command_id": command_id,
                (CODING_START if coding else "request"): request,
                "manifest": manifest,
                "activity_timeout": engine.activity_timeout,
            },
            id=run_id,
            task_queue=engine.task_queue,
            id_reuse_policy=sdk[3].REJECT_DUPLICATE,
            id_conflict_policy=sdk[2].FAIL,
            retry_policy=None,
        )
    except sdk[5]:
        pass
    receipt = await engine._view(run_id, "submission", request=request, command_id=command_id)
    return RunHandle(run_id, CommandReceipt(**receipt))
