"""Session branches use the original coordinator and command registry."""

import json
from dataclasses import asdict

from .errors import DefinitionMismatch, IdempotencyConflict, NotFound, ValidationError
from .local_session_model_history import _uses_session_history
from .session_types import SessionKey, SessionRef, TurnAdmission
from .temporal_bindings import request_release_digest
from .temporal_deployment_admission import _exact, _sha, _text
from .temporal_deployment_checkpoint_fork import validate_intent
from .temporal_external_session_fork import ROOT_RECALL, resource_for_binding, validate_recall
from .temporal_graph_fork import MAX_SOURCE_BYTES, _supported_release, branch_request, read_source
from .temporal_member_session_fork import MEMBER_RECALL
from .temporal_member_session_fork import supported as members_supported
from .temporal_native_session_fork import NATIVE_RECALL, from_source
from .temporal_native_session_fork import PUBLIC_PROTOCOL as NATIVE_PUBLIC_PROTOCOL
from .temporal_native_session_fork import supported as native_supported
from .temporal_native_session_fork import validate_recall as validate_native_recall
from .temporal_session_state import (
    SESSION_WORKFLOW,
    detached,
    validate_history,
    workflow_id,
)
from .types import CommandReceipt, canonical, digest
from .workflow_fork import USE_SOURCE_INPUT

CHILD_WORKFLOW = "ralf.temporal.session-checkpoint.v1"
COORDINATOR_WORKFLOW = "ralf.temporal.session-checkpoint-coordinator.v1"
MARKER = "session_checkpoint_fork"
COMMAND = "session_checkpoint_fork"
PUBLIC_PROTOCOL = "deployment_session_checkpoint_fork_protocol"
INTENT_FIELD = "checkpoint_intent"


def public_supported(manifest):
    deployment = manifest.get("deployment_admission_protocol")
    return (
        type(manifest.get(PUBLIC_PROTOCOL)) is int
        and manifest[PUBLIC_PROTOCOL] == 1
        and type(deployment) is dict
        and deployment.get("version") == 4
        and manifest.get("session_deployment_protocol") == 1
        and "coding_execution_protocol" not in manifest
        and "coding_composition_protocol" not in manifest
        and (native_supported(manifest) or not _uses_session_history(manifest))
        and (NATIVE_PUBLIC_PROTOCOL not in manifest or native_supported(manifest))
    )


def coordinator_type(kind):
    return kind in {SESSION_WORKFLOW, COORDINATOR_WORKFLOW}


def supported(manifest, *, base=False):
    return manifest.get("session_protocol") == 1 and (
        (
            _supported_release(manifest, base=base)
            or public_supported(manifest)
            or "deployment_admission_protocol" not in manifest
            and native_supported(manifest)
        )
        and (base or "orchestration" in manifest)
    )


def _reject():
    raise DefinitionMismatch("Session branch differs from its original checkpoint")


def logical_request(command_id, scope, intent):
    _intent(intent)
    return {"kind": "submit", "scope": scope, "command_id": command_id, INTENT_FIELD: intent}


def _intent(value):
    if type(value) is not dict:
        raise ValidationError("Session branch requires an exact checkpoint intent")
    _text(value.get("session_id"))
    validate_intent({k: v for k, v in value.items() if k != "session_id"})


def checkpoint_marker(capsule, intent):
    source = capsule["source"]
    return {
        "intent": intent,
        "epoch": source["epoch"],
        "digest": digest(capsule),
        **({"member_recall": 1} if MEMBER_RECALL in source else {}),
    }


def validate_marker(marker):
    fields = {"intent", "epoch", "digest"}
    if type(marker) is dict and "member_recall" in marker:
        fields.add("member_recall")
        if type(marker["member_recall"]) is not int or marker["member_recall"] != 1:
            _reject()
    _exact(marker, fields)
    _intent(marker["intent"])
    _text(marker["epoch"])
    _sha(marker["digest"])


def decode_capsule(raw):
    if type(raw) is not bytes or len(raw) > MAX_SOURCE_BYTES:
        _reject()
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeError):
        _reject()
    _exact(value, {"source", "binding"})
    return value


def settled_turn(state, selector, info):
    _exact(selector, {"scope", "kind", "coordinator_epoch", "source_run_id", "turn"})
    if info.run_id != selector["coordinator_epoch"]:
        _reject()
    turn = selector["turn"]
    ref = SessionRef.from_dict(turn["session_ref"])
    binding = state.binding_history.get(ref.binding_revision)
    if binding is None or not supported(binding["manifest"]):
        _reject()
    validate_history(
        {"session_history": [], "session_turn": turn}, binding["manifest"], state.scope
    )
    seq = turn["turn_seq"]
    if ref.key != state.key or seq > len(state.records):
        _reject()
    accepted = state.records[seq - 1]
    entry = TurnAdmission.from_dict(accepted)
    if (
        entry.session != ref
        or entry.turn_id != turn["turn_id"]
        or entry.run.run_id != selector["source_run_id"]
        or entry.run.run_id not in state.started_runs
        or state.active is not None
        and state.active["run_id"] == entry.run.run_id
    ):
        raise ValidationError("Session branch requires the original settled Turn")
    return {"turn": accepted, "binding": detached(binding)}


async def read_capsule(engine, namespace_id, intent, *, epoch=None, include_members=True):
    from .temporal import _sdk
    from .temporal_absolute_deadlines import PARENT_WORKFLOW as DEADLINE_PARENT
    from .temporal_absolute_deadlines import validate as validate_deadline
    from .temporal_parent_state import PARENT_WORKFLOW_NAME

    locator = intent["source"]
    sdk = _sdk()
    try:
        desc = await engine._handle(locator["run_id"], execution_epoch=epoch).describe()
    except sdk[6] as exc:
        if exc.status == sdk[7].NOT_FOUND:
            raise NotFound("Original Session checkpoint Run was not found") from None
        raise
    if (
        desc.id != locator["run_id"]
        or desc.namespace != engine.client.namespace
        or desc.workflow_type not in {PARENT_WORKFLOW_NAME, CHILD_WORKFLOW, DEADLINE_PARENT}
        or desc.run_id != desc.raw_info.first_run_id
        or not desc.parent_id
        or not desc.parent_run_id
        or epoch is not None
        and desc.run_id != epoch
    ):
        _reject()
    source = await read_source(engine, locator, epoch=desc.run_id, session=True)
    turn = source["request"]["session_turn"]
    ref = SessionRef.from_dict(turn["session_ref"])
    if turn["coordinator_id"] != desc.parent_id:
        _reject()
    owner = await engine._handle(desc.parent_id, execution_epoch=desc.parent_run_id).describe()
    if (
        not coordinator_type(owner.workflow_type)
        or owner.namespace != desc.namespace
        or owner.id != desc.parent_id
        or owner.run_id != desc.parent_run_id
        or owner.run_id != owner.raw_info.first_run_id
        or owner.parent_id is not None
    ):
        _reject()
    evidence = await engine._view(
        desc.parent_id,
        "session_checkpoint_turn",
        _execution_epoch=desc.parent_run_id,
        coordinator_epoch=desc.parent_run_id,
        source_run_id=locator["run_id"],
        turn=turn,
    )
    _exact(evidence, {"turn", "binding"})
    if TurnAdmission.from_dict(evidence["turn"]).run.release_digest != locator[
        "release_digest"
    ] or ref.key.resource_id != resource_for_binding(namespace_id, evidence["binding"]):
        _reject()
    manifest = evidence["binding"]["manifest"]
    request = source["request"]
    if desc.workflow_type == DEADLINE_PARENT:
        proof = await engine._view(locator["run_id"], "session_proof", _execution_epoch=desc.run_id)
        original = proof["request"]
        if proof["manifest"] != manifest or request != {
            key: value for key, value in original.items() if key != "budget"
        }:
            _reject()
        validate_deadline(original, manifest, session_turn=True, composite_session=True)
    elif "deadline_at" in request:
        _reject()
    if include_members and members_supported(manifest) and "session_lineage" in source["request"]:
        from .temporal_member_session_fork import collect

        source[MEMBER_RECALL] = await collect(
            engine, source, manifest, [desc.parent_id, desc.parent_run_id]
        )
    return {"source": source, "binding": evidence["binding"]}


def destination(namespace_id, scope, capsule, intent):
    from .schema_validation import validate_workflow_input
    from .temporal_session_state import validate_binding

    source, binding = capsule["source"], capsule["binding"]
    manifest = binding["manifest"]
    validate_binding(binding, scope)
    validate_history(source["request"], manifest, scope)
    ref = SessionRef.from_dict(source["request"]["session_turn"]["session_ref"])
    expected = request_release_digest(source["request"], manifest)
    if (
        not supported(manifest)
        or ref.definition_digest != digest(binding)
        or ref.key.resource_id != resource_for_binding(namespace_id, binding)
        or expected != source["base_release"]
        or expected != intent["source"]["release_digest"]
        or source["request"]["definition"] != binding["request"]["definition"]
        or source["request"].get("agent_bindings") != binding["request"].get("agent_bindings")
    ):
        _reject()
    key = SessionKey(
        **scope,
        resource_id=ref.key.resource_id,
        namespace=ref.key.namespace,
        session_id=intent["session_id"],
    )
    if key == ref.key:
        raise ValidationError("Session branch requires an unused destination Session")
    if ("session_data_binding" in source["request"]) != (ROOT_RECALL in source):
        _reject()
    if ROOT_RECALL in source:
        validate_recall(
            source[ROOT_RECALL], manifest, scope, namespace_id=namespace_id, destination=key
        )
    if MEMBER_RECALL in source:
        from .temporal_member_session_fork import validate_recall as validate_members

        validate_members(source[MEMBER_RECALL], manifest, scope, key, [])
    native = from_source(source["request"])
    if native:
        target = SessionRef(key, ref.coordination_ref, 1, ref.definition_digest)
        validate_native_recall(native, manifest, target)
    change = branch_request(source, intent)
    validate_workflow_input(binding["request"]["definition"], change["input"])
    return key, change["input"]


def install(coordinator, capsule, *, info):
    state, marker = coordinator.state, coordinator.checkpoint_fork
    source, intent = capsule["source"], marker["intent"]
    key, input = destination(state.namespace_id, state.scope, capsule, intent)
    if (
        key != state.key
        or workflow_id(key) != info.workflow_id
        or info.parent is not None
        or info.task_queue != state.binding["task_queue"]
        or capsule["binding"] != state.binding
        or digest(capsule) != marker["digest"]
        or source["epoch"] != marker["epoch"]
    ):
        _reject()
    state.history = detached(source["request"]["session_history"])
    native = from_source(source["request"])
    if native:
        state.checkpoint_native_recall = detached(native)
    if ROOT_RECALL in source:
        state.checkpoint_root_recall = detached(source[ROOT_RECALL])
    if MEMBER_RECALL in source:
        state.checkpoint_member_recall = detached(source[MEMBER_RECALL])
    receipt = state.command(
        {
            "kind": "submit",
            "scope": state.scope,
            "command_id": coordinator.checkpoint_command,
            "session_ref": state.ref.to_dict(),
            "input": input,
            "budget": intent["budget"],
        },
        checkpoint=marker,
    )
    state.active[MARKER] = capsule
    return receipt


def child_seed(state, capsule, namespace_id, info):
    marker = state.request.get(MARKER)
    validate_marker(marker)
    source, binding = capsule["source"], capsule["binding"]
    turn = state.request["session_turn"]
    key, expected_input = destination(namespace_id, state.scope, capsule, marker["intent"])
    if (
        not supported(state.manifest)
        or info.parent is None
        or info.parent.workflow_id != turn["coordinator_id"]
        or SessionRef.from_dict(turn["session_ref"]).key != key
        or turn["turn_seq"] != 1
        or digest(capsule) != marker["digest"]
        or source["epoch"] != marker["epoch"]
        or binding["manifest"] != state.manifest
        or source["base_release"] != state.release_digest
        or source["request"]["session_history"] != state.request["session_history"]
        or source.get(ROOT_RECALL) != state.request.get("session_lineage", {}).get(ROOT_RECALL)
        or (marker.get("member_recall") == 1) != (MEMBER_RECALL in source)
        or source.get(MEMBER_RECALL) != state.request.get("session_lineage", {}).get(MEMBER_RECALL)
        or from_source(source["request"])
        != state.request.get("session_lineage", {}).get(NATIVE_RECALL, [])
        or expected_input != state.request["input"]
        or marker["intent"]["budget"] != state.request["budget"]
        or digest(source["plan"]) != source["provenance"]["plan_digest"]
    ):
        _reject()
    return source


async def submit(
    client,
    ref,
    node_id,
    *,
    command_id,
    session_id,
    budget,
    input=USE_SOURCE_INPUT,
    plan_revision=None,
):
    from .temporal import _sdk
    from .temporal_session_activities import namespace_id

    engine = client.engine
    if not supported(engine.release):
        raise ValidationError("Session branches require a supported Temporal History release")
    _text(command_id)
    source = {"run_id": ref.run_id, "release_digest": ref.release_digest, "node_id": node_id}
    if plan_revision is not None:
        source["plan_revision"] = plan_revision
    intent = {"source": source, "session_id": session_id, "budget": budget}
    if input is not USE_SOURCE_INPUT:
        intent["input"] = detached(input)
    _intent(intent)
    if public_supported(engine.release):
        return await submit_public(client, intent, command_id)
    scope = asdict(engine.scope)
    selector = {"command_id": command_id, "payload_digest": digest(intent)}
    try:
        target = await engine._view(
            engine.command_registry_id,
            "session_checkpoint_target",
            _query="session_checkpoint_target",
            **selector,
        )
    except NotFound:
        target = None
    sdk = _sdk()
    if target is not None:
        try:
            await engine._handle(target).describe()
        except sdk[6] as exc:
            if exc.status != sdk[7].NOT_FOUND:
                raise
        else:
            return await _receipt(engine, target, selector, session_id)
    capsule = await read_capsule(engine, client.namespace_id, intent)
    key, _ = destination(client.namespace_id, scope, capsule, intent)
    binding = capsule["binding"]
    if (
        digest(binding["manifest"]) != digest(engine.release)
        or await namespace_id(engine.client) != client.namespace_id
    ):
        _reject()
    if len(canonical(capsule).encode()) > MAX_SOURCE_BYTES:
        raise ValidationError("Session branch exceeds the checkpoint byte limit")
    target = workflow_id(key)
    await engine._guard(COMMAND, command_id, target, intent)
    try:
        await engine.client.start_workflow(
            COORDINATOR_WORKFLOW,
            {
                "scope": scope,
                "namespace_id": client.namespace_id,
                "session_namespace": key.namespace,
                "session_id": key.session_id,
                "command_id": "ralf-checkpoint-open:" + digest([target, command_id]),
                "checkpoint_command": command_id,
                MARKER: checkpoint_marker(capsule, intent),
                **binding,
            },
            id=target,
            task_queue=binding["task_queue"],
            id_reuse_policy=sdk[3].REJECT_DUPLICATE,
            id_conflict_policy=sdk[2].FAIL,
            retry_policy=None,
        )
    except sdk[5]:
        pass
    return await _receipt(engine, target, selector, session_id)


async def _receipt(engine, target, selector, session_id):
    value = await original_receipt(engine._handle(target), asdict(engine.scope), selector)
    result = CommandReceipt(**value)
    turn = TurnAdmission.from_dict(result.outcome["turn"])
    if (
        result.command_id != selector["command_id"]
        or result.kind != "session_submit"
        or result.apply_state != "applied"
        or turn.turn_seq != 1
        or turn.session.key.session_id != session_id
        or workflow_id(turn.session.key) != target
    ):
        _reject()
    return result, turn


async def original_receipt(handle, scope, selector):
    from .temporal import _raise_code, _sdk

    sdk = _sdk()
    try:
        return await handle.execute_update("checkpoint_fork_receipt", {"scope": scope, **selector})
    except sdk[1] as exc:
        if isinstance(exc.cause, sdk[4]):
            _raise_code(exc.cause.type)
        raise


def public_reservation(registry, request, key, binding, payload, logical, marker):
    """Verify a new branch reservation against the original retired Session root."""
    validate_marker(marker)
    intent = marker["intent"]
    manifest = binding["manifest"]
    expected = logical_request(request["command_id"], request["scope"], intent)
    ref = SessionRef.from_dict(payload["session_ref"])
    if (
        not public_supported(manifest)
        or logical != expected
        or key.session_id != intent["session_id"]
        or key.resource_id != resource_for_binding(registry.namespace["id"], binding)
        or ref.binding_revision != 1
        or payload["budget"] != intent["budget"]
        or "input" in intent
        and payload["input"] != intent["input"]
    ):
        _reject()
    source = intent["source"]
    definition = binding["request"]["definition"]
    dynamic = "plan_revision" in source
    if definition["kind"] != ("dynamic" if dynamic else "graph") or (
        dynamic and definition.get("plan_mode") != "dag"
    ):
        _reject()
    for original_key, retirement in registry.retirements.items():
        root = retirement["root"]
        if (
            retirement["released"] is True
            and root["scope"] == request["scope"]
            and root["run_id"] == source["run_id"]
            and root["execution_epoch"] == marker["epoch"]
            and root["manifest_digest"] == digest(manifest)
        ):
            original = registry.session_roots.get(original_key)
            if original is None:
                break
            original = original["intent"]
            original_ref = SessionRef.from_dict(original["session_ref"])
            original_request = original["submission"]["request"]
            if (
                original_ref.key == key
                or original_ref.key.namespace != key.namespace
                or original["binding"] != binding
                or request_release_digest(original_request, manifest) != source["release_digest"]
                or payload["input"] != intent.get("input", original_request["input"])
            ):
                _reject()
            return
    raise ValidationError("Session branch requires the original retired deployment Turn")


def validate_public_request(request, manifest):
    marker = request[MARKER]
    validate_marker(marker)
    intent = marker["intent"]
    turn = request["session_turn"]
    definition = request["definition"]
    dynamic = "plan_revision" in intent["source"]
    if (
        not public_supported(manifest)
        or turn["turn_seq"] != 1
        or turn["session_ref"]["key"]["session_id"] != intent["session_id"]
        or request["budget"] != intent["budget"]
        or "input" in intent
        and request["input"] != intent["input"]
        or definition["kind"] != ("dynamic" if dynamic else "graph")
        or dynamic
        and definition.get("plan_mode") != "dag"
        or "vision_images" in request
        or "session_native_history" in request
        and not native_supported(manifest)
    ):
        _reject()
    if "session_data_binding" in request:
        from .temporal_external_session_fork import supported as external_supported

        if not external_supported(manifest) or ROOT_RECALL not in request.get(
            "session_lineage", {}
        ):
            _reject()


async def submit_public(client, intent, command_id):
    from .temporal_session_deployment_client import DeploymentSessionClient

    public = DeploymentSessionClient(client)
    context = await public._context()
    logical = logical_request(command_id, context[1], intent)
    saved = await public._find(context, logical)
    duplicate = saved is not None
    if saved is None:
        capsule = await read_capsule(client.engine, client.namespace_id, intent)
        key, input = destination(client.namespace_id, context[1], capsule, intent)
        from .temporal import _sdk

        sdk = _sdk()
        try:
            await client.engine._handle(workflow_id(key)).describe()
        except sdk[6] as exc:
            if exc.status != sdk[7].NOT_FOUND:
                raise
        else:
            raise ValidationError("Session branch requires an unused destination Session")
        binding = capsule["binding"]
        if digest(binding["manifest"]) != digest(client.engine.release):
            _reject()
        if len(canonical(capsule).encode()) > MAX_SOURCE_BYTES:
            raise ValidationError("Session branch exceeds the checkpoint byte limit")
        ref = SessionRef(
            key=key,
            binding_revision=1,
            definition_digest=digest(binding),
            coordination_ref=digest(
                ["temporal-session-coordination-v1", key.resource_id, context[1]]
            ),
        )
        payload = {
            "kind": "submit",
            "scope": context[1],
            "command_id": command_id,
            "session_ref": ref.to_dict(),
            "input": input,
            "budget": intent["budget"],
        }
        marker = checkpoint_marker(capsule, intent)
        saved = await public._reserve(context, logical, key, payload, binding, checkpoint=marker)
    key, _ = public._record(saved, logical)
    receipt = await public._complete(context, logical, saved, create=True)
    receipt = await public._started(context, key, receipt, duplicate=duplicate)
    return receipt, TurnAdmission.from_dict(receipt.outcome["turn"])


async def public_target(engine, namespace_id, command_id, marker):
    from .temporal_session_client import TemporalSessionClient
    from .temporal_session_deployment_client import DeploymentSessionClient

    client = DeploymentSessionClient(TemporalSessionClient(engine, namespace_id))
    context = await client._context(start=False)
    logical = logical_request(command_id, context[1], marker["intent"])
    saved = await client._find(context, logical)
    if saved is None or saved["session_submission"].get(MARKER) != marker:
        _reject()
    return saved["reservation"]["target"]


def registry_target(state, request):
    _exact(request, {"scope", "kind", "command_id", "payload_digest"})
    if state.deployment is not None or request["scope"] != state.scope:
        _reject()
    previous = state.identities.get(request["command_id"])
    if previous is None:
        return None
    if previous["kind"] != COMMAND or previous["payload_digest"] != request["payload_digest"]:
        raise IdempotencyConflict("Session branch command identifies different content")
    return previous["target"]
