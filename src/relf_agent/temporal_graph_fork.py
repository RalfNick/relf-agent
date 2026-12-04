"""Read and authenticate seed values under the original Temporal Workflow address."""

import json
from dataclasses import asdict

from .errors import DefinitionMismatch, NotFound, RalfError, ValidationError
from .local_session_model_history import _uses_session_history
from .record_stream import RECORD_STREAM_KINDS
from .temporal_bindings import request_release_digest
from .temporal_deployment_checkpoint_fork import MARKER, PUBLIC_WORKFLOW
from .temporal_deployment_checkpoint_fork import supported as public_forks
from .types import RUN_TERMINAL_STATES, canonical, digest
from .workflow_fork import (
    USE_SOURCE_INPUT,
    archive_dag,
    checkpoint_seeds,
    has_node_checkpoint,
    read_dag_revision,
)
from .workflow_node_checkpoint import find_view, validate_location

WORKFLOW = "ralf.temporal.graph-fork.v1"
DAG_WORKFLOW = "ralf.temporal.dag-fork.v1"
ACTIVITY = "ralf.temporal.graph-fork-source.v1"
MAX_SOURCE_BYTES = 1024**2


def _supported_release(manifest, *, base=False):
    return (
        (base or "orchestration" in manifest)
        and "deployment_admission_protocol" not in manifest
        and "coding_composition_protocol" not in manifest
        and not _uses_session_history(manifest)
    )


def require_release(manifest):
    from .temporal_session_checkpoint_fork import public_supported

    if not (_supported_release(manifest) or public_forks(manifest) or public_supported(manifest)):
        raise ValidationError("Checkpoint fork requires an independent Temporal graph release")


def _forkable_dag(state):
    return (
        state.kind == "dynamic"
        and state.definition.get("plan_mode") == "dag"
        and state.manifest["orchestration"]["planners"][state.definition["planner"]]
        .get("identity", {})
        .get("kind")
        not in RECORD_STREAM_KINDS
    )


def _root_request(state):
    return state.depth == 0 and not any(
        key in state.request
        for key in ("session_turn", "session_lineage", "session_observer", "vision_images")
    )


def session_source(state):
    from .temporal_external_session_fork import supported as external_supported
    from .temporal_session_checkpoint_fork import supported

    return (
        supported(state.manifest)
        and state.depth == 0
        and "session_turn" in state.request
        and not any(key in state.request for key in ("session_observer", "vision_images"))
        and ("session_data_binding" not in state.request or external_supported(state.manifest))
    )


def archive_source(state):
    if not (
        session_source(state)
        or _root_request(state)
        and (_supported_release(state.manifest) or public_forks(state.manifest))
    ):
        return
    if not _forkable_dag(state):
        return
    if has_node_checkpoint(getattr(state, "_node_checkpoints", {}), state.plan_revision):
        archive = getattr(state, "_dag_fork_sources", None)
        if archive is None:
            archive = state._dag_fork_sources = {}
        archive_dag(archive, state.dag, state.plan_revision, state.release_digest)


def project_source(state, query, info):
    state.authorize(query.get("scope"))
    fields = {"scope", "kind", "node_id", "release_digest"}
    session = query.get("kind") == "session_graph_fork_source"
    if set(query) not in (fields, fields | {"plan_revision"}) or not (
        session or query["kind"] == "graph_fork_source"
    ):
        raise ValidationError("Invalid graph fork source query")
    if not session:
        require_release(state.manifest)
    if (
        state.release_digest != query["release_digest"]
        or info.workflow_id != state.run_id
        or info.run_id != state.epoch
    ):
        raise DefinitionMismatch("Checkpoint differs from the original Temporal release")
    if session:
        if (
            not session_source(state)
            or info.parent is None
            or info.parent.workflow_id != state.request["session_turn"]["coordinator_id"]
        ):
            raise ValidationError("Fork requires an original History-backed Session Turn")
    elif (
        not (_supported_release(state.manifest) or public_forks(state.manifest))
        or not _root_request(state)
        or info.parent is not None
    ):
        raise ValidationError("Fork requires a stateless root graph without images")
    revision = query.get("plan_revision")
    if state.kind == "graph":
        if revision is not None:
            raise ValidationError("Static graph forks do not take a plan revision")
    elif not _forkable_dag(state) or revision is None:
        raise ValidationError("Dynamic DAG forks require the original plan_revision")
    if state.state not in RUN_TERMINAL_STATES or not state.quiescent:
        raise ValidationError("Fork requires a terminal source Run with settled work and effects")
    node_id = query["node_id"]
    validate_location(node_id, revision)
    view = find_view(getattr(state, "_node_checkpoints", {}), node_id, revision)
    dag = (
        state.dag
        if revision is None
        else read_dag_revision(
            state.dag,
            state.plan_revision,
            getattr(state, "_dag_fork_sources", {}),
            revision,
            state.release_digest,
        )
    )
    plan, proposal = dag["plan"], dag["proposal"]
    if any(node.get("compensates") is not None for node in plan["nodes"]):
        raise ValidationError("A checkpoint fork cannot inherit compensation evidence")
    seeds, provenance = checkpoint_seeds(
        plan,
        dag["nodes"],
        view,
        state.run_id,
        state.release_digest,
        node_id,
        proposal=proposal,
        plan_revision=revision,
    )
    request = {
        key: value
        for key, value in state.request.items()
        if key not in {"budget", MARKER, "session_checkpoint_fork"}
    }
    recall = {}
    if session and "session_data_binding" in request:
        from .temporal_external_session_fork import ROOT_RECALL, project

        recall[ROOT_RECALL] = project(state)
    result = canonical(
        {
            "epoch": info.run_id,
            "request": request,
            "base_release": request_release_digest(request, state.manifest),
            "plan": plan,
            "seeds": seeds,
            "provenance": provenance,
            **recall,
            **({"proposal": proposal} if revision is not None else {}),
        }
    ).encode("utf-8")
    if len(result) > MAX_SOURCE_BYTES:
        raise ValidationError("Temporal graph seed exceeds the checkpoint byte limit")
    return result


async def read_source(engine, locator, *, epoch=None, session=False):
    revision = locator.get("plan_revision")
    raw = await engine._view(
        locator["run_id"],
        "session_graph_fork_source" if session else "graph_fork_source",
        _query="graph_fork_source",
        _execution_epoch=epoch,
        node_id=locator["node_id"],
        release_digest=locator["release_digest"],
        **({"plan_revision": revision} if revision is not None else {}),
    )
    value = decode_source(raw, revision, session=session)
    proof = value["provenance"]
    if (
        proof.get("source_run_id") != locator["run_id"]
        or proof.get("source_release_digest") != locator["release_digest"]
        or proof.get("node_id") != locator["node_id"]
        or proof.get("source_plan_revision") != revision
        or (epoch is not None and value["epoch"] != epoch)
    ):
        raise DefinitionMismatch("Temporal graph source response differs from its address")
    return value


def decode_source(raw, revision, *, session=False):
    if type(raw) is not bytes or len(raw) > MAX_SOURCE_BYTES:
        raise DefinitionMismatch("Invalid original Temporal graph source response")
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, ValueError) as exc:
        raise DefinitionMismatch("Invalid original Temporal graph source response") from exc
    fields = {"epoch", "request", "base_release", "plan", "seeds", "provenance"}
    if revision is not None:
        fields.add("proposal")
    if session and type(value) is dict and "session_data_binding" in value.get("request", {}):
        from .temporal_external_session_fork import ROOT_RECALL

        fields.add(ROOT_RECALL)
    if type(value) is not dict or set(value) != fields or type(value["provenance"]) is not dict:
        raise DefinitionMismatch("Temporal graph source requires complete checkpoint evidence")
    return value


def branch_request(source, intent):
    from .schema_validation import validate_workflow_input

    request = {**source["request"], "budget": intent["budget"]}
    if "input" in intent:
        request["input"] = intent["input"]
    validate_workflow_input(request["definition"], request["input"])
    return request


async def submit(
    engine, source_run_id, node_id, *, command_id, release_digest, input, budget, plan_revision=None
):
    from .session_types import sha
    from .temporal import _sdk
    from .temporal_state import text, validate_request
    from .types import CommandReceipt, RunHandle, credits

    if not (_supported_release(engine.release) or public_forks(engine.release)):
        raise ValidationError("Checkpoint fork requires an independent Temporal graph release")
    validate_location(node_id, plan_revision)
    if plan_revision is not None or public_forks(engine.release):
        try:
            from temporalio.plugin import SimplePlugin  # noqa: F401 -- worker capability
        except ImportError as exc:
            raise ValidationError("Temporal DAG forks require SDK Worker plugins") from exc
    text(source_run_id, "Source Run ID")
    text(command_id, "Command ID")
    sha(release_digest)
    credits(budget)
    intent = {
        "source": {"run_id": source_run_id, "node_id": node_id, "release_digest": release_digest},
        "budget": budget,
    }
    if plan_revision is not None:
        intent["source"]["plan_revision"] = plan_revision
    if input is not USE_SOURCE_INPUT:
        intent["input"] = json.loads(canonical(input))
    if public_forks(engine.release):
        from .temporal_deployment_submissions import _submit_request

        return await _submit_request(engine, None, command_id, fork_intent=intent)
    scope = asdict(engine.scope)
    run_id = "ralf-temporal-" + digest([scope, command_id])
    identity = {"graph_fork": intent}
    await engine._guard("submit", command_id, run_id, identity)

    async def receipt():
        value = await engine._view(run_id, "fork_submission", command_id=command_id, intent=intent)
        return RunHandle(run_id, CommandReceipt(**value))

    try:
        return await receipt()
    except NotFound:
        pass
    source = await read_source(engine, intent["source"])
    request = branch_request(source, intent)
    if request_release_digest(request, engine.release) != source["base_release"]:
        raise DefinitionMismatch("The branch requires the original Temporal graph release")
    validate_request(request, engine.release)
    sdk = _sdk()
    try:
        await engine.client.start_workflow(
            DAG_WORKFLOW if plan_revision is not None else WORKFLOW,
            {
                "scope": scope,
                "command_id": command_id,
                "request": request,
                "manifest": engine.release,
                "activity_timeout": engine.activity_timeout,
                "fork": {"intent": intent, "epoch": source["epoch"], "digest": digest(source)},
            },
            id=run_id,
            task_queue=engine.task_queue,
            id_reuse_policy=sdk[3].REJECT_DUPLICATE,
            id_conflict_policy=sdk[2].FAIL,
            retry_policy=None,
        )
    except sdk[5]:
        pass
    return await receipt()


def registered_activity(runtime, client):
    from temporalio import activity

    from .temporal import TemporalEngine
    from .types import Scope

    @activity.defn(name=ACTIVITY)
    async def source(value: dict) -> dict | bytes:
        try:
            info = activity.info()
            from .temporal_session_checkpoint_fork import MARKER as SESSION_FORK

            if SESSION_FORK in value:
                from .temporal_session_activities import namespace_id
                from .temporal_session_checkpoint_fork import (
                    COORDINATOR_WORKFLOW,
                    public_supported,
                    public_target,
                    read_capsule,
                    validate_marker,
                )

                marker = value[SESSION_FORK]
                validate_marker(marker)
                if (
                    info.workflow_type != COORDINATOR_WORKFLOW
                    or info.workflow_namespace != client.namespace
                    or await namespace_id(client) != value["namespace_id"]
                ):
                    raise DefinitionMismatch("Session seed read requires its original coordinator")
                runtime.validate_release(value["manifest"])
                engine = TemporalEngine(
                    client,
                    release=value["manifest"],
                    scope=Scope(**value["scope"]),
                    task_queue=info.task_queue,
                )
                if public_supported(value["manifest"]):
                    target = await public_target(
                        engine, value["namespace_id"], value["checkpoint_command"], marker
                    )
                else:
                    target = await engine._view(
                        engine.command_registry_id,
                        "session_checkpoint_target",
                        _query="session_checkpoint_target",
                        command_id=value["checkpoint_command"],
                        payload_digest=digest(marker["intent"]),
                    )
                if target != info.workflow_id:
                    raise DefinitionMismatch(
                        "Session checkpoint lacks its original command reservation"
                    )
                capsule = await read_capsule(
                    engine,
                    value["namespace_id"],
                    marker["intent"],
                    epoch=marker["epoch"],
                    include_members=marker.get("member_recall") == 1,
                )
                if digest(capsule) != marker["digest"]:
                    raise DefinitionMismatch("Session source changed after branch reservation")
                if public_supported(value["manifest"]):
                    runtime.validate_release(value["manifest"])
                body = canonical(capsule).encode("utf-8")
                if len(body) > MAX_SOURCE_BYTES:
                    raise ValidationError("Session branch exceeds the checkpoint byte limit")
                return body
            fork = value["fork"]
            locator = fork["intent"]["source"]
            dynamic = "plan_revision" in locator
            workflow_type = (
                PUBLIC_WORKFLOW
                if public_forks(value["manifest"])
                else DAG_WORKFLOW
                if dynamic
                else WORKFLOW
            )
            if info.workflow_type != workflow_type or info.workflow_namespace != client.namespace:
                raise DefinitionMismatch("Seed read requires the actual branch Workflow")
            runtime.validate_release(value["manifest"])
            engine = TemporalEngine(
                client,
                release=value["manifest"],
                scope=Scope(**value["scope"]),
                task_queue=info.task_queue,
            )
            original = await read_source(engine, locator, epoch=fork["epoch"])
            if digest(original) != fork["digest"]:
                raise DefinitionMismatch("The original Temporal graph seed changed")
            if dynamic:
                # The preflight byte limit applies to the same UTF-8 encoding
                # that reaches History, including for non-ASCII node results.
                return canonical(original).encode("utf-8")
            return {"ok": True, "source": original}
        except RalfError as exc:
            return {"ok": False, "code": exc.code}

    return source
