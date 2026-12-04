"""Restore an adopted Local DAG revision under an independent Run."""

import copy
from dataclasses import dataclass

from .errors import DefinitionMismatch, ValidationError
from .record_stream import RECORD_STREAM_KINDS
from .types import RUN_TERMINAL_STATES, digest
from .workflow_fork import (
    archive_dag,
    checkpoint_seeds,
    has_node_checkpoint,
    independent_root,
    read_dag_revision,
    reused_dag_results,
)
from .workflow_node_checkpoint import find_view


@dataclass(frozen=True)
class _DAGFork:
    dag: dict
    results: list
    provenance: dict
    base_release: str
    parallel_reads_selected: bool


def _eligible(run):
    from .local_native_session_fork import eligible as native_session_fork
    from .local_session_model_history import _uses_session_history

    definition, manifest = run["definition"], run["manifest"]
    return (
        definition.get("plan_mode") == "dag"
        and independent_root(run)
        and "remote_session_binding" not in run
        and "vision_images" not in run
        and (not _uses_session_history(manifest) or native_session_fork(run))
        and manifest["orchestration"]["planner"].get("kind") not in RECORD_STREAM_KINDS
    )


def archive(run):
    """Keep an executable copy only at retirement, in the original transaction."""
    state = run["orchestration"]
    if not _eligible(run):
        return
    revision = state["plan_revision"]
    if has_node_checkpoint(run.get("node_checkpoints", {}), revision):
        archive_dag(
            run.setdefault("dag_fork_sources", {}), state["dag"], revision, run["release_digest"]
        )


def prepare(engine, source, node_id, release_digest, revision):
    from .capacity_rules import capacity_obligations
    from .local_admission import run_tree
    from .local_parallel_reads import SEQUENCE_PROTOCOL

    if revision is None:
        raise ValidationError("Dynamic DAG forks require the original plan_revision")
    saved_release = source["release_digest"]
    if saved_release != digest(
        {"definition": source["definition"], "manifest": source["manifest"]}
    ) or (release_digest is not None and release_digest != saved_release):
        raise DefinitionMismatch("Checkpoint Run differs from the original release")
    if not _eligible(source):
        raise ValidationError("Fork requires an independent Dynamic DAG")
    if source["state"] not in RUN_TERMINAL_STATES or any(
        capacity_obligations(record)
        or engine._operation_active(identifier)
        or engine.store.budget(identifier)["held"] != 0
        for identifier, record in run_tree(engine, source["id"]).items()
    ):
        raise ValidationError("Fork requires a terminal source Run with settled work and effects")
    engine._check_release(source)
    point = find_view(source.get("node_checkpoints", {}), node_id, revision)
    state = source["orchestration"]
    original = read_dag_revision(
        state.get("dag"),
        state.get("plan_revision"),
        source.get("dag_fork_sources", {}),
        revision,
        saved_release,
    )
    proposal, plan = original["proposal"], original["plan"]
    if any(node.get("compensates") is not None for node in plan["nodes"]):
        raise ValidationError("A checkpoint fork cannot inherit compensation evidence")
    seeds, provenance = checkpoint_seeds(
        plan,
        original["nodes"],
        point,
        source["id"],
        saved_release,
        node_id,
        proposal=proposal,
        plan_revision=revision,
    )
    nodes = {node["id"]: {"state": "pending"} for node in proposal["nodes"]}
    nodes.update(seeds)
    results = reused_dag_results(proposal, seeds, prefix="r0.step.")
    provenance["reused_results_digest"] = digest(results)
    manifest = {key: value for key, value in source["manifest"].items() if key != "dag_fork"}
    base_release = digest({"definition": source["definition"], "manifest": manifest})
    return _DAGFork(
        {"plan": copy.deepcopy(plan), "proposal": copy.deepcopy(proposal), "nodes": nodes},
        results,
        provenance,
        base_release,
        SEQUENCE_PROTOCOL in manifest,
    )


def adopt(run, fork):
    if run["release_digest"] != fork.base_release:
        raise DefinitionMismatch("The branch cannot reconstruct the original DAG release")
    state = run["orchestration"]
    state.update(
        fork=fork.provenance,
        fork_results=fork.results,
        dag=fork.dag,
        proposal=fork.dag["proposal"],
        plan_revision=0,
        stage="execute",
    )
    state["revisions"].append(
        {
            "revision": 0,
            "plan_revision": 0,
            "proposal": state["proposal"],
            "source": "fork",
            "digest": fork.provenance["proposal_digest"],
        }
    )
    run["manifest"]["dag_fork"] = {"version": 1, "digest": digest(fork.provenance)}
    run["release_digest"] = digest({"definition": run["definition"], "manifest": run["manifest"]})


def publish(run, manifest):
    state = run["orchestration"]
    proof, provenance = run["manifest"].get("dag_fork"), state.get("fork")
    if proof is None and provenance is None:
        return
    if (
        type(provenance) is not dict
        or proof != {"version": 1, "digest": digest(provenance)}
        or run["release_digest"]
        != digest({"definition": run["definition"], "manifest": run["manifest"]})
        or not state.get("revisions")
        or digest(state["revisions"][0]["proposal"]) != provenance["proposal_digest"]
        or digest(state.get("fork_results")) != provenance["reused_results_digest"]
        or state["plan_revision"] == 0
        and digest(state["dag"]["plan"]) != provenance["plan_digest"]
        or state["revision"] == 0
        and any(
            digest(state["dag"]["nodes"].get(node_id)) != expected
            for node_id, expected in provenance["seed_digests"].items()
        )
    ):
        raise DefinitionMismatch("The branch's pinned DAG checkpoint or adopted nodes changed")
    manifest["dag_fork"] = proof
