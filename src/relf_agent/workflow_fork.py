"""Adopt settled graph values into a new Local Run without transferring Actions."""

import copy
from dataclasses import dataclass

from .capacity_rules import capacity_obligations
from .errors import DefinitionMismatch, NotFound, ValidationError
from .types import RUN_TERMINAL_STATES, canonical, credits, digest
from .workflow_join import alternative_sources
from .workflow_node_checkpoint import decode_node_checkpoint, find_view, validate_location

USE_SOURCE_INPUT = object()
_SEED_FIELDS = ("state", "result", "joined", "completion_order", "failure")
_MAX_RETIRED_DAGS = 8
_MAX_RETIRED_DAG_BYTES = 4 * 1024**2


def fork_request(
    source_run_id, node_id, *, input, budget, release_digest, plan_revision, session_id
):
    validate_location(node_id, plan_revision)
    credits(budget)
    request = {
        "source_run_id": source_run_id,
        "node_id": node_id,
        "source_release_digest": release_digest,
        "budget": budget,
    }
    if input is not USE_SOURCE_INPUT:
        request["input"] = copy.deepcopy(input)
    if plan_revision is not None:
        request["plan_revision"] = plan_revision
    if session_id is not None:
        request["session_id"] = session_id
    return request


@dataclass(frozen=True)
class _GraphFork:
    plan: dict
    seeds: dict
    provenance: dict
    base_release: str


def independent_root(run):
    return run.get("parent_call") is None and (
        run["session_id"] == run["id"] or "session_turn" in run
    )


def prepare(engine, source, node_id, release_digest):
    from .local_native_session_fork import eligible as native_session_fork
    from .local_session_model_history import _uses_session_history

    current_release = digest({"definition": source["definition"], "manifest": source["manifest"]})
    if source["release_digest"] != current_release or (
        release_digest is not None and source["release_digest"] != release_digest
    ):
        raise DefinitionMismatch("Checkpoint Run differs from the original release")
    if (
        source["definition"]["kind"] != "graph"
        or not independent_root(source)
        or "vision_images" in source
        or _uses_session_history(source["manifest"])
        and not native_session_fork(source)
        or any(node.get("compensates") is not None for node in source["plan"]["nodes"])
    ):
        raise ValidationError(
            "Fork requires a root graph without image inputs, stateless native history or compensation"
        )
    if (
        source["state"] not in RUN_TERMINAL_STATES
        or capacity_obligations(source)
        or engine._operation_active(source["id"])
        or engine.store.budget(source["id"])["held"] != 0
    ):
        raise ValidationError("Fork requires a terminal source Run with settled work and effects")
    engine._check_release(source)
    view = find_view(source.get("node_checkpoints", {}), node_id, None)
    plan = source["plan"]
    seeds, provenance = checkpoint_seeds(
        plan,
        source["workflow"]["nodes"],
        view,
        source["id"],
        source["release_digest"],
        node_id,
    )
    manifest = {key: value for key, value in source["manifest"].items() if key != "graph_fork"}
    base_release = digest({"definition": source["definition"], "manifest": manifest})
    return _GraphFork(plan, seeds, provenance, base_release)


def checkpoint_seeds(
    plan, nodes, view, run_id, release_digest, node_id, *, proposal=None, plan_revision=None
):
    point = decode_node_checkpoint(view, run_id, node_id, plan_revision)
    if point.proposal_digest != digest(plan if proposal is None else proposal):
        raise DefinitionMismatch("Checkpoint does not describe the original graph plan")
    seeds = {}
    alternatives = alternative_sources(plan["nodes"])
    for row in point.nodes:
        identifier, state = row.node_id, row.state
        if state not in {"completed", "skipped"} and not (
            state == "failed" and identifier in alternatives
        ):
            continue
        record = nodes.get(identifier, {})
        if (
            record.get("state") != state
            or state == "completed"
            and (
                "result" not in record
                or digest(record["result"]) != point.result_digests[identifier]
            )
            or "joined" in record
            and tuple(record["joined"]) != row.selected_dependencies
        ):
            raise DefinitionMismatch("Checkpoint values differ from the original adopted nodes")
        seeds[identifier] = seed_record(record)
    provenance = {
        "source_run_id": run_id,
        "source_release_digest": release_digest,
        "node_id": node_id,
        "based_on_revision": point.based_on_revision,
        "checkpoint_digest": digest(view),
        "plan_digest": digest(plan),
        "seed_digests": {identifier: digest(record) for identifier, record in seeds.items()},
    }
    if proposal is not None:
        provenance.update(source_plan_revision=plan_revision, proposal_digest=point.proposal_digest)
    return seeds, provenance


def seed_record(record):
    return {key: copy.deepcopy(record[key]) for key in _SEED_FIELDS if key in record}


def has_node_checkpoint(checkpoints, revision):
    return any(
        row["plan_revision"] == revision
        for entry in checkpoints.values()
        for row in entry["view"]["changes"]
    )


def archive_dag(entries, dag, revision, release_digest):
    key = str(revision)
    if key in entries:
        return
    snapshot = {
        "release_digest": release_digest,
        "plan_revision": revision,
        "plan": copy.deepcopy(dag["plan"]),
        "proposal": copy.deepcopy(dag["proposal"]),
        "nodes": {
            node_id: seed_record(record)
            for node_id, record in dag["nodes"].items()
            if record["state"] in {"completed", "failed", "skipped"}
        },
    }
    size = len(canonical(snapshot).encode("utf-8"))
    if size > _MAX_RETIRED_DAG_BYTES:
        return
    entries[key] = {"snapshot": snapshot, "digest": digest(snapshot), "bytes": size}
    total = sum(entry["bytes"] for entry in entries.values())
    while len(entries) > _MAX_RETIRED_DAGS or total > _MAX_RETIRED_DAG_BYTES:
        total -= entries.pop(min(entries, key=int))["bytes"]


def read_dag_revision(current, current_revision, entries, revision, release_digest):
    if current is not None and revision == current_revision:
        return current
    entry = entries.get(str(revision))
    if entry is None:
        raise NotFound("Executable evidence for this retired DAG revision is unavailable")
    snapshot = entry["snapshot"]
    if (
        entry["digest"] != digest(snapshot)
        or snapshot["release_digest"] != release_digest
        or snapshot["plan_revision"] != revision
    ):
        raise DefinitionMismatch("The retired DAG differs from its original stored revision")
    return snapshot


def reused_dag_results(proposal, seeds, *, prefix):
    return [
        {
            "id": prefix + node["id"],
            "member": node["member"],
            "result": copy.deepcopy(seeds[node["id"]]["result"]),
        }
        for node in proposal["nodes"]
        if seeds.get(node["id"], {}).get("state") == "completed"
    ]


def adopt(run, fork):
    if run["release_digest"] != fork.base_release:
        raise DefinitionMismatch("The branch cannot reconstruct the original graph release")
    run["workflow"]["nodes"].update(fork.seeds)
    run["workflow"]["fork"] = fork.provenance
    run["manifest"]["graph_fork"] = {"version": 1, "digest": digest(fork.provenance)}
    run["release_digest"] = digest({"definition": run["definition"], "manifest": run["manifest"]})


def publish(run, manifest):
    proof = run["manifest"].get("graph_fork")
    provenance = run.get("workflow", {}).get("fork")
    if proof is None and provenance is None:
        return
    if (
        type(provenance) is not dict
        or proof != {"version": 1, "digest": digest(provenance)}
        or run["release_digest"]
        != digest({"definition": run["definition"], "manifest": run["manifest"]})
        or provenance.get("plan_digest") != digest(run.get("plan"))
        or type(provenance.get("seed_digests")) is not dict
        or any(
            digest(run["workflow"]["nodes"].get(identifier)) != expected
            for identifier, expected in provenance["seed_digests"].items()
        )
    ):
        raise DefinitionMismatch("The branch's pinned checkpoint or adopted nodes changed")
    manifest["graph_fork"] = proof
