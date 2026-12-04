"""Freeze successful Local native publications in the branch admission transaction."""

from .errors import DefinitionMismatch, ValidationError
from .local_native_history_publication import (
    _publication_call,
    completed_episodes,
    validate_publication,
)
from .session_types import SessionRef, TurnAdmission
from .types import canonical, digest

RECALL = "fork_native_history"
EVIDENCE = "native_history_digest"


def eligible(run):
    return "session_turn" in run and "remote_session_binding" not in run


def storage_release(run, turn):
    from .session_conversations import fork_evidence

    if turn is None:
        return run["release_digest"]
    proof = fork_evidence(run, turn)
    if proof is None or EVIDENCE not in proof:
        return run["release_digest"]
    # Checkpoint provenance fixes what was adopted, while stream identity
    # follows the Session binding across the first fork Turn and later Turns.
    marker = "graph_fork" if run["definition"]["kind"] == "graph" else "dag_fork"
    manifest = {key: value for key, value in run["manifest"].items() if key != marker}
    return digest({"definition": run["definition"], "manifest": manifest})


def stored_recall(authority, state, turn):
    from .local_session_checkpoint_fork import _check_turn
    from .session_conversations import fork_evidence

    key = turn.session.key
    rows = authority.store.turns(authority.engine.scope, key.key_id, after=0, limit=1)
    if len(rows) != 1:
        raise DefinitionMismatch("Native checkpoint recall lost its first Session Turn")
    first = TurnAdmission.from_dict(rows[0])
    run = authority.engine._authorized(first.run.run_id)
    _check_turn(run, first, key)
    proof = fork_evidence(run, first) or {}
    if RECALL not in state and EVIDENCE not in proof:
        return []
    entries = state.get(RECALL)
    if type(entries) is not list or digest(entries) != proof.get(EVIDENCE):
        raise DefinitionMismatch("Native checkpoint recall changed after admission")
    if turn.session.binding_revision != first.session.binding_revision:
        return []
    return entries


def capture(authority, state, turn, prior_turns, base_release):
    """Collect earlier exact published episodes from the same binding epoch."""
    from .local_session_checkpoint_fork import MAX_HISTORY_BYTES

    entries = stored_recall(authority, state, turn)
    engine = authority.engine
    published, evidence_by_stream = {}, {}
    size = len(canonical(entries).encode("utf-8"))
    for prior in prior_turns:
        if prior.session != turn.session:
            continue
        run = engine._authorized(prior.run.run_id)
        if storage_release(run, prior) != base_release:
            continue
        for owner, node, record in completed_episodes(engine, run):
            envelope = record["envelope"]
            size += len(canonical(envelope).encode("utf-8"))
            if size > MAX_HISTORY_BYTES:
                raise ValidationError("Native checkpoint recall exceeds its evidence byte limit")
            stream = envelope["stream"]
            if stream not in evidence_by_stream:
                evidence = _publication_call(
                    engine.store, "native_history_publications", engine.scope, stream
                )
                evidence_by_stream[stream] = {entry["message_id"]: entry for entry in evidence}
                if len(evidence_by_stream[stream]) != len(evidence):
                    raise DefinitionMismatch(
                        "Native checkpoint publication identities are repeated"
                    )
            receipt = evidence_by_stream[stream].get(record["message_id"])
            if receipt is None:
                raise DefinitionMismatch("Native checkpoint lost an original published episode")
            validate_publication(engine, run, owner, node, record, receipt)
            published.setdefault(stream, []).append(envelope)
    if published:
        entries = [
            *entries,
            {"session": turn.session.to_dict(), "release": base_release, "published": published},
        ]
    if len(canonical(entries).encode("utf-8")) > MAX_HISTORY_BYTES:
        raise ValidationError("Native checkpoint recall exceeds its evidence byte limit")
    return entries


def original_streams(entries, turn, run_address, stream_for):
    address = turn.session.key.storage_key
    if run_address != address and not run_address.startswith(address + ":"):
        # A deliberately isolated child does not share the Session's stream.
        return [], []
    suffix = run_address[len(address) :]
    records, groups = [], []
    for entry in entries:
        ref = SessionRef.from_dict(entry["session"])
        original_address = ref.key.storage_key
        stream = stream_for(
            original_address, ref.binding_revision, entry["release"], original_address + suffix
        )
        episodes = entry["published"].get(stream)
        if episodes:
            records.extend(episodes)
            groups.append({"stream": stream, "count": len(episodes), "digest": digest(episodes)})
    return records, groups
