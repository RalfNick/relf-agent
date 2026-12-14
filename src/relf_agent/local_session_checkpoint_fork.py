"""Start a Local Session Turn branch inside its original SQLite transaction."""

from .agent_harness import AgentHarness
from .errors import DefinitionMismatch, ValidationError
from .local_sessions import LocalSessionAuthority
from .memory import SQLiteMemory
from .session_composites import KINDS, composite_turn_busy, result_message
from .session_conversations import fork_evidence, select_conversation
from .session_types import TurnAdmission
from .storage import SQLiteStore
from .types import RUN_TERMINAL_STATES, canonical, digest
from .vision import turn_input_digest

MAX_HISTORY_TURNS = 100
MAX_HISTORY_BYTES = 1024**2


def _check_turn(run, turn, source_key):
    if (
        turn.session.key != source_key
        or run.get("session_turn") != turn.to_dict()
        or run["id"] != turn.run.run_id
        or run["release_digest"] != turn.run.release_digest
        or run["session_id"] != source_key.storage_key
        or turn_input_digest(run) != turn.input_digest
    ):
        raise DefinitionMismatch("Session fork source differs from its accepted Turn")


def _confirmed_reply(authority, run, key):
    if run["definition"]["kind"] in KINDS:
        message_id = run["id"] + ":turn:result"
        message = result_message(run, run["result"])
    else:
        steps = run["definition"]["steps"]
        message_id = f"{run['id']}:{len(steps) - 1}:result"
        message = {
            "role": "assistant",
            "content": run["result"],
            "agent": steps[-1]["name"],
            "task": run["input"],
        }
    if not authority.store.confirmed_result(
        authority.engine.scope, key.storage_key, message_id, message
    ):
        raise DefinitionMismatch("Session fork requires the original confirmed reply")
    return message


def _message_id(key, revision):
    return "relf-session-fork:" + digest([key.key_id, revision])


def _history(authority, backend, state, turn):
    scope, key = authority.engine.scope, turn.session.key
    if turn.turn_seq - 1 > MAX_HISTORY_TURNS:
        raise ValidationError("Session fork history exceeds 100 preceding Turns")
    turns = authority.store.turns(scope, key.key_id, after=0, limit=turn.turn_seq)
    if len(turns) != turn.turn_seq or turns[-1] != turn.to_dict():
        raise DefinitionMismatch("Session fork requires the original accepted Turn sequence")
    inherited = state.get("fork_history", [])
    if type(inherited) is not list or len(inherited) > MAX_HISTORY_TURNS:
        raise DefinitionMismatch("Session fork has invalid inherited history")
    first = TurnAdmission.from_dict(turns[0])
    original = authority.engine._authorized(first.run.run_id)
    _check_turn(original, first, key)
    evidence = fork_evidence(original, first)
    if ("fork_history" in state) != (evidence is not None) or (
        evidence is not None and evidence.get("history_digest") != digest(inherited)
    ):
        raise DefinitionMismatch("Session branch history identity changed")
    messages, successful = [], []
    for revision, expected in enumerate(inherited, 1):
        observed = backend.inspect_message(scope, key.storage_key, _message_id(key, revision))
        receipt = observed["receipt"]
        if (
            receipt is None
            or receipt["revision"] != revision
            or digest(receipt["message"]) != expected
        ):
            raise DefinitionMismatch("Session fork inherited reply changed")
        messages.append(receipt["message"])
    for seq, row in enumerate(turns[:-1], 1):
        prior = TurnAdmission.from_dict(row)
        run = authority.engine._authorized(prior.run.run_id)
        _check_turn(run, prior, key)
        if prior.turn_seq != seq or run["state"] not in RUN_TERMINAL_STATES:
            raise DefinitionMismatch("Session fork requires settled prior Turns in order")
        if run["state"] == "succeeded":
            messages.append(_confirmed_reply(authority, run, key))
            successful.append(prior)
    if len(messages) > MAX_HISTORY_TURNS or len(canonical(messages).encode()) > MAX_HISTORY_BYTES:
        raise ValidationError("Session fork history exceeds its reply or byte limit")
    return messages, successful


def accept(engine, source, fork, session_id, payload, run_id, command_id):
    turn = TurnAdmission.from_dict(source["session_turn"])
    authority = LocalSessionAuthority(engine, turn.run.authority_locator)
    state = authority.validate(turn.session)
    _check_turn(source, turn, turn.session.key)
    binding = state["bindings"][str(turn.session.binding_revision)]
    backend = select_conversation(engine, turn.session.key.namespace)[0]
    if (
        "remote_session" in binding
        or type(backend) is not SQLiteMemory
        or backend.store.conn is not getattr(engine.store, "conn", None)
    ):
        raise ValidationError("Session Turn forks require colocated SQLite conversation history")
    if composite_turn_busy(engine, source, None):
        raise ValidationError("Session fork requires a settled source Turn")
    if source["state"] == "succeeded":
        _confirmed_reply(authority, source, turn.session.key)
    harness = AgentHarness.__new__(AgentHarness)
    object.__setattr__(harness, "_definition_json", canonical(binding["definition"]))
    key, current = authority._pin(harness, session_id, namespace=turn.session.key.namespace)
    if current != binding or key.resource_id != turn.session.key.resource_id:
        raise DefinitionMismatch("Session fork cannot recreate the original binding")
    scope, address = engine.scope, key.storage_key
    if authority.store.load_address(scope, address) is not None or backend.read(scope, address)[0]:
        raise ValidationError("Session fork requires an unused destination Session")
    messages, prior = _history(authority, backend, state, turn)
    from .local_native_session_fork import EVIDENCE, RECALL, capture
    from .local_session_model_history import _uses_session_history

    native = (
        capture(authority, state, turn, prior, fork.base_release)
        if _uses_session_history(source["manifest"])
        else None
    )
    if native is not None:
        if not isinstance(engine.store, SQLiteStore):
            raise ValidationError("Native Session checkpoint branches require SQLite execution")
        engine.store.prepare_native_session_fork()
    destination = authority._create_session(key, binding)
    ref = authority._ref(destination)
    destination["fork_history"] = [digest(message) for message in messages]
    fork.provenance["session"] = {
        "source": turn.to_dict(),
        "destination": ref.to_dict(),
        "history_digest": digest(destination["fork_history"]),
    }
    if native is not None:
        destination[RECALL] = native
        fork.provenance["session"][EVIDENCE] = digest(native)
    for revision, message in enumerate(messages, 1):
        saved = backend.append(
            scope,
            address,
            message,
            expected_revision=revision - 1,
            message_id=_message_id(key, revision),
        )
        if saved != revision:
            raise DefinitionMismatch("Session fork history could not be committed in order")
    return authority._admit_turn(
        destination, ref, harness, payload, run_id, command_id, graph_fork=fork
    )
