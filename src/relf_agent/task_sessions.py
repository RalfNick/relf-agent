"""Borrow original Session admission and project A2A Turn identity."""

from dataclasses import asdict

from .session_types import SessionRef
from .types import digest

SESSION_PREFIX = "a2a-context-v1-"


def session_id(scope, message_id):
    return SESSION_PREFIX + digest([asdict(scope), message_id])


def local_authority(engine):
    from .local_sessions import LocalSessionAuthority

    engine._ensure_open()
    locator = "local-" + digest(["local-facade", engine.store.backend_id])
    return LocalSessionAuthority(engine, locator)


def turn_projection(session, sequence, input):
    # Only Turns opened through the A2A adapter expose their original wire message.
    if (
        type(session) is not dict
        or type(session.get("key")) is not dict
        or not str(session["key"].get("session_id", "")).startswith(SESSION_PREFIX)
        or type(input) is not dict
        or set(input) != {"a2a"}
        or type(input["a2a"]) is not dict
        or type(input["a2a"].get("message")) is not dict
    ):
        return None
    return {
        "session_ref": SessionRef.from_dict(session).to_dict(),
        "turn_seq": sequence,
        "message": input["a2a"]["message"],
    }
