"""Project committed Run transition facts into bounded A2A status updates."""

from contextlib import aclosing

from .a2a_tree_events import open_tree_subscription
from .event_stream import RunEventSubscription
from .types import digest

_PAGE_SIZE = 64
_CHILD_TERMINAL = {
    "run_succeeded": "TASK_STATE_COMPLETED",
    "run_failed": "TASK_STATE_FAILED",
    "run_cancelled": "TASK_STATE_CANCELED",
}
_STATES = {
    "run_submitted": "TASK_STATE_SUBMITTED",
    "model_dispatched": "TASK_STATE_WORKING",
    "dispatch_intent_recorded": "TASK_STATE_WORKING",
    "approval_requested": "TASK_STATE_INPUT_REQUIRED",
    "input_requested": "TASK_STATE_INPUT_REQUIRED",
    "input_answered": "TASK_STATE_WORKING",
    "input_applied": "TASK_STATE_WORKING",
}


def state_for_event(event):
    if event.kind == "approval_applied" and event.data.get("approved") is True:
        return "TASK_STATE_WORKING"
    return _STATES.get(event.kind)


async def next_transition(engine, task_id, after):
    """Read up to one page, returning its first projected fact or a safe skipped prefix."""
    async with aclosing(
        RunEventSubscription(
            engine,
            task_id,
            after=after,
            page_size=_PAGE_SIZE,
            max_events=_PAGE_SIZE,
            follow=False,
        )
    ) as stream:
        async for record in stream:
            event = record.event
            state = state_for_event(event)
            if state is not None:
                return (event, state), after, False
        scanned = stream.cursor.after
    return None, scanned, scanned - after < _PAGE_SIZE


def frame(event, state, context_id):
    return {
        "statusUpdate": {
            "taskId": event.run_id,
            "contextId": context_id,
            "status": {"state": state},
            "metadata": {"ralf": {"eventSequence": event.seq, "eventKind": event.kind}},
        }
    }


async def next_tree_transition(engine, task_id, *, locator, after):
    stream = await open_tree_subscription(
        engine,
        task_id,
        locator=locator,
        after=after,
        limit=_PAGE_SIZE,
    )
    count = 0
    async with aclosing(stream):
        async for entry in stream:
            count += 1
            event = entry.event.envelope.event
            state = state_for_event(event)
            if state is None and len(entry.path) > 1:
                state = _CHILD_TERMINAL.get(event.kind)
                if event.kind == "cancel_applied" and event.data.get("state") == "cancelled":
                    state = "TASK_STATE_CANCELED"
            if state is not None:
                return (entry, event, state), stream.cursor, False, False
    return None, stream.cursor, count < _PAGE_SIZE, stream.terminal


def tree_frame(entry, event, state, context_id):
    if len(entry.path) == 1:
        return frame(event, state, context_id)
    return {
        "artifactUpdate": {
            "taskId": entry.path[0],
            "contextId": context_id,
            "artifact": {
                "artifactId": "relf-child-status-" + digest(event.run_id),
                "parts": [{"data": {"runId": event.run_id, "state": state}}],
            },
            "append": False,
            "metadata": {
                "ralf": {
                    "runPath": list(entry.path),
                    "eventSequence": event.seq,
                    "eventKind": event.kind,
                }
            },
        }
    }
