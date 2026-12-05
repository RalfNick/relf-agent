"""Capture failure types and original frames in the native Session fixture."""

import sys
import traceback

from relf_agent.temporal_activities import TemporalRuntime
from relf_agent.temporal_managed_context import admit_dispatch
from relf_agent.temporal_session_activities import namespace_id, validate_tree_activity

TOOL = 3
TRACKED = {
    fn.__code__
    for fn in (TemporalRuntime.complete_model, admit_dispatch, validate_tree_activity, namespace_id)
}


def raised(code, _offset, error):
    if code not in TRACKED or isinstance(error, (StopIteration, StopAsyncIteration)):
        return
    status = getattr(getattr(error, "status", None), "name", None)
    frame = sys._getframe(1)
    request = frame.f_locals.get("request")
    turn = request.get("session_turn") or {} if isinstance(request, dict) else {}
    location = [
        (entry.filename.rsplit("/", 1)[-1], entry.name, entry.lineno)
        for entry in traceback.extract_tb(error.__traceback__)
    ]
    print(
        "CAPACITY_RAISE",
        code.co_name,
        type(error).__name__,
        status,
        turn.get("turn_seq"),
        frame.f_locals.get("dispatched"),
        location,
        flush=True,
    )


def pytest_configure(config):
    del config
    sys.monitoring.use_tool_id(TOOL, "relf-capacity")
    sys.monitoring.register_callback(TOOL, sys.monitoring.events.RAISE, raised)
    sys.monitoring.set_events(TOOL, sys.monitoring.events.RAISE)


def pytest_unconfigure(config):
    del config
    sys.monitoring.set_events(TOOL, 0)
    sys.monitoring.register_callback(TOOL, sys.monitoring.events.RAISE, None)
    sys.monitoring.free_tool_id(TOOL)
