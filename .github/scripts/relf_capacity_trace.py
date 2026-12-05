"""Print pre-dispatch exception types and frames for the offline capacity fixture."""
import inspect
import sys
import traceback

from relf_agent.temporal_activities import TemporalRuntime

text, start = inspect.getsourcelines(TemporalRuntime.complete_model)
target = next(start + shift for shift, line in enumerate(text) if 'failure = {"ok": False, "code": _code(exc, "provider_error")' in line)
tracked = TemporalRuntime.complete_model.__code__

def trace_model(frame, event, arg):
    if event == "line" and frame.f_lineno == target:
        failure = frame.f_locals.get("exc")
        status = getattr(getattr(failure, "status", None), "name", None)
        loc = [(entry.filename.rsplit("/", 1)[-1], entry.name, entry.lineno) for entry in traceback.extract_tb(failure.__traceback__)]
        req = frame.f_locals.get("request", {})
        turn = (req.get("session_turn") or {}).get("turn_seq")
        print("CAPACITY_MODEL_EXCEPTION", type(failure).__name__, status, "turn", turn,
              "dispatched", frame.f_locals.get("dispatched"), loc, flush=True)
    return trace_model

def trace_calls(frame, event, arg):
    if event == "call" and frame.f_code is tracked:
        return trace_model
    return None

def pytest_configure(config):
    sys.settrace(trace_calls)

def pytest_unconfigure(config):
    sys.settrace(None)
