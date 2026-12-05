"""Preserve failure evidence when Ubuntu cancels a long Temporal contract job."""

import sys
import traceback

import pytest


@pytest.hookimpl(wrapper=True)
def pytest_runtest_call(item):
    if not item.name.startswith(
        "test_actual_full_native_stream_rejects_129th_model"
    ) or not hasattr(sys, "monitoring"):
        return (yield)

    from relf_agent.temporal_activities import TemporalRuntime

    target = TemporalRuntime.complete_model.__code__
    monitor = sys.monitoring
    tool_id = 3

    def on_raise(code, _offset, error):
        if code is target and not isinstance(error, (StopIteration, StopAsyncIteration)):
            frames = [
                f"{entry.filename.rsplit('/', 1)[-1]}:{entry.lineno} ({entry.name})"
                for entry in traceback.extract_tb(error.__traceback__)
            ]
            status = getattr(getattr(error, "status", None), "name", None)
            dispatched = sys._getframe(1).f_locals.get("dispatched")
            print(
                f"Model Activity exception {type(error).__name__} "
                f"status={status} dispatched={dispatched} frames={frames}",
                flush=True,
            )

    monitor.use_tool_id(tool_id, "relf-capacity-test")
    monitor.register_callback(tool_id, monitor.events.RAISE, on_raise)
    monitor.set_events(tool_id, monitor.events.RAISE)
    try:
        return (yield)
    finally:
        monitor.set_events(tool_id, 0)
        monitor.register_callback(tool_id, monitor.events.RAISE, None)
        monitor.free_tool_id(tool_id)


def pytest_runtest_logreport(report):
    if report.failed:
        print(f"\n=== {report.when} FAILED: {report.nodeid} ===", flush=True)
        print(report.longreprtext, flush=True)
        for _, output in report.sections:
            for line in output.splitlines():
                if line.startswith("Model Activity exception "):
                    print(line, flush=True)
