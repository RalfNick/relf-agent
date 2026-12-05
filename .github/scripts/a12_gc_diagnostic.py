"""Measure CPython GC without changing the Temporal watchdog or test assertions."""

import gc
import os
import resource
import threading
import time

_started = {}
_collections = []
_boundary = os.getenv("RELF_DIAG_GC_BOUNDARY") == "collect-between"
_started_at = None


def _collect_event(phase, info):
    key = (threading.get_ident(), info["generation"])
    if phase == "start":
        _started[key] = (time.perf_counter(), time.thread_time())
    else:
        start = _started.pop(key, None)
        if start is not None:
            elapsed = time.perf_counter() - start[0]
            _collections.append(
                (
                    round(elapsed, 6),
                    round(time.thread_time() - start[1], 6),
                    info["generation"],
                    info["collected"],
                    threading.current_thread().name,
                )
            )


def pytest_configure(config):
    gc.callbacks.append(_collect_event)


def pytest_unconfigure(config):
    gc.callbacks.remove(_collect_event)


def pytest_runtest_setup(item):
    global _started_at
    _collections.clear()
    _started_at = time.perf_counter()
    if _boundary:
        gc.collect()


def pytest_runtest_logreport(report):
    if report.when == "teardown":
        stopped = time.perf_counter()
        events = list(_collections)
        slowest = sorted(events, key=lambda item: item[0], reverse=True)[:3]
        print(
            f"GC_PROFILE {report.nodeid} elapsed={stopped - _started_at:.3f}s "
            f"rss_kib={resource.getrusage(resource.RUSAGE_SELF).ru_maxrss} "
            f"collections={len(events)} slowest={slowest!r}",
            flush=True,
        )
