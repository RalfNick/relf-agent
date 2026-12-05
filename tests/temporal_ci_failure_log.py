"""Preserve failure evidence when Ubuntu cancels a long Temporal contract job."""


def pytest_runtest_logreport(report):
    if report.failed:
        print(f"\n=== {report.when} FAILED: {report.nodeid} ===", flush=True)
        print(report.longreprtext, flush=True)
