"""Report failures before the Ubuntu job exits, including on the 45-minute cutoff."""

import sys
from pathlib import Path

import pytest


class FailureTrace:
    def pytest_runtest_logreport(self, report):
        if report.failed:
            print(
                f"\n=== {report.when} FAILED in {report.duration:.3f}s: {report.nodeid} ===",
                flush=True,
            )
            print(report.longreprtext, flush=True)


if __name__ == "__main__":
    sys.path.insert(0, str(Path.cwd()))
    raise SystemExit(pytest.main(sys.argv[1:], plugins=[FailureTrace()]))
