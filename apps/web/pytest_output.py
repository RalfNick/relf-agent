"""Bounded, read-only pytest evidence shared by local and GitHub Actions logs."""

import re

from .worktree import source_path

ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
TIMESTAMP = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z ")
NODE = re.compile(r"^(?:FAILED|ERROR) ((?:[\w-]+/)*[\w-]+\.py(?:::\w+)*)(?=\[|\s|$)")
DURATION = re.compile(r"\d+(?:\.\d+)?s(?: \(\d+:\d\d:\d\d\))?")
COUNT = re.compile(
    r"([0-9]{1,9}) (failed|passed|errors?|skipped|deselected|xfailed|xpassed|warnings?|rerun)"
)
MAX_LINE = 4096


class PytestFailures:
    def __init__(self):
        self.tests = []
        self.more_tests = False
        self.summary = {}
        self.pending = b""
        self.truncated = False

    def read_line(self, line, *, clipped=False):
        line = TIMESTAMP.sub("", ANSI.sub("", line)).strip()
        match = None if self.more_tests else NODE.match(line)
        if match and len(match[1]) <= 200 and source_path(match[1].split("::")[0]):
            if match[1] not in self.tests:
                if len(self.tests) < 8:
                    self.tests.append(match[1])
                else:
                    self.more_tests = True
            return
        if clipped:
            return
        counts, _, duration = line.strip("= ").partition(" in ")
        if not duration or not DURATION.fullmatch(duration):
            return
        summary = {}
        for field in counts.split(", "):
            item = COUNT.fullmatch(field)
            if not item:
                return
            key = {"error": "errors", "warning": "warnings"}.get(item[2], item[2])
            if key in summary:
                return
            summary[key] = int(item[1])
        if summary.get("failed") or summary.get("errors"):
            self.summary = summary

    def _end_line(self):
        if self.pending:
            self.read_line(
                self.pending.decode(errors="replace"), clipped=len(self.pending) > MAX_LINE
            )
            self.pending = b""

    def feed(self, chunk):
        # Retain one extra byte to detect clipped lines. A suffix is never a new line.
        for index, part in enumerate(chunk.split(b"\n")):
            if index:
                self._end_line()
            self.pending += part[: MAX_LINE + 1 - len(self.pending)]

    def finish(self, limited):
        self.truncated = limited
        if not limited:
            self._end_line()
        self.pending = b""
