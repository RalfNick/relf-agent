"""Run the nine existing deterministic comparisons against one installed wheel."""

import argparse
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from tools.release_gate import GateError, command, file_digest

ROOT = Path(__file__).resolve().parents[1]

INSPECT_WHEEL = """
import hashlib
import json
import sys
import sysconfig
from importlib.metadata import distribution
from pathlib import Path
from zipfile import ZipFile

import relf_agent

wheel = Path(sys.argv[1])
with wheel.open("rb") as archive:
    wheel_hash = hashlib.file_digest(archive, "sha256").hexdigest()
sdk = distribution("relf-agent")
location = Path(relf_agent.__file__).resolve()
if sdk.version != relf_agent.__version__ or location != sdk.locate_file("relf_agent/__init__.py").resolve():
    raise ValueError("SDK import and distribution metadata differ")
if not location.is_relative_to(Path(sysconfig.get_path("purelib")).resolve()):
    raise ValueError("SDK must use an independently installed wheel")
origin = json.loads(sdk.read_text("direct_url.json") or "{}").get("archive_info", {})
if wheel_hash != origin.get("hashes", {}).get("sha256") and origin.get("hash") != "sha256=" + wheel_hash:
    raise ValueError("Installed SDK archive hash differs from the requested wheel")
with ZipFile(wheel) as archive:
    names = [name for name in archive.namelist() if name.startswith("relf_agent/")]
    product = {Path(name).relative_to("relf_agent") for name in names}
    expected = {
        path.relative_to(location.parent)
        for path in location.parent.rglob("*")
        if path.is_file() and "__pycache__" not in path.parts
    }
    if not product or len(names) != len(product) or product != expected:
        raise ValueError("Installed SDK files differ from the requested wheel")
    for path in product:
        if archive.read("relf_agent/" + path.as_posix()) != (location.parent / path).read_bytes():
            raise ValueError("Installed SDK content differs from the requested wheel")
print(json.dumps({
    "version": sdk.version,
    "sha256": wheel_hash,
    "files": len(product),
    "python": sys.version.split()[0],
    "module": str(location),
}))
"""


@dataclass(frozen=True)
class Suite:
    name: str
    profile: str
    module: str
    cases: int
    identity: tuple[str, ...] = ("id",)
    selectors: tuple[str, ...] = ()
    results: bool = False

    @property
    def report(self):
        if self.name == "structured-output":
            return "report.json"
        return "report.json" if self.results else "summary.json"


SUITES = (
    Suite(
        "langgraph-recovery",
        "langgraph",
        "recovery_comparison",
        27,
        ("adapter", "case", "repeat"),
        results=True,
    ),
    Suite(
        "langgraph-unknown",
        "langgraph",
        "unknown_effect_comparison",
        12,
        ("adapter", "fault", "repeat"),
        results=True,
    ),
    Suite(
        "langgraph-compensation",
        "langgraph",
        "compensation_comparison",
        30,
        ("adapter", "scenario", "repeat"),
        results=True,
    ),
    Suite("autogen-team", "autogen", "team_comparison", 18),
    Suite("openai-handoff", "openai", "handoff_comparison", 30),
    Suite("openai-agent-tools", "openai", "agent_tool_comparison", 24),
    Suite("openai-specialist", "openai", "specialist_approval_comparison", 18),
    Suite(
        "agentscope-recovery",
        "agentscope",
        "recovery_comparison",
        27,
        ("adapter", "case", "repeat"),
        ("--adapter", "relf", "--adapter", "agentscope-replay", "--adapter", "agentscope-lookup"),
        results=True,
    ),
    Suite(
        "structured-output",
        "structured",
        "structured_output_comparison",
        54,
        ("framework", "case", "repetition"),
        ("--relf-rejection", "settled"),
    ),
)
PROFILES = frozenset(suite.profile for suite in SUITES)


def verify_rows(report, rows, count, identity, marker, expected):
    if report["total"] != count or len(rows) != count:
        raise ValueError(f"Expected {count} original cases")
    if any(type(row[marker]) is not type(expected) or row[marker] != expected for row in rows):
        raise ValueError("Comparison contains a failed row")
    ids = {tuple(row[key] for key in identity) for row in rows}
    if len(ids) != count:
        raise ValueError("Comparison contains duplicate case identities")
    if report["passed"] != count:
        raise ValueError("Comparison count disagrees with its rows")


def validate_report(suite, report, version):
    if report["versions"]["relf-agent"] != version:
        raise ValueError("Report uses a different SDK version")
    if suite.name == "structured-output" and (
        report["relf_rejection"] != "settled" or report["known_gap_observations"] != 0
    ):
        raise ValueError("The structured-output gate requires settled results")
    if suite.name == "openai-agent-tools":
        paired, extra = report["paired"], report["openai_delegation_gate"]
        verify_rows(paired, paired["rows"], suite.cases, suite.identity, "passed", True)
        verify_rows(extra, extra["rows"], 3, ("id",), "passed", True)
        return suite.cases, 3
    rows = report["results" if suite.results else "rows"]
    marker, expected = ("status", "passed") if suite.name == "autogen-team" else ("passed", True)
    verify_rows(report, rows, suite.cases, suite.identity, marker, expected)
    return suite.cases, 0


def read_environments(parser, values):
    interpreters = {}
    for value in values:
        name, separator, path = value.partition("=")
        if name not in PROFILES or name in interpreters or not separator or not path:
            parser.error("Each --python must be a distinct PROFILE=PATH")
        python = Path(path).expanduser().absolute()
        if not python.is_file() or not os.access(python, os.X_OK):
            parser.error(f"Interpreter for {name} is unavailable")
        interpreters[name] = python
    if missing := PROFILES - interpreters.keys():
        parser.error(f"Missing interpreters for {', '.join(sorted(missing))}")
    return interpreters


def run_matrix(wheel, output, interpreters):
    output.mkdir(parents=True, exist_ok=False)
    wheel_hash = file_digest(wheel)
    report = {
        "scope": "offline_deterministic_fixtures",
        "wheel": wheel.name,
        "wheel_sha256": wheel_hash,
        "matrix_sha256": file_digest(Path(__file__)),
        "environments": {},
        "comparisons": [],
        "paired": 0,
        "additional_delegation_checks": 0,
    }
    env = {
        key: os.environ[key]
        for key in ("PATH", "LANG", "LC_ALL", "LC_CTYPE", "TMPDIR")
        if key in os.environ
    }
    try:
        for profile, python in sorted(interpreters.items()):
            log = output / f"{profile}-sdk.json"
            command([str(python), "-I", "-c", INSPECT_WHEEL, str(wheel)], log, ROOT, env)
            proof = json.loads(log.read_text())
            if proof["sha256"] != wheel_hash:
                raise ValueError("Candidate wheel changed during the preflight")
            report["environments"][profile] = proof

        for suite in SUITES:
            result_dir = output / suite.name
            if suite.name == "structured-output":
                result_dir.mkdir()
                argument = result_dir / suite.report
            else:
                argument = result_dir
            log = output / f"{suite.name}.log"
            row = {"name": suite.name, "report": f"{suite.name}/{suite.report}", "log": log.name}
            report["comparisons"].append(row)
            try:
                command(
                    [
                        str(interpreters[suite.profile]),
                        "-m",
                        f"evals.{suite.module}",
                        "--output",
                        str(argument),
                        "--repetitions",
                        "3",
                        *suite.selectors,
                    ],
                    log,
                    ROOT,
                    env,
                )
                result_path = result_dir / suite.report
                data = json.loads(result_path.read_text())
                candidates = report["environments"][suite.profile]
                if data.get("relf_wheel_sha256") not in (None, wheel_hash):
                    raise ValueError("Report identifies a different wheel")
                pairs, extra = validate_report(suite, data, candidates["version"])
                row.update(
                    passed=pairs,
                    extra=extra,
                    versions=data["versions"],
                    sha256=file_digest(result_path),
                )
                report["paired"] += pairs
                report["additional_delegation_checks"] += extra
            except (
                GateError,
                subprocess.TimeoutExpired,
                OSError,
                KeyError,
                TypeError,
                ValueError,
            ) as exc:
                row["error"] = str(exc)
    except (GateError, subprocess.TimeoutExpired, OSError, KeyError, ValueError) as exc:
        report["error"] = str(exc)
    ok = (report["paired"], report["additional_delegation_checks"]) == (240, 3)
    report["status"] = "passed" if ok else "failed"
    (output / "matrix.json").write_text(json.dumps(report, indent=2) + "\n")
    return 0 if ok else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="New evidence directory")
    parser.add_argument("--python", action="append", default=[], metavar="PROFILE=PATH")
    args = parser.parse_args(argv)
    if not args.wheel.is_file() or args.wheel.suffix != ".whl":
        parser.error("An existing wheel is required")
    if args.output.exists():
        parser.error("Choose a new evidence directory")
    interpreters = read_environments(parser, args.python)
    return run_matrix(args.wheel.resolve(), args.output.resolve(), interpreters)


if __name__ == "__main__":
    sys.exit(main())
