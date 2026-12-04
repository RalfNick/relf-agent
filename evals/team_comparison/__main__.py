"""Compare two actual Team APIs in fresh child processes with the same task policy."""

import argparse
import asyncio
import hashlib
import json
import os
import platform
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

from .fixture import CASES, MEMBERS, encode, expected_turns

ADAPTERS = ("relf", "autogen")
DIRECTORY = Path(__file__).resolve().parent


def worker(adapter, mode, task, directory, phase):
    if adapter == "relf":
        from .relf_team import run
    else:
        from .autogen_team import run
    print(encode({"pid": os.getpid(), **asyncio.run(run(mode, task, directory, phase))}))


def read_events(directory):
    log = directory / "audit.jsonl"
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


def phase_run(adapter, mode, task, directory, phase):
    cmd = [
        sys.executable,
        "-m",
        "evals.team_comparison",
        "--worker",
        adapter,
        mode,
        task,
        str(directory),
        phase,
    ]
    with (
        (directory / f"{phase}.stdout").open("w") as out,
        (directory / f"{phase}.stderr").open("w") as err,
    ):
        subprocess.run(cmd, stdout=out, stderr=err, timeout=60, check=True)
    return json.loads((directory / f"{phase}.stdout").read_text())


def check(adapter, mode, task, directory):
    expected = expected_turns(task)
    initial = phase_run(adapter, mode, task, directory, "start")
    resumed = task == "revision"
    if resumed:
        first_turns = [e for e in read_events(directory) if e["event"] == "turn"]
        assert len(first_turns) == 1 and first_turns[0]["result"] == expected[0]["result"]
        assert initial["state"] == ("waiting_approval" if adapter == "relf" else "state_saved")
        final = phase_run(adapter, mode, task, directory, "resume")
        assert final["pid"] != initial["pid"]
    else:
        final = initial
    assert final["state"] == "succeeded" and final["result"] == expected[-1]["result"]

    events = read_events(directory)
    turns = [e for e in events if e["event"] == "turn"]
    assert [{key: e[key] for key in ("member", "result")} for e in turns] == expected
    for index, turn in enumerate(turns):
        assert turn["seen"] == expected[:index], turn
    selections = [e for e in events if e["event"] == "selection"]
    if mode == "model-selector":
        decisions = [turn["member"] for turn in expected] + ([None] if adapter == "relf" else [])
        assert [selection["member"] for selection in selections] == decisions, selections
        for index, selection in enumerate(selections):
            candidates = set(MEMBERS)
            if index:
                candidates.remove(expected[index - 1]["member"])
            assert set(selection["candidates"]) == candidates
            assert selection["seen"] == expected[:index], selection
    else:
        assert not selections

    approved_read = adapter == "relf" and resumed
    for event in ("proof_read", "approval_requested", "duplicate_approval_same_receipt"):
        assert sum(e["event"] == event for e in events) == int(approved_read), events
    return {
        "first_phase": initial["state"],
        "fresh_process_resume": resumed,
        "turns": expected,
        "selector_requests": len(selections),
        "approved_reads": int(approved_read),
        "duplicate_approval_same_receipt": approved_read,
    }


def compare(output, repetitions):
    output.mkdir(parents=True)
    rows = []
    for repeat in range(1, repetitions + 1):
        for mode, task in CASES:
            for adapter in ADAPTERS:
                identity = f"{repeat}-{adapter}-{mode}-{task}"
                directory = output / identity
                directory.mkdir()
                row = {"id": identity, "framework": adapter, "mode": mode, "task": task}
                try:
                    row.update(check(adapter, mode, task, directory))
                except (AssertionError, OSError, ValueError, subprocess.SubprocessError) as exc:
                    row.update(status="failed", error=f"{type(exc).__name__}: {exc}")
                else:
                    row["status"] = "passed"
                rows.append(row)
    report = {
        "python": platform.python_version(),
        "os": platform.system(),
        "architecture": platform.machine(),
        "versions": {
            name: version(name) for name in ("relf-agent", "autogen-agentchat", "autogen-core")
        },
        "fixture_sha256": {
            path.name: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(DIRECTORY.glob("*.py"))
        },
        "repetitions": repetitions,
        "passed": sum(row["status"] == "passed" for row in rows),
        "total": len(rows),
        "rows": rows,
    }
    (output / "summary.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(f"{report['passed']}/{report['total']} passed; {output / 'summary.json'}")
    return int(report["passed"] != report["total"])


def main():
    if len(sys.argv) == 7 and sys.argv[1] == "--worker":
        _, _, adapter, mode, task, directory, phase = sys.argv
        worker(adapter, mode, task, Path(directory), phase)
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=1)
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be positive")
    return compare(args.output.resolve(), args.repetitions)


if __name__ == "__main__":
    sys.exit(main())
