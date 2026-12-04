"""Compare two installed typed handoff implementations in separate processes."""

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

from .fixture import CASES, CLARIFICATION, COMPLETED, DENIED, WAITING, Ledger, encode

ADAPTERS = ("relf", "openai")


def worker(adapter, case, directory, phase):
    if adapter == "relf":
        from .relf_team import run
    else:
        from .openai_team import run
    print(encode({"pid": os.getpid(), **asyncio.run(run(case, directory, phase))}))


def stage(adapter, case, directory, phase):
    cmd = [
        sys.executable,
        "-m",
        "evals.handoff_comparison",
        "--worker",
        adapter,
        case,
        str(directory),
        phase,
    ]
    with (
        (directory / f"{phase}.stdout").open("w") as out,
        (directory / f"{phase}.stderr").open("w") as err,
    ):
        subprocess.run(cmd, stdout=out, stderr=err, timeout=60, check=True)
    return json.loads((directory / f"{phase}.stdout").read_text())


def check(adapter, case, directory):
    ledger = Ledger(directory / "business.sqlite")
    initial = stage(adapter, case, directory, "start")
    stages = [initial]
    attempt_counts = [ledger.evidence()["write_attempts"]]
    pids = {initial["pid"]}
    assert attempt_counts == [0]
    if case in WAITING:
        assert initial["state"] == "waiting_approval" and initial["approval"]
        checkpoint = directory / "checkpoint.json"
        original = hashlib.sha256(checkpoint.read_bytes()).hexdigest()
        phases = ["resume", "replay"] if case == "approve" else ["resume"]
        for phase in phases:
            outcome = stage(adapter, case, directory, phase)
            assert outcome["pid"] not in pids and outcome["approval"] == initial["approval"]
            assert hashlib.sha256(checkpoint.read_bytes()).hexdigest() == original
            pids.add(outcome["pid"])
            stages.append(outcome)
            attempt_counts.append(ledger.evidence()["write_attempts"])
        if case == "approve":
            for outcome in stages[1:]:
                assert outcome["state"] == "succeeded" and outcome["result"] == COMPLETED
            if adapter == "relf":
                assert stages[1]["receipt"] == stages[2]["receipt"]
            assert attempt_counts == ([0, 1, 1] if adapter == "relf" else [0, 1, 2])
        elif adapter == "relf":
            final = stages[1]
            assert final["state"] == "failed" and final["result"] is None
            assert final["child_error"] == {"code": "approval_rejected"}
        else:
            assert stages[1]["state"] == "succeeded" and stages[1]["result"] == DENIED
    elif case == "clarify":
        assert initial["state"] == "succeeded" and initial["result"] == CLARIFICATION
    else:
        assert initial["state"] == "failed" and initial["result"] is None, initial
        invalid = case == "invalid-payload"
        if adapter == "relf":
            assert initial["error"]["code"] == (
                "validation_error" if invalid else "authorization_denied"
            )
        else:
            expected = "Invalid JSON" if invalid else "transfer_to_restricted not found"
            assert expected in initial["error"], initial

    events = [json.loads(line) for line in (directory / "audit.jsonl").read_text().splitlines()]
    intakes = [event for event in events if event["event"] == "intake"]
    bills = [event for event in events if event["event"] == "billing"]
    offered = ["billing"] if adapter == "openai" else None
    assert intakes == [{"event": "intake", "offered": offered}]
    assert bool(bills) == (case in WAITING)
    ledger_evidence = ledger.evidence()
    expected_calls = (2 if adapter == "openai" else 1) if case == "approve" else 0
    assert ledger_evidence["write_attempts"] == expected_calls, ledger_evidence
    receipts = [COMPLETED["receipt"]] if case == "approve" else []
    assert ledger_evidence["business_receipts"] == receipts, ledger_evidence
    assert sum(event["event"] == "tool_call" for event in events) == expected_calls
    return {
        "states": [row["state"] for row in stages],
        "final_result": stages[-1]["result"],
        "error": stages[-1].get("error"),
        "child_error": stages[-1].get("child_error"),
        "billing_requests": len(bills),
        "tool_attempts": ledger_evidence["write_attempts"],
        "attempt_counts_after_stages": attempt_counts,
        "business_changes": len(receipts),
        "processes": len(pids),
    }


def main():
    if len(sys.argv) == 6 and sys.argv[1] == "--worker":
        _, _, adapter, case, directory, phase = sys.argv
        worker(adapter, case, Path(directory), phase)
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=1)
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be positive")
    output = args.output.resolve()
    output.mkdir(parents=True)
    rows = []
    for repetition in range(1, args.repetitions + 1):
        for case in CASES:
            for adapter in ADAPTERS:
                identity = f"{repetition}-{adapter}-{case}"
                directory = output / identity
                directory.mkdir()
                row = {"id": identity, "framework": adapter, "case": case}
                try:
                    row.update(check(adapter, case, directory))
                except (AssertionError, OSError, ValueError, subprocess.SubprocessError) as error:
                    row.update(passed=False, failure=f"{type(error).__name__}: {error}")
                else:
                    row["passed"] = True
                rows.append(row)
    frozen = [
        *Path(__file__).parent.glob("*.py"),
        Path(__file__).parent / "requirements.txt",
        Path("evals/recovery_comparison/fixture.py"),
        Path("evals/team_comparison/fixture.py"),
    ]
    report = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "versions": {name: version(name) for name in ("relf-agent", "openai-agents", "openai")},
        "inputs": {
            str(path.resolve().relative_to(Path.cwd())): hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
            for path in sorted(frozen)
        },
        "repetitions": args.repetitions,
        "passed": sum(row["passed"] for row in rows),
        "total": len(rows),
        "rows": rows,
    }
    (output / "summary.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(f"{report['passed']}/{report['total']} passed; {output / 'summary.json'}")
    return int(report["passed"] != report["total"])


if __name__ == "__main__":
    sys.exit(main())
