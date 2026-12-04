"""Compare compensation through confirmation, cold restart and duplicate approval."""

import argparse
import json
import os
import platform
import sqlite3
import subprocess
import sys
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path

from evals.recovery_comparison.fixture import CRASH_EXIT, ApprovalMismatch, encode
from evals.unknown_effect_comparison.fixture import ConfirmationRejected

from .fixture import Orders

CASES = ("normal", "deny-release", "reserve-after", "release-before", "release-after")
ADAPTERS = ("relf", "langgraph")


def worker(adapter, directory, request):
    print(f"worker_pid={os.getpid()}", file=sys.stderr, flush=True)
    if adapter == "relf":
        from .relf_workflow import step
    else:
        from .langgraph_workflow import step
    ledger = Orders(directory / "business.sqlite", fault=request.get("fault"))
    try:
        result = step(directory, ledger, request)
    except (ApprovalMismatch, ConfirmationRejected):
        result = {"state": "command_refused"}
    print(encode(result))


def execute(directory, adapter, label, phase, *, exit_code=0, **fields):
    request = {"phase": phase, **fields}
    process = subprocess.run(
        [
            sys.executable,
            "-m",
            "evals.compensation_comparison",
            "--worker",
            adapter,
            str(directory),
            encode(request),
        ],
        env={
            **os.environ,
            "LANGSMITH_TRACING": "false",
            "LANGGRAPH_STRICT_MSGPACK": "true",
            "LANGCHAIN_TRACING_V2": "false",
        },
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    workers = [
        int(line.removeprefix("worker_pid="))
        for line in process.stderr.splitlines()
        if line.startswith("worker_pid=")
    ]
    (directory / f"{label}.json").write_text(
        encode(
            {
                "worker_pid": workers[0] if len(workers) == 1 else None,
                "request": request,
                "exit": process.returncode,
                "stdout": process.stdout,
                "stderr": process.stderr,
            }
        )
        + "\n"
    )
    assert process.returncode == exit_code, (label, process.returncode, process.stderr)
    assert len(workers) == 1 and workers[0] != os.getpid()
    return json.loads(process.stdout) if exit_code == 0 else None


def case(directory, adapter, scenario):
    ledger = Orders(directory / "business.sqlite")
    ledger.initialize()

    def run(label, phase, **fields):
        return execute(directory, adapter, label, phase, ref=reference, **fields)

    opened = execute(directory, adapter, "prepare", "prepare")
    reference, current = opened["ref"], opened
    assert not ledger.evidence()
    assert run("reopen", "observe") == current
    parked = None
    for stage in ("reserve", "release"):
        assert current["state"] == "waiting_approval", current
        target = current["target"]
        assert target["step"] == stage
        before = ledger.evidence()
        if stage == "release":
            (reserve,) = before
            assert reserve["step"] == "reserve"
            original = target["arguments"]["original"]
            assert original["effect_key"] == reserve["effect_key"]
            assert original["result"] == reserve["result"]
        approved = not (scenario == "deny-release" and stage == "release")
        command = {**target, "command_id": f"approve-{stage}", "approved": approved}
        wrong = {**command, "digest": "0" * 64, "command_id": f"wrong-{stage}"}
        assert run(f"{stage}-wrong-digest", "approve", command=wrong) == {
            "state": "command_refused"
        }
        assert ledger.evidence() == before
        if scenario.startswith(stage + "-"):
            run(f"{stage}-crash", "approve", command=command, fault=scenario, exit_code=CRASH_EXIT)
            committed = ledger.evidence()
            assert len(committed) == len(before) + int(scenario.endswith("-after"))
            waiting = run(f"{stage}-recover", "resume")
            assert waiting["state"] == "waiting_reconciliation", waiting
            assert waiting["target"] == target and waiting["result"] is None
            assert run(f"{stage}-reopen", "resume") == waiting
            replayed = run(f"{stage}-approval-after-crash", "approve", command=command)
            assert replayed.pop("command_receipt") and replayed == waiting
            assert ledger.evidence() == committed
            parked = {"step": stage, "writes": len(committed)}
            if scenario.endswith("-before"):
                unproven = {
                    **target,
                    "command_id": "unproven-confirmation",
                    "result": committed[0]["result"],
                }
                assert run(f"{stage}-unproven-effect", "confirm", command=unproven) == {
                    "state": "command_refused"
                }
                current = waiting
                break
            confirmation = {
                **target,
                "command_id": f"confirm-{stage}",
                "result": committed[-1]["result"],
            }
            invalid = {**confirmation, "action_id": "wrong"}
            assert run(f"{stage}-wrong-effect", "confirm", command=invalid) == {
                "state": "command_refused"
            }
            forged_result = {**confirmation, "result": {**confirmation["result"], "receipt_id": 99}}
            assert run(f"{stage}-wrong-receipt", "confirm", command=forged_result) == {
                "state": "command_refused"
            }
            current = run(f"{stage}-confirmed", "confirm", command=confirmation)
            assert run(f"{stage}-confirm-replayed", "confirm", command=confirmation) == current
            assert ledger.evidence() == committed
        else:
            current = run(f"{stage}-decision", "approve", command=command)
            after = ledger.evidence()
            assert run(f"{stage}-replayed", "approve", command=command) == current
            assert current["command_receipt"] and len(after) == len(before) + int(approved)
            assert ledger.evidence() == after
    final = ledger.evidence()
    state, steps = {
        "deny-release": ("rejected", ["reserve"]),
        "release-before": ("waiting_reconciliation", ["reserve"]),
    }.get(scenario, ("succeeded", ["reserve", "release"]))
    assert current["state"] == state
    assert [item["step"] for item in final] == steps
    assert current["result"] == (final[-1]["result"] if state == "succeeded" else None)
    return {"state": state, "crash": parked, "ledger": final, "result": current["result"]}


def main():
    if not __debug__:
        raise RuntimeError("The comparison requires Python assertions")
    if sys.argv[1:2] == ["--worker"]:
        adapter, directory, payload = sys.argv[2:]
        worker(adapter, Path(directory), json.loads(payload))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, choices=range(1, 6), default=3)
    parser.add_argument("--adapter", choices=ADAPTERS)
    parser.add_argument("--case", choices=CASES)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    # The same effect identifier can produce more than one external write.
    calibration = Orders(output / "duplicate-calibration.sqlite")
    calibration.initialize()
    for _ in range(2):
        calibration.write("reserve", "duplicate-key")
    assert [item["result"]["receipt_id"] for item in calibration.evidence()] == [1, 2]
    paths = sorted(Path(__file__).resolve().parent.glob("*.py"))
    paths.extend(
        Path(__file__).resolve().parents[1] / name
        for name in ("recovery_comparison/fixture.py", "unknown_effect_comparison/fixture.py")
    )
    base = Path(__file__).resolve().parents[2]
    report = {
        "schema_version": 1,
        "python": platform.python_version(),
        "sqlite": sqlite3.sqlite_version,
        "platform": platform.platform(),
        "versions": {
            key: version(key)
            for key in (
                "relf-agent",
                "langgraph",
                "langgraph-checkpoint",
                "langgraph-checkpoint-sqlite",
            )
        },
        "inputs": {str(p.relative_to(base)): sha256(p.read_bytes()).hexdigest() for p in paths},
        "results": [],
    }
    for repeat in range(1, args.repetitions + 1):
        for adapter in (args.adapter,) if args.adapter else ADAPTERS:
            for scenario in (args.case,) if args.case else CASES:
                directory = output / f"{repeat}-{adapter}-{scenario}"
                directory.mkdir()
                item = {"adapter": adapter, "scenario": scenario, "repeat": repeat}
                try:
                    item.update(case(directory, adapter, scenario), passed=True)
                except (AssertionError, OSError, ValueError, subprocess.TimeoutExpired) as error:
                    item.update(passed=False, error=str(error))
                report["results"].append(item)
    report["passed"] = sum(item["passed"] for item in report["results"])
    report["total"] = len(report["results"])
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"{report['passed']}/{report['total']} passed. {output / 'report.json'}")
    return int(report["passed"] != report["total"])


if __name__ == "__main__":
    raise SystemExit(main())
