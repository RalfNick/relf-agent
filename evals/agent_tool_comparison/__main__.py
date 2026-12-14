"""Run both installed runtimes against an identical streamed expert order fixture."""

import argparse
import asyncio
import hashlib
import json
import os
import platform
import subprocess
import sys
from collections import Counter
from importlib.metadata import version
from pathlib import Path

from evals.recovery_comparison.fixture import CRASH_EXIT

from .fixture import (
    CASES,
    CLARIFICATION,
    CRASH_AFTER_COMMIT,
    CRASH_PROBE,
    LOOKUP_BEFORE_WRITE,
    ORDER,
    PAUSED,
    PROGRESS,
    REFUSED,
    RELEASED,
    STOCK,
    WITHHOLD_RECEIPT,
    Ledger,
    encode,
)

ADAPTERS = ("relf", "openai")
CRASH_MODES = ("relf", "openai-replay", "openai-lookup")


def worker(adapter, case, directory, phase):
    if adapter == "relf":
        from .relf_agent_tools import run
    else:
        from .openai_agent_tools import run
    result = asyncio.run(run(case, directory, phase))
    print(encode({"pid": os.getpid(), **result}))


def stage(adapter, case, directory, phase, *, label=None, expected_exit=0):
    label = phase if label is None else label
    command = [
        sys.executable,
        "-m",
        "evals.agent_tool_comparison",
        "--worker",
        adapter,
        case,
        str(directory),
        phase,
    ]
    with (
        (directory / f"{label}.stdout").open("w") as out,
        (directory / f"{label}.stderr").open("w") as err,
    ):
        completed = subprocess.run(command, stdout=out, stderr=err, timeout=60, check=False)
    if completed.returncode != expected_exit:
        raise ValueError(
            f"{label} exited {completed.returncode}; expected {expected_exit}. See {label}.stderr."
        )
    if expected_exit:
        return {"exit_code": completed.returncode}
    return json.loads((directory / f"{label}.stdout").read_text())


def audited(directory):
    return [json.loads(line) for line in (directory / "audit.jsonl").read_text().splitlines()]


def model_counts(directory):
    return dict(Counter(row["event"] for row in audited(directory) if row["event"] in PROGRESS))


def evaluate(adapter, case, directory):
    ledger = Ledger(directory / "business.sqlite")
    initial = stage(adapter, case, directory, "start")
    checks = [initial]
    attempts = [ledger.evidence()["write_attempts"]]
    models = [model_counts(directory)]
    assert attempts == [0]
    if case in PAUSED:
        assert initial["state"] == "waiting_approval" and initial["approval"]
        assert initial["progress"] and set(PROGRESS.values()) <= set(initial["progress"])
        assert models == [{"manager": 1, "stock": 1, "billing": 1}]
        checkpoint = directory / "checkpoint.json"
        original_digest = hashlib.sha256(checkpoint.read_bytes()).hexdigest()
        phases = ["resume", "replay"] if case == "approve" else ["resume"]
        final = {
            "order": ORDER,
            "stock": STOCK,
            "billing": RELEASED if case == "approve" else REFUSED,
        }
        for phase in phases:
            result = stage(adapter, case, directory, phase)
            assert result["approval"] == initial["approval"]
            assert result["state"] == "succeeded" and result["result"] == final, result
            assert hashlib.sha256(checkpoint.read_bytes()).hexdigest() == original_digest
            checks.append(result)
            attempts.append(ledger.evidence()["write_attempts"])
            models.append(model_counts(directory))
        if case == "approve":
            assert attempts[:2] == [0, 1]
            if adapter == "relf":
                assert attempts[2] == 1 and checks[1]["receipt"] == checks[2]["receipt"]
        else:
            assert attempts == [0, 0]
    elif case == "direct":
        assert initial["state"] == "succeeded" and initial["result"] == CLARIFICATION
        assert models == [{"manager": 1}]
    else:
        assert initial["state"] == "failed" and initial["result"] is None, initial
        assert models == [{"manager": 1}]
    assert len({item["pid"] for item in checks}) == len(checks)
    evidence = ledger.evidence()
    releases = [row for row in audited(directory) if row["event"] == "release"]
    assert len(releases) == evidence["write_attempts"]
    expected_business_receipts = [RELEASED["receipt"]] if case == "approve" else []
    assert evidence["business_receipts"] == expected_business_receipts
    return {
        "states": [item["state"] for item in checks],
        "final_result": checks[-1]["result"],
        "model_calls_after_stages": models,
        "attempt_counts_after_stages": attempts,
        "business_changes": len(expected_business_receipts),
        "initial_progress": initial["progress"],
        "initial_error": initial.get("error"),
        "processes": len(checks),
    }


def delegation_gate(directory):
    ledger = Ledger(directory / "business.sqlite")
    first = stage("openai", "delegation-gate", directory, "start")
    at_first_gate = model_counts(directory)
    assert first["approval_name"] == "billing" and first["state"] == "waiting_approval"
    assert "billing" not in at_first_gate
    second = stage("openai", "delegation-gate", directory, "resume")
    assert first["pid"] != second["pid"]
    assert second["approval_name"] == "release_order" and second["state"] == "waiting_approval"
    at_second_gate = model_counts(directory)
    assert at_second_gate.get("billing") == 1 and ledger.evidence()["write_attempts"] == 0
    return {
        "approvals": [first["approval_name"], second["approval_name"]],
        "model_calls_at_gates": [at_first_gate, at_second_gate],
        "business_changes": 0,
        "processes": 2,
    }


def evaluate_crash(mode, directory):
    """Recover the original specialist call after a proven business commit."""
    adapter = "relf" if mode == "relf" else "openai"
    ledger = Ledger(directory / "business.sqlite")
    (directory / CRASH_PROBE).touch()
    stages = []

    def observe(label, result):
        counts = Counter(row["event"] for row in audited(directory))
        effects = ledger.evidence()
        assert counts["release"] == effects["write_attempts"]
        assert counts["receipt_lookup"] == effects["receipt_lookups"]
        stages.append(
            {
                "stage": label,
                **result,
                **effects,
                "handler_entries": counts["release_handler"],
                "model_calls": model_counts(directory),
            }
        )
        return stages[-1]

    initial = observe("start", stage(adapter, "approve", directory, "start"))
    assert initial["state"] == "waiting_approval" and initial["approval"]
    assert initial["write_attempts"] == 0 and initial["business_receipts"] == []
    assert initial["model_calls"] == {"manager": 1, "stock": 1, "billing": 1}
    checkpoint = directory / "checkpoint.json"
    checkpoint_hash = hashlib.sha256(checkpoint.read_bytes()).hexdigest()
    fault = directory / CRASH_AFTER_COMMIT
    fault.touch()
    try:
        crashed = observe(
            "crash",
            stage(adapter, "approve", directory, "resume", label="crash", expected_exit=CRASH_EXIT),
        )
    finally:
        fault.unlink()
    assert crashed["write_attempts"] == crashed["handler_entries"] == 1
    assert crashed["receipt_lookups"] == 0 and crashed["business_receipts"] == [RELEASED["receipt"]]
    assert crashed["model_calls"] == initial["model_calls"]
    assert hashlib.sha256(checkpoint.read_bytes()).hexdigest() == checkpoint_hash

    if mode == "relf":
        withheld = directory / WITHHOLD_RECEIPT
        withheld.touch()
        try:
            paused = observe(
                "withheld-receipt",
                stage(adapter, "approve", directory, "resume", label="withheld-receipt"),
            )
        finally:
            withheld.unlink()
        assert paused["state"] == "waiting_reconciliation" and paused["result"] is None, paused
        assert (
            paused["write_attempts"] == paused["handler_entries"] == paused["receipt_lookups"] == 1
        )
        assert paused["model_calls"] == initial["model_calls"]
        assert paused["effect"]["status"] == "outcome_unknown"
        assert paused["held_credits"] > 0
    elif mode == "openai-lookup":
        (directory / LOOKUP_BEFORE_WRITE).touch()

    final = {"order": ORDER, "stock": STOCK, "billing": RELEASED}
    for phase in ("resume", "replay"):
        recovered = observe(phase, stage(adapter, "approve", directory, phase))
        assert recovered["approval"] == initial["approval"], recovered
        assert recovered["state"] == "succeeded" and recovered["result"] == final, recovered
        assert recovered["business_receipts"] == crashed["business_receipts"]
        assert hashlib.sha256(checkpoint.read_bytes()).hexdigest() == checkpoint_hash
    first, repeated = stages[-2:]
    if mode == "relf":
        assert first["receipt"] == paused["receipt"] == repeated["receipt"]
        for item in (paused, first, repeated):
            for key in ("action_id", "owner", "digest", "effect_key"):
                assert item["effect"][key] == initial["effect"][key]
            assert item["effect"]["attempts"] == 1
        assert first["effect"]["status"] == repeated["effect"]["status"] == "completed"
        assert first["held_credits"] == repeated["held_credits"] == 0
        assert repeated["model_calls"] == first["model_calls"]
    expected = {
        "relf": (1, 2, 1),
        "openai-replay": (3, 0, 3),
        "openai-lookup": (1, 2, 3),
    }
    actual = tuple(
        repeated[field] for field in ("write_attempts", "receipt_lookups", "handler_entries")
    )
    assert actual == expected[mode], (mode, actual)
    assert repeated["business_receipts"] == [RELEASED["receipt"]]
    worker_pids = [item["pid"] for item in stages if "pid" in item]
    assert len(set(worker_pids)) == len(worker_pids)
    return {
        "checkpoint_sha256": checkpoint_hash,
        "fault_exit_code": crashed["exit_code"],
        "business_changes": len(repeated["business_receipts"]),
        "stages": stages,
    }


def report_row(check, arguments, **identity):
    try:
        return identity | check(*arguments) | {"passed": True}
    except (AssertionError, OSError, ValueError, subprocess.SubprocessError) as error:
        return identity | {"passed": False, "failure": f"{type(error).__name__}: {error}"}


def main():
    if not __debug__:
        raise RuntimeError("The comparison requires Python assertions")
    if len(sys.argv) == 6 and sys.argv[1] == "--worker":
        _, _, adapter, case, directory, phase = sys.argv
        worker(adapter, case, Path(directory), phase)
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=1)
    parser.add_argument(
        "--commit-crash", action="store_true", help="Run the post-commit crash comparison"
    )
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be positive")
    output = args.output.resolve()
    output.mkdir(parents=True)
    cases, predispatch, crashes = [], [], []
    for number in range(1, args.repetitions + 1):
        if args.commit_crash:
            for mode in CRASH_MODES:
                label = f"{number}-{mode}-commit-crash"
                directory = output / label
                directory.mkdir()
                crashes.append(report_row(evaluate_crash, (mode, directory), id=label, mode=mode))
            continue
        for case in CASES:
            for adapter in ADAPTERS:
                label = f"{number}-{adapter}-{case}"
                directory = output / label
                directory.mkdir()
                cases.append(
                    report_row(
                        evaluate,
                        (adapter, case, directory),
                        id=label,
                        framework=adapter,
                        case=case,
                    )
                )
        label = f"{number}-openai-delegation-gate"
        directory = output / label
        directory.mkdir()
        predispatch.append(report_row(delegation_gate, (directory,), id=label))
    paths = (
        *Path(__file__).parent.glob("*.py"),
        Path("evals/handoff_comparison/requirements.txt"),
        Path("evals/handoff_comparison/openai_team.py"),
        Path("evals/recovery_comparison/fixture.py"),
        Path("evals/team_comparison/fixture.py"),
    )
    report = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "versions": {name: version(name) for name in ("relf-agent", "openai-agents", "openai")},
        "inputs": {
            str(path.resolve().relative_to(Path.cwd())): hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
            for path in sorted(paths)
        },
        "repetitions": args.repetitions,
        "paired": {
            "passed": sum(row["passed"] for row in cases),
            "total": len(cases),
            "rows": cases,
        },
        "openai_delegation_gate": {
            "passed": sum(row["passed"] for row in predispatch),
            "total": len(predispatch),
            "rows": predispatch,
        },
    }
    if args.commit_crash:
        report["crash_recovery"] = {
            "passed": sum(row["passed"] for row in crashes),
            "total": len(crashes),
            "rows": crashes,
        }
    dest = output / "summary.json"
    dest.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    if args.commit_crash:
        print(f"{report['crash_recovery']['passed']}/{len(crashes)} post-commit recoveries; {dest}")
    else:
        print(
            f"{report['paired']['passed']}/{len(cases)} paired; "
            f"{report['openai_delegation_gate']['passed']}/{len(predispatch)} delegation gates; {dest}"
        )
    return int(not all(row["passed"] for row in [*cases, *predispatch, *crashes]))


if __name__ == "__main__":
    sys.exit(main())
