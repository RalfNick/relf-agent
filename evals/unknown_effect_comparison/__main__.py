"""Compare manual recovery of a write with no deduplication or query port."""

import argparse
import json
import os
import platform
import sqlite3
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

from evals.recovery_comparison.fixture import CRASH_EXIT, encode

from .fixture import ConfirmationRejected, WriteOnlyOrders, initialize, operator_evidence

ADAPTERS = ("relf", "langgraph")
FAULTS = ("before-write", "after-write")


def worker(adapter, directory, request):
    if adapter == "relf":
        from .relf_workflow import step
    else:
        from .langgraph_workflow import step

    orders = WriteOnlyOrders(directory / "orders.sqlite", request.get("fault"))
    try:
        result = step(
            directory, orders, request["phase"], request.get("ref"), request.get("command")
        )
    except ConfirmationRejected:
        result = {"state": "confirmation_rejected"}
    print(encode(result))


def invoke(directory, adapter, label, phase, *, expect_exit=0, **fields):
    request = {"phase": phase, **fields}
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "evals.unknown_effect_comparison",
            "--worker",
            adapter,
            str(directory),
            encode(request),
        ],
        env={
            **os.environ,
            "LANGGRAPH_STRICT_MSGPACK": "true",
            "LANGSMITH_TRACING": "false",
            "LANGCHAIN_TRACING_V2": "false",
        },
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    (directory / f"{label}.json").write_text(
        json.dumps(
            {
                "request": request,
                "exit": completed.returncode,
                "stdout": completed.stdout,
                "stderr": completed.stderr,
            },
            indent=2,
        )
        + "\n"
    )
    if completed.returncode != expect_exit:
        raise AssertionError(f"{label}: expected exit {expect_exit}, got {completed.returncode}")
    return json.loads(completed.stdout) if expect_exit == 0 else None


def run_case(directory, adapter, fault):
    ledger = directory / "orders.sqlite"
    initialize(ledger)
    opened = invoke(directory, adapter, "01-prepare", "prepare")
    assert opened["state"] == "waiting_approval" and operator_evidence(ledger) == []
    reference, action = opened["ref"], opened["action_id"]
    approval = {**opened["approval"], "approved": True, "command_id": "approve-release"}
    invoke(
        directory,
        adapter,
        "02-crash",
        "approve",
        ref=reference,
        command=approval,
        fault=fault,
        expect_exit=CRASH_EXIT,
    )
    committed = operator_evidence(ledger)
    assert len(committed) == int(fault == "after-write")
    original = invoke(directory, adapter, "03-observe-intent", "observe", ref=reference)
    assert (original["ref"], original["action_id"], original["state"], original["result"]) == (
        reference,
        action,
        "running",
        None,
    )
    if adapter == "relf":
        assert (original["action_status"], original["attempt_count"]) == ("executing", 1)
    else:
        assert original["intent"] == action
    parked = invoke(directory, adapter, "04-resume", "resume", ref=reference)
    assert (parked["ref"], parked["action_id"], parked["state"], parked["result"]) == (
        reference,
        action,
        "waiting_reconciliation",
        None,
    )
    assert parked["action_status"] == "outcome_unknown"
    if adapter == "relf":
        assert parked["attempt_count"] == 1
    assert invoke(directory, adapter, "05-reopen-again", "resume", ref=reference) == parked
    assert operator_evidence(ledger) == committed
    final_state = parked["state"]
    if committed:
        confirmation = {
            "action_id": action,
            "result": committed[0],
            "command_id": "confirmed-release",
        }
        wrong_action = {**confirmation, "action_id": "other-action"}
        assert invoke(
            directory,
            adapter,
            "06-reject-wrong-action",
            "confirm",
            ref=reference,
            command=wrong_action,
        ) == {"state": "confirmation_rejected"}
        assert (
            invoke(directory, adapter, "07-observe-before-confirm", "observe", ref=reference)
            == parked
        )
        done = invoke(
            directory, adapter, "08-manual-confirm", "confirm", ref=reference, command=confirmation
        )
        assert (done["ref"], done["action_id"], done["state"], done["result"]) == (
            reference,
            action,
            "succeeded",
            committed[0],
        )
        assert done["confirmation_receipt"]
        assert (
            invoke(
                directory,
                adapter,
                "09-duplicate-confirmation",
                "confirm",
                ref=reference,
                command=confirmation,
            )
            == done
        )
        conflicting = {**confirmation, "result": {**committed[0], "receipt_id": 99}}
        assert invoke(
            directory, adapter, "10-reject-conflict", "confirm", ref=reference, command=conflicting
        ) == {"state": "confirmation_rejected"}
        final = invoke(directory, adapter, "11-observe-confirmed", "observe", ref=reference)
        assert final == {key: value for key, value in done.items() if key != "confirmation_receipt"}
        if adapter == "relf":
            assert final["attempt_count"] == 1
        final_state = done["state"]
    assert operator_evidence(ledger) == committed
    return {
        "business_writes_at_exit": len(committed),
        "business_writes_at_end": len(operator_evidence(ledger)),
        "state_after_two_reopens": parked["state"],
        "original_action_preserved": True,
        "confirmed_by_operator": bool(committed),
        "state_at_end": final_state,
    }


def main():
    if not __debug__:
        raise RuntimeError("The comparison requires Python assertions")
    if sys.argv[1:2] == ["--worker"]:
        adapter, directory, data = sys.argv[2:]
        worker(adapter, Path(directory), json.loads(data))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="New result directory")
    parser.add_argument("--repetitions", type=int, choices=range(1, 11), default=1)
    parser.add_argument("--adapter", choices=ADAPTERS, action="append")
    args = parser.parse_args()
    adapters = tuple(dict.fromkeys(args.adapter or ADAPTERS))
    names = (["relf-agent"] if "relf" in adapters else []) + (
        ["langgraph", "langgraph-checkpoint", "langgraph-checkpoint-sqlite"]
        if "langgraph" in adapters
        else []
    )
    output = args.output.resolve()
    report = {
        "schema_version": 1,
        "python": platform.python_version(),
        "platform": platform.platform(),
        "sqlite": sqlite3.sqlite_version,
        "versions": {name: version(name) for name in names},
        "results": [],
    }
    output.mkdir(parents=True, exist_ok=False)
    for repeat in range(1, args.repetitions + 1):
        for adapter in adapters:
            for fault in FAULTS:
                directory = output / f"{repeat}-{adapter}-{fault}"
                directory.mkdir()
                entry = {"repeat": repeat, "adapter": adapter, "fault": fault}
                try:
                    entry.update(run_case(directory, adapter, fault), passed=True)
                except (AssertionError, OSError, ValueError, subprocess.TimeoutExpired) as exc:
                    entry.update(passed=False, error_type=type(exc).__name__, error=str(exc))
                report["results"].append(entry)
    report["passed"] = sum(item["passed"] for item in report["results"])
    report["total"] = len(report["results"])
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"{report['passed']}/{report['total']} passed. {output / 'report.json'}")
    return int(report["passed"] != report["total"])


if __name__ == "__main__":
    raise SystemExit(main())
