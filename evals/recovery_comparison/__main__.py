"""Run the order release comparison in freshly opened worker processes."""

import argparse
import hashlib
import json
import os
import platform
import sqlite3
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

from .fixture import BUSINESS_RECEIPT, CRASH_EXIT, ApprovalMismatch, Ledger, encode

CASES = {"approve": (True, False), "reject": (False, False), "commit-before-return": (True, True)}
ADAPTERS = ("relf", "langgraph-replay", "langgraph-lookup")
AGENTSCOPE_ADAPTERS = ("agentscope-replay", "agentscope-lookup")


def worker(adapter, directory, request):
    ledger = Ledger(directory / "business.sqlite")
    args = (directory, ledger, request["phase"], request.get("ref"), request.get("command"))
    try:
        if adapter == "relf":
            from .relf_workflow import step

            view = step(*args, crash=request.get("crash", False))
        else:
            if adapter.startswith("agentscope-"):
                from .agentscope_workflow import step
            else:
                from .langgraph_workflow import step

            view = step(
                *args, crash=request.get("crash", False), probe_receipt=adapter.endswith("lookup")
            )
    except ApprovalMismatch:
        view = {"state": "approval_mismatch"}
    print(encode(view))


def invoke(directory, adapter, label, phase, *, expect_exit=0, **fields):
    request = {"phase": phase, **fields}
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "evals.recovery_comparison",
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
        check=False,
        timeout=30,
    )
    (directory / f"{label}.json").write_text(
        json.dumps(
            {
                "request": request,
                "exit": result.returncode,
                "stdout": result.stdout,
                "stderr": result.stderr,
            },
            indent=2,
        )
        + "\n"
    )
    if result.returncode != expect_exit:
        raise AssertionError(f"{label}: expected exit {expect_exit}, got {result.returncode}")
    return json.loads(result.stdout) if expect_exit == 0 else None


def run_case(directory, adapter, name):
    approved, crash = CASES[name]
    ledger = Ledger(directory / "business.sqlite")
    pristine = ledger.evidence()
    opening = invoke(directory, adapter, "01-prepare", "prepare")
    assert opening["state"] == "waiting_approval" and ledger.evidence() == pristine
    reference = opening["ref"]
    assert invoke(directory, adapter, "02-reopen", "observe", ref=reference) == opening
    approval = {**opening["approval"], "command_id": "decision-102", "approved": approved}
    wrong = {**approval, "digest": "0" * 64, "command_id": "wrong-digest"}
    assert invoke(
        directory, adapter, "03-wrong-digest", "decide", ref=reference, command=wrong
    ) == {"state": "approval_mismatch"}
    assert ledger.evidence() == pristine
    observed_commit = None
    if crash:
        invoke(
            directory,
            adapter,
            "04-crash",
            "decide",
            ref=reference,
            command=approval,
            crash=True,
            expect_exit=CRASH_EXIT,
        )
        observed_commit = ledger.evidence()
        assert observed_commit["business_receipts"] == [BUSINESS_RECEIPT]
        assert observed_commit["write_attempts"] == 1
        observed = invoke(
            directory, adapter, "05-observe-before-recovery", "observe", ref=reference
        )
        assert observed["ref"] == reference
        assert observed["state"] in {"running", "waiting_reconciliation"}
        assert observed["result"] is None and ledger.evidence() == observed_commit
    first = invoke(
        directory, adapter, "06-apply-or-recover", "decide", ref=reference, command=approval
    )
    final_effect = ledger.evidence()
    repeated = invoke(
        directory, adapter, "07-duplicate-approval", "decide", ref=reference, command=approval
    )
    assert first == repeated and first["approval_receipt"] and first["ref"] == reference
    assert final_effect == ledger.evidence()
    assert first["state"] == ("succeeded" if approved else "rejected")
    assert first["result"] == (BUSINESS_RECEIPT if approved else None)
    assert final_effect["business_receipts"] == ([BUSINESS_RECEIPT] if approved else [])
    assert bool(final_effect["write_attempts"]) == approved
    if not approved:
        assert final_effect == pristine
    return {
        "state": first["state"],
        "native_state": first.get("native_state", first["state"]),
        "approval_survived_reopen": True,
        "mismatched_digest_rejected": True,
        "duplicate_approval_replayed": True,
        "exit_after_commit": CRASH_EXIT if crash else None,
        "effect_at_crash": observed_commit,
        **final_effect,
    }


def main():
    if not __debug__:
        raise RuntimeError("The comparison requires Python assertions")
    if sys.argv[1:2] == ["--worker"]:
        adapter, directory, payload = sys.argv[2:]
        worker(adapter, Path(directory), json.loads(payload))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="New result directory")
    parser.add_argument("--repetitions", type=int, choices=range(1, 11), default=1)
    parser.add_argument("--adapter", action="append", choices=(*ADAPTERS, *AGENTSCOPE_ADAPTERS))
    args = parser.parse_args()
    adapters = tuple(dict.fromkeys(args.adapter or ADAPTERS))
    packages = []
    if "relf" in adapters:
        packages.append("relf-agent")
    if any(adapter.startswith("langgraph") for adapter in adapters):
        packages.extend(("langgraph", "langgraph-checkpoint", "langgraph-checkpoint-sqlite"))
    if any(adapter in AGENTSCOPE_ADAPTERS for adapter in adapters):
        import agentscope

        packages.append("agentscope")
    output = args.output.resolve()
    report = {
        "schema_version": 1,
        "python": platform.python_version(),
        "sqlite": sqlite3.sqlite_version,
        "platform": platform.platform(),
        "versions": {name: version(name) for name in packages},
        "results": [],
    }
    if "agentscope" in packages:
        report["agentscope_code_version"] = agentscope.__version__
        report["fixture_sha256"] = {
            name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()
            for name in ("__main__.py", "fixture.py", "agentscope_workflow.py", "relf_workflow.py")
        }
    output.mkdir(parents=True, exist_ok=False)
    for repeat in range(1, args.repetitions + 1):
        for adapter in adapters:
            for name in CASES:
                directory = output / f"{repeat}-{adapter}-{name}"
                directory.mkdir()
                record = {"adapter": adapter, "case": name, "repeat": repeat}
                try:
                    record.update(run_case(directory, adapter, name), passed=True)
                except (AssertionError, OSError, ValueError, subprocess.TimeoutExpired) as error:
                    record.update(passed=False, error_type=type(error).__name__, error=str(error))
                report["results"].append(record)
    report["passed"] = sum(result["passed"] for result in report["results"])
    report["total"] = len(report["results"])
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"{report['passed']}/{report['total']} passed. {output / 'report.json'}")
    return int(report["passed"] != report["total"])


if __name__ == "__main__":
    raise SystemExit(main())
