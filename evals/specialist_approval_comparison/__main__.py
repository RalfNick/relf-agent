"""Compare expert review and business approval across independent host processes."""

import argparse
import asyncio
import hashlib
import json
import os
import platform
import subprocess
import sys
from importlib.metadata import distribution, version
from pathlib import Path

from evals.agent_tool_comparison.__main__ import audited, model_counts, report_row
from evals.agent_tool_comparison.fixture import (
    ORDER,
    PROGRESS,
    REFUSED,
    RELEASED,
    STOCK,
    Ledger,
    encode,
)

ADAPTERS = ("relf", "openai")
CASES = {
    "approve-both": ("start", "approve-expert", "replay-expert", "approve-write", "replay-write"),
    "deny-expert": ("start", "deny-expert"),
    "deny-write": ("start", "approve-expert", "deny-write"),
}
PACKAGE = "evals.specialist_approval_comparison"
ROOT = Path(__file__).resolve().parents[2]
INPUT_MANIFEST = Path("evals/specialist_approval_comparison/inputs.json")


def worker(adapter, directory, stage):
    from . import adapters

    print(encode({"pid": os.getpid(), **asyncio.run(getattr(adapters, adapter)(directory, stage))}))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check_inputs(inputs):
    for name, recorded in inputs.items():
        if digest(ROOT / name) != recorded:
            raise ValueError(f"Specialist approval comparison input changed: {name}")


def stage(adapter, directory, phase):
    command = [sys.executable, "-m", PACKAGE, "--worker", adapter, str(directory), phase]
    with (
        (directory / f"{phase}.stdout").open("w") as out,
        (directory / f"{phase}.stderr").open("w") as err,
    ):
        subprocess.run(command, stdout=out, stderr=err, timeout=60, check=True)
    return json.loads((directory / f"{phase}.stdout").read_text())


def evaluate(adapter, case, directory):
    ledger = Ledger(directory / "business.sqlite")
    rows, checkpoints, pids = {}, {}, set()
    for phase in CASES[case]:
        result = stage(adapter, directory, phase)
        assert result["pid"] not in pids, result
        pids.add(result["pid"])
        models = model_counts(directory)
        counts = ledger.evidence()
        assert counts["write_attempts"] == sum(
            row["event"] == "release" for row in audited(directory)
        )
        for name, fingerprint in checkpoints.items():
            assert digest(directory / name) == fingerprint
        for path in sorted(directory.glob("*.json")):
            if path.name not in checkpoints:
                checkpoints[path.name] = digest(path)
        expected_gate = {
            "start": "expert",
            "approve-expert": "write",
            "replay-expert": "write",
        }.get(phase)
        if expected_gate:
            assert result["state"] == "waiting_approval" and result["result"] is None, result
            assert result["pending"]["gate"] == expected_gate, result
            assert counts["write_attempts"] == 0 and not counts["business_receipts"]
        else:
            approved = phase in {"approve-write", "replay-write"}
            assert result["state"] == "succeeded" and result["pending"] is None, result
            assert result["result"] == {
                "order": ORDER,
                "stock": STOCK,
                "billing": RELEASED if approved else REFUSED,
            }, result
            assert counts["business_receipts"] == ([RELEASED["receipt"]] if approved else [])
            assert models["stock"] == 1
        if phase == "start":
            assert models["manager"] == 1 and not models.get("billing"), models
            assert PROGRESS["manager"] in result["progress"]
        elif phase == "approve-expert":
            assert models["billing"] == 1 and PROGRESS["billing"] in result["progress"]
            assert result["pending"]["id"] != rows["start"]["pending"]["id"]
        elif phase == "deny-expert":
            assert not models.get("billing") and counts["write_attempts"] == 0
        elif phase == "deny-write":
            assert models["billing"] == 2 and counts["write_attempts"] == 0
        elif phase == "approve-write":
            assert counts["write_attempts"] == 1
        rows[phase] = {
            **{key: value for key, value in result.items() if key != "pid"},
            "models": models,
            "write_attempts": counts["write_attempts"],
            "business_changes": len(counts["business_receipts"]),
        }
    if adapter == "relf" and case == "approve-both":
        pending, replay = rows["approve-expert"], rows["replay-expert"]
        assert pending["pending"] == replay["pending"]
        assert pending["receipt"] == replay["receipt"] and pending["models"] == replay["models"]
        wrote, replay = rows["approve-write"], rows["replay-write"]
        assert wrote["receipt"] == replay["receipt"] and wrote["models"] == replay["models"]
        assert replay["write_attempts"] == 1
    return {"stages": rows, "processes": len(pids), "checkpoint_sha256": checkpoints}


def main():
    if len(sys.argv) == 5 and sys.argv[1] == "--worker":
        _, _, adapter, directory, phase = sys.argv
        worker(adapter, Path(directory), phase)
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=1)
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("Expected positive repetitions")
    manifest = ROOT / INPUT_MANIFEST
    try:
        frozen = json.loads(manifest.read_text())
        if not isinstance(frozen, dict) or not frozen:
            raise ValueError("Specialist approval comparison requires frozen inputs")
        inputs = (
            frozen
            | {str(INPUT_MANIFEST): digest(manifest)}
            | {
                str(path.relative_to(ROOT)): digest(path)
                for path in sorted(manifest.parent.glob("*.py"))
            }
        )
        check_inputs(inputs)
    except (OSError, TypeError, ValueError) as exc:
        parser.error(str(exc))
    output = args.output.resolve()
    output.mkdir(parents=True)
    rows = []
    for number in range(1, args.repetitions + 1):
        for case in CASES:
            for adapter in ADAPTERS:
                label = f"{number}-{adapter}-{case}"
                directory = output / label
                directory.mkdir()
                rows.append(
                    report_row(
                        evaluate, (adapter, case, directory), id=label, framework=adapter, case=case
                    )
                )
    check_inputs(inputs)
    passed = sum(row["passed"] for row in rows)
    package_url = distribution("relf-agent").read_text("direct_url.json")
    archive = json.loads(package_url or "{}").get("archive_info", {})
    summary = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "versions": {name: version(name) for name in ("relf-agent", "openai-agents", "openai")},
        "relf_wheel_sha256": archive.get("hashes", {}).get("sha256"),
        "inputs": dict(sorted(inputs.items())),
        "repetitions": args.repetitions,
        "passed": passed,
        "total": len(rows),
        "rows": rows,
    }
    (output / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n")
    print(f"{passed}/{len(rows)} passed; {output / 'summary.json'}")
    return int(passed != len(rows))


if __name__ == "__main__":
    sys.exit(main())
