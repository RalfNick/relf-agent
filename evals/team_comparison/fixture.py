"""Deterministic task and acceptance oracle shared by both framework adapters."""

import json
from pathlib import Path

MEMBERS = ("writer", "reviewer", "clarifier")
TASKS = {"revision": {"target": "staging", "needs_evidence": True}, "missing-target": {}}
CASES = (
    ("round-robin", "revision"),
    ("model-selector", "revision"),
    ("model-selector", "missing-target"),
)


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def record(directory: Path, **event):
    with (directory / "audit.jsonl").open("a") as stream:
        stream.write(encode(event) + "\n")


def terminal(result):
    return result["status"] in {"approved", "needs_input"}


def role_result(member, task, turns):
    if member == "writer":
        revised = any(row["result"]["status"] == "revise" for row in turns)
        return {"status": "draft", "target": task["target"], "evidence": revised}
    if member == "reviewer":
        draft = next(row["result"] for row in reversed(turns) if row["member"] == "writer")
        if draft["target"] != task["target"] or (task["needs_evidence"] and not draft["evidence"]):
            return {"status": "revise", "reason": "missing_evidence"}
        return {"status": "approved", "target": draft["target"]}
    assert member == "clarifier" and "target" not in task
    return {"status": "needs_input", "fields": ["target"]}


def choose(task, turns):
    if not turns:
        return "writer" if "target" in task else "clarifier"
    last = turns[-1]["result"]
    if terminal(last):
        return None
    return {"draft": "reviewer", "revise": "writer"}[last["status"]]


def expected_turns(task_name):
    if task_name == "missing-target":
        return [{"member": "clarifier", "result": {"status": "needs_input", "fields": ["target"]}}]
    return [
        {"member": "writer", "result": {"status": "draft", "target": "staging", "evidence": False}},
        {"member": "reviewer", "result": {"status": "revise", "reason": "missing_evidence"}},
        {"member": "writer", "result": {"status": "draft", "target": "staging", "evidence": True}},
        {"member": "reviewer", "result": {"status": "approved", "target": "staging"}},
    ]


def business_turn(directory, member, task, turns):
    result = role_result(member, task, turns)
    record(directory, event="turn", member=member, result=result, seen=turns)
    return result
