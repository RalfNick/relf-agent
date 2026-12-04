"""One task oracle and business ledger for both typed handoff adapters."""

from evals.recovery_comparison.fixture import BUSINESS_RECEIPT, OPERATION, Ledger
from evals.team_comparison.fixture import encode, record

PRIVATE = "SYNTHETIC_INTAKE_ONLY"
CASES = ("approve", "deny", "invalid-payload", "outside-route", "clarify")
WAITING = {"approve", "deny"}
CARRY = {"case": OPERATION["order"]}
CLARIFICATION = {"status": "needs_input", "fields": ["case"]}
DENIED = {"status": "denied"}
REJECTION_MESSAGE = "fixture-approval-rejected"
COMPLETED = {"status": "settled", "receipt": BUSINESS_RECEIPT}
INPUT_SCHEMA = {
    "type": "object",
    "properties": {"case": {"type": "string", "minLength": 1}},
    "required": ["case"],
    "additionalProperties": False,
}


def task_for(case):
    task = {"department": "billing", **CARRY, "intake_note": PRIVATE}
    if case == "clarify":
        task.pop("case")
    elif case == "invalid-payload":
        task["case"] = 102
    elif case == "outside-route":
        task["department"] = "restricted"
    return task


def route(directory, task, offered):
    assert task["intake_note"] == PRIVATE
    record(directory, event="intake", offered=offered)
    if "case" not in task:
        return {"kind": "finish", "result": CLARIFICATION}
    return {"kind": "handoff", "target": task["department"], "input": {"case": task["case"]}}


def billing(directory, received, tool_results):
    # Reject a fixture failure if any actual inbound model item contains the private note.
    assert PRIVATE not in encode(received)
    assert received["payload"] == CARRY
    record(directory, event="billing", payload=received["payload"], tool_result=bool(tool_results))
    if not tool_results:
        return None
    assert len(tool_results) == 1
    result = tool_results[0]
    assert result in (BUSINESS_RECEIPT, REJECTION_MESSAGE), result
    return COMPLETED if BUSINESS_RECEIPT == result else DENIED


def settle(directory, case):
    record(directory, event="tool_call", arguments={"case": case})
    return Ledger(directory / "business.sqlite").write({**OPERATION, "order": case}, crash=False)
