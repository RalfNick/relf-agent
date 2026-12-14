"""One order oracle and one effect ledger for both manager-style runtimes."""

import json

from evals.recovery_comparison.fixture import BUSINESS_RECEIPT, OPERATION, Ledger
from evals.team_comparison.fixture import encode, record

CASES = ("approve", "deny", "invalid-arguments", "direct")
PAUSED = {"approve", "deny"}
PRIVATE = "SYNTHETIC_MANAGER_ONLY"
ORDER = OPERATION["order"]
SPECIALIST_INPUT = {"order": ORDER}
STOCK = {"available": True, "order": ORDER}
REFUSED = {"status": "denied"}
RELEASED = {"status": "released", "receipt": BUSINESS_RECEIPT}
CLARIFICATION = {"status": "needs_input", "field": "order"}
REJECTED_TOOL = {"error": {"code": "approval_rejected"}, "executed": False}
CATALOG = {"stock": "Check stock.", "billing": "Release the order after approval."}
PARAMETERS = {
    "type": "object",
    "properties": {"order": {"type": "string"}},
    "required": ["order"],
    "additionalProperties": False,
}
PROGRESS = {
    "manager": "Checking this order.",
    "stock": encode(STOCK),
    "billing": "Release requires approval.",
}
CRASH_PROBE = "commit-crash-probe"
CRASH_AFTER_COMMIT = "crash-after-commit"
WITHHOLD_RECEIPT = "withhold-receipt"
LOOKUP_BEFORE_WRITE = "lookup-before-write"


def task(case):
    return {"manager_note": PRIVATE} | ({} if case == "direct" else {"order": ORDER})


def calls_or_answer(directory, case, actual, results, offered):
    assert actual == task(case)
    record(directory, event="manager", offered=sorted(offered), results=sorted(results))
    if results:
        assert set(results) == set(CATALOG) and results["stock"] == STOCK
        assert results["billing"] in (REFUSED, RELEASED), results
        return [], {"order": ORDER, "stock": STOCK, "billing": results["billing"]}
    if case == "direct":
        return [], CLARIFICATION
    assert set(offered) == set(CATALOG)
    if case == "invalid-arguments":
        return [("billing", {"order": 102})], None
    return [(name, SPECIALIST_INPUT) for name in CATALOG], None


def specialist(directory, member, actual, items, results):
    assert actual == SPECIALIST_INPUT
    assert PRIVATE not in encode(items)
    record(directory, event=member, input=actual, results=len(results))
    if member == "stock":
        assert not results
        return STOCK
    if not results:
        return None
    assert len(results) == 1 and results[0] in (BUSINESS_RECEIPT, REJECTED_TOOL), results
    return RELEASED if results[0] == BUSINESS_RECEIPT else REFUSED


def release(directory, order):
    assert order == ORDER
    if (directory / CRASH_PROBE).is_file():
        record(directory, event="release_handler", order=order)
    if (directory / LOOKUP_BEFORE_WRITE).is_file():
        receipt = lookup_release(directory, order)
        if receipt is None:
            raise ValueError("The post-crash handler requires a verified business receipt")
        return receipt
    record(directory, event="release", order=order)
    return Ledger(directory / "business.sqlite").write(
        OPERATION, crash=(directory / CRASH_AFTER_COMMIT).is_file()
    )


def lookup_release(directory, order):
    assert order == ORDER
    record(directory, event="receipt_lookup", order=order)
    receipt = Ledger(directory / "business.sqlite").lookup(OPERATION)
    return None if (directory / WITHHOLD_RECEIPT).is_file() else receipt


def decode(value):
    return json.loads(value) if isinstance(value, str) else value
