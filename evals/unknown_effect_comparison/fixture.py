"""Write-only, non-deduplicating business fixture for process-death tests."""

import json
import os
import sqlite3
from contextlib import closing

from evals.recovery_comparison.fixture import CRASH_EXIT, OPERATION, encode


class ConfirmationRejected(ValueError):
    """The confirmation does not bind to the original pending effect."""


def initialize(path):
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE applied (receipt_id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")


class WriteOnlyOrders:
    def __init__(self, path, fault):
        self.path = path
        self.fault = fault

    def release(self, operation):
        if operation != OPERATION:
            raise ValueError("Unexpected order operation")
        if self.fault == "before-write":
            os._exit(CRASH_EXIT)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("PRAGMA synchronous=FULL")
            receipt = db.execute(
                "INSERT INTO applied (payload) VALUES (?)", (encode(operation),)
            ).lastrowid
        if self.fault == "after-write":
            os._exit(CRASH_EXIT)
        return {**operation, "receipt_id": receipt}


def operator_evidence(path):
    """Read the separate ledger as the assessment operator, outside any workflow."""
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return [
            {**json.loads(payload), "receipt_id": receipt}
            for receipt, payload in db.execute(
                "SELECT receipt_id,payload FROM applied ORDER BY receipt_id"
            )
        ]
