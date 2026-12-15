"""One synthetic order release shared by each framework adapter."""

import hashlib
import json
import os
import sqlite3
from contextlib import closing

OPERATION = {"request_id": "release-102", "order": "O-102", "status": "released"}
BUSINESS_RECEIPT = {**OPERATION, "receipt_id": "receipt-102"}
CRASH_EXIT = 73


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


class ApprovalMismatch(ValueError):
    """The assessment's common view of a rejected approval submission."""


class Ledger:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS attempts (kind TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS releases (
                    request_id TEXT PRIMARY KEY, request TEXT NOT NULL, receipt TEXT NOT NULL
                );
            """)

    def write(self, value, *, crash):
        if value != OPERATION:
            raise ValueError("Unexpected order release arguments")
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("INSERT INTO attempts VALUES ('write')")
            db.execute(
                "INSERT INTO releases VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
                (value["request_id"], encode(value), encode(BUSINESS_RECEIPT)),
            )
            issued = self._receipt(db, value)
        # The business transaction is committed and the originating process
        # disappears before either framework receives a tool result.
        if crash:
            os._exit(CRASH_EXIT)
        return issued

    def lookup(self, value):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO attempts VALUES ('lookup')")
            return self._receipt(db, value)

    @staticmethod
    def _receipt(db, value):
        row = db.execute(
            "SELECT request, receipt FROM releases WHERE request_id=?", (value["request_id"],)
        ).fetchone()
        if row is None:
            return None
        if row[0] != encode(value):
            raise ValueError("The order release key was reused with other arguments")
        return json.loads(row[1])

    def evidence(self):
        with closing(sqlite3.connect(self.path)) as db:
            calls = dict(db.execute("SELECT kind, count(*) FROM attempts GROUP BY kind"))
            receipts = [
                json.loads(row[0])
                for row in db.execute("SELECT receipt FROM releases ORDER BY request_id")
            ]
        return {
            "write_attempts": calls.get("write", 0),
            "receipt_lookups": calls.get("lookup", 0),
            "business_receipts": receipts,
        }
