"""One write-only order ledger for both compensation adapters."""

import os
import sqlite3
from contextlib import closing

from evals.recovery_comparison.fixture import CRASH_EXIT
from evals.unknown_effect_comparison.fixture import ConfirmationRejected

ORDER = "O-102"


class Orders:
    def __init__(self, path, fault=None):
        self.path, self.fault = path, fault

    def initialize(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute(
                "CREATE TABLE applied (id INTEGER PRIMARY KEY, step TEXT, effect_key TEXT, "
                "reservation INTEGER)"
            )

    def write(self, step, effect_key, original=None):
        if self.fault == f"{step}-before":
            os._exit(CRASH_EXIT)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("PRAGMA synchronous=FULL")
            reservation = None
            if step == "release":
                reservation = original["result"]["receipt_id"]
                row = db.execute(
                    "SELECT effect_key FROM applied WHERE id=? AND step='reserve'", (reservation,)
                ).fetchone()
                if row != (original["effect_key"],) or original["result"] != receipt(
                    reservation, "reserve", None
                ):
                    raise ValueError("Release must bind the committed reservation")
            rowid = db.execute(
                "INSERT INTO applied (step,effect_key,reservation) VALUES (?,?,?)",
                (step, effect_key, reservation),
            ).lastrowid
        if self.fault == f"{step}-after":
            os._exit(CRASH_EXIT)
        return receipt(rowid, step, reservation)

    def evidence(self):
        with closing(sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            return [
                {"step": step, "effect_key": key, "result": receipt(rowid, step, parent)}
                for rowid, step, key, parent in db.execute(
                    "SELECT id,step,effect_key,reservation FROM applied ORDER BY id"
                )
            ]

    def verify_confirmation(self, step, key, submitted):
        # Operator-side confirmation of the external receipt. Write nodes never invoke this.
        matches = [
            item["result"]
            for item in self.evidence()
            if item["step"] == step and item["effect_key"] == key
        ]
        if matches != [submitted]:
            raise ConfirmationRejected


def receipt(rowid, step, parent):
    result = {
        "order": ORDER,
        "receipt_id": rowid,
        "status": "reserved" if step == "reserve" else "released",
    }
    if parent is not None:
        result["reservation_receipt_id"] = parent
    return result
