"""Local sidebar metadata, with execution state projected from SDK Sessions."""

import json
import time

from relf_agent import SessionRef
from relf_agent.errors import RalfError


class SessionIndex:
    def __init__(self, db, runtime, repository_turn):
        self.db = db
        self.runtime = runtime
        self.repository_turn = repository_turn
        self.finished = {}
        db.execute("""CREATE TABLE IF NOT EXISTS session_settings (
            id TEXT PRIMARY KEY REFERENCES sessions(id), title TEXT, archived INTEGER NOT NULL DEFAULT 0,
            updated INTEGER NOT NULL DEFAULT 0
        )""")

    def title(self, session_id):
        row = self.db.execute(
            """SELECT COALESCE(
                (SELECT title FROM session_settings WHERE id=?1),
                (SELECT text FROM prompts WHERE session_id=?1 ORDER BY rowid LIMIT 1)
            )""",
            (session_id,),
        ).fetchone()
        return " ".join(row[0].split())[:80] if row[0] else "新会话"

    def touch(self, session_id):
        self.finished.pop(session_id, None)
        with self.db:
            self.db.execute(
                """INSERT INTO session_settings (id, updated) VALUES (?, ?)
                ON CONFLICT(id) DO UPDATE SET updated=excluded.updated""",
                (session_id, time.time_ns()),
            )

    def edit(self, sid, changes):
        with self.db:
            self.db.execute(
                """INSERT INTO session_settings (id, title, archived) VALUES (?, ?, COALESCE(?, 0))
                ON CONFLICT(id) DO UPDATE SET title=COALESCE(excluded.title,title),
                archived=COALESCE(?,archived)""",
                (sid, changes.get("title"), changes.get("archived"), changes.get("archived")),
            )
        return {"id": sid, "title": self.title(sid), "archived": self.archived(sid)}

    def archived(self, sid):
        row = self.db.execute("SELECT archived FROM session_settings WHERE id=?", (sid,)).fetchone()
        return bool(row and row[0])

    async def latest(self, sid, ref, mode):
        if sid in self.finished:
            return self.finished[sid]
        async with self.runtime.attach_session(SessionRef.from_dict(json.loads(ref))) as session:
            status = await session.status()
            value = {"busy": status.busy, "state": "empty"}
            if status.last_turn_seq:
                (turn,) = await session.turns(after=status.last_turn_seq - 1, limit=1)
                run = self.runtime.attach(turn.run)
                snapshot = await run.status()
                value.update(state=snapshot.state, run_id=snapshot.run_id)
                if mode == "repository":
                    info = self.repository_turn(turn.command_id, mode)
                    target = info.get("repository_input")
                    if target:
                        value["project"] = target["path"] or target["id"]
                    if snapshot.state == "succeeded" and snapshot.result["evidence"]["test_exit"]:
                        value["state"] = "tests_failed"
                if status.busy and mode in {"native", "repository"}:
                    if any(control["kind"] == "approval" for control in await run.pending()):
                        value["state"] = "waiting_approval"
            if not status.busy:
                self.finished[sid] = value
            return value

    async def entries(self):
        rows = self.db.execute(
            """SELECT s.id, s.ref, s.mode, COALESCE(settings.archived, 0)
            FROM sessions s LEFT JOIN session_settings settings ON settings.id=s.id
            ORDER BY COALESCE(settings.updated, 0) DESC, s.rowid DESC"""
        )
        result = []
        for sid, ref, mode, archived in rows:
            try:
                state = await self.latest(sid, ref, mode)
            except RalfError:
                state = {"busy": False, "state": "unavailable"}
            result.append(
                {
                    "id": sid,
                    "title": self.title(sid),
                    "mode": mode,
                    "archived": bool(archived),
                    **state,
                }
            )
        return result
