"""Persistence and subscription ownership for A2A Webhook delivery."""

import os
import re
import sqlite3
import stat
import time
from contextlib import asynccontextmanager
from pathlib import Path

from .coordinator import FileCoordinator
from .errors import MemoryBackendError, ValidationError
from .handoff import HandoffError
from .types import digest

_ACTIVE = """deleted=0 AND (
    (event_cursor IS NULL AND tree_cursor IS NULL AND done=0)
    OR ((event_cursor IS NOT NULL OR tree_cursor IS NOT NULL) AND event_done=0)
)"""


class _PushStore:
    @property
    def _key(self):
        p = self._parameter
        return f"scope={p} AND task={p} AND id={p}"

    async def get(self, key, *, due=False):
        where = self._key
        if due:
            where += f" AND {_ACTIVE} AND next_at<={self._clock}"
        return await self._query(f"SELECT * FROM {self._table} WHERE {where}", key, fetch="one")

    async def count(self):
        row = await self._query(f"SELECT COUNT(*) AS total FROM {self._table}", fetch="one")
        return row["total"]

    async def list(self, pair, after, limit):
        p = self._parameter
        return await self._query(
            f"SELECT * FROM {self._table} WHERE scope={p} AND task={p} AND id>{p} AND deleted=0 "
            f"ORDER BY id LIMIT {p}",
            (*pair, after, limit),
            fetch="all",
        )

    async def due(self, limit):
        return await self._query(
            f"SELECT scope,task,id FROM {self._table} WHERE {_ACTIVE} AND next_at<={self._clock} "
            f"ORDER BY next_at,{self._order} LIMIT {self._parameter}",
            (limit,),
            fetch="all",
        )

    async def insert(self, key, config, *, done, event_cursor, tree_cursor):
        values = (
            *key,
            config.identity,
            config.url,
            config.token,
            int(config.bearer),
            int(done),
            event_cursor,
            tree_cursor,
        )
        placeholders = ",".join([self._parameter] * len(values))
        await self._query(
            f"INSERT INTO {self._table} "
            "(scope,task,id,identity,url,token,bearer,done,event_cursor,tree_cursor) "
            f"VALUES ({placeholders})",
            values,
        )

    async def update(self, key, *, delay=None, **fields):
        # Field names come from the dispatcher's internal state transitions.
        p = self._parameter
        assignments = [f"{column}={p}" for column in fields]
        values = tuple(fields.values())
        if delay is not None:
            assignments.append(f"next_at={self._clock}+{p}")
            values += (delay,)
        await self._query(
            f"UPDATE {self._table} SET {','.join(assignments)} WHERE {self._key}", (*values, *key)
        )


class SQLitePushStore(_PushStore):
    _table = "a2a_push"
    _parameter = "?"
    _clock = "push_clock()"
    _order = "rowid"

    def __init__(self, path):
        path = Path(path).resolve()
        path.parent.mkdir(parents=True, exist_ok=True)

        def check_file():
            if path.exists():
                details = path.stat()
                if (
                    not stat.S_ISREG(details.st_mode)
                    or details.st_nlink != 1
                    or details.st_mode & 0o077
                ):
                    raise ValidationError("Push database requires a private, unaliased file")

        self._owner = FileCoordinator(str(path) + ".coordinator", resource_validator=check_file)
        self._owner.acquire()
        connection = None
        try:
            descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
            os.close(descriptor)
            check_file()
            connection = sqlite3.connect(path, isolation_level=None)
            connection.row_factory = sqlite3.Row
            connection.create_function("push_clock", 0, time.time)
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("""
                CREATE TABLE IF NOT EXISTS a2a_push (
                  scope TEXT NOT NULL, task TEXT NOT NULL, id TEXT NOT NULL,
                  identity TEXT NOT NULL, url TEXT NOT NULL, token TEXT, bearer INTEGER NOT NULL,
                  next_at REAL NOT NULL DEFAULT 0, acknowledged INTEGER NOT NULL DEFAULT -1,
                  payload TEXT, pending_revision INTEGER, terminal INTEGER NOT NULL DEFAULT 0,
                  attempts INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0,
                  deleted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(scope,task,id)
                )
            """)
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(a2a_push)")}
            for name, declaration in (
                ("event_cursor", "INTEGER"),
                ("pending_event", "INTEGER"),
                ("event_done", "INTEGER NOT NULL DEFAULT 0"),
                ("tree_cursor", "TEXT"),
                ("pending_tree_cursor", "TEXT"),
            ):
                if name not in columns:
                    connection.execute(f"ALTER TABLE a2a_push ADD COLUMN {name} {declaration}")
            self._connection = connection
        except BaseException:
            if connection is not None:
                connection.close()
            self._owner.release()
            raise

    async def _query(self, statement, params=(), *, fetch=None):
        cursor = self._connection.execute(statement, params)
        if fetch == "one":
            return cursor.fetchone()
        if fetch == "all":
            return cursor.fetchall()

    @asynccontextmanager
    async def claim(self, key, *, wait=False):
        # The process-level coordinator and dispatcher's asyncio lock already own the row.
        yield True

    async def check(self):
        pass

    def close(self):
        self._connection.close()
        self._owner.release()

    async def aclose(self):
        self.close()


class PostgresPushStore(_PushStore):
    _parameter = "%s"
    _clock = "EXTRACT(EPOCH FROM statement_timestamp())"
    _order = "scope,task,id"

    def __init__(self, connection, schema):
        self._connection = connection
        self._table = f'"{schema}".relf_a2a_push_v1'

    @classmethod
    async def connect(cls, dsn, schema):
        if not isinstance(schema, str) or not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", schema):
            raise ValidationError("Push PostgreSQL schema requires a lowercase SQL identifier")
        from .postgres import _connect

        try:
            connection = await _connect(dsn)
        except MemoryBackendError:
            raise HandoffError(
                "PostgreSQL push connection failed or postgres extra missing"
            ) from None
        store = cls(connection, schema)
        try:
            async with store.claim(("registration",), wait=True):
                await store._query(f"""CREATE TABLE IF NOT EXISTS {store._table} (
                    scope TEXT COLLATE "C" NOT NULL, task TEXT COLLATE "C" NOT NULL,
                    id TEXT COLLATE "C" NOT NULL, identity TEXT NOT NULL,
                    url TEXT NOT NULL, token TEXT, bearer INTEGER NOT NULL,
                    next_at DOUBLE PRECISION NOT NULL DEFAULT 0,
                    acknowledged BIGINT NOT NULL DEFAULT -1, payload TEXT, pending_revision BIGINT,
                    terminal INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
                    done INTEGER NOT NULL DEFAULT 0, deleted INTEGER NOT NULL DEFAULT 0,
                    event_cursor BIGINT, pending_event BIGINT, event_done INTEGER NOT NULL DEFAULT 0,
                    tree_cursor TEXT, pending_tree_cursor TEXT, PRIMARY KEY (scope,task,id)
                )""")
                await store._query(
                    f"CREATE INDEX IF NOT EXISTS relf_a2a_push_v1_due "
                    f"ON {store._table} (next_at,scope,task,id) WHERE {_ACTIVE}"
                )
            return store
        except BaseException:
            await store.aclose()
            raise

    async def _query(self, statement, params=(), *, fetch=None):
        from psycopg import Error
        from psycopg.rows import dict_row

        try:
            async with self._connection.cursor(row_factory=dict_row) as cursor:
                await cursor.execute(statement, params)
                if fetch == "one":
                    return await cursor.fetchone()
                if fetch == "all":
                    return await cursor.fetchall()
        except Error:
            raise HandoffError("PostgreSQL push operation failed") from None

    @asynccontextmanager
    async def claim(self, key, *, wait=False):
        lock = int.from_bytes(
            bytes.fromhex(digest(["a2a-push-lock-v1", self._table, *key])[:16]),
            byteorder="big",
            signed=True,
        )
        try:
            if wait:
                await self._query("SELECT pg_advisory_lock(%s)", (lock,))
            else:
                row = await self._query(
                    "SELECT pg_try_advisory_lock(%s) AS acquired", (lock,), fetch="one"
                )
        except BaseException:
            # An interrupted acknowledgement of a lock can leave ownership ambiguous.
            await self.aclose()
            raise
        if not wait and not row["acquired"]:
            yield False
            return
        try:
            yield True
        finally:
            if not self._connection.closed:
                try:
                    row = await self._query(
                        "SELECT pg_advisory_unlock(%s) AS released", (lock,), fetch="one"
                    )
                    if not row["released"]:
                        raise HandoffError("PostgreSQL push ownership was lost")
                except BaseException:
                    await self.aclose()
                    raise

    async def check(self):
        await self._query("SELECT 1")

    async def aclose(self):
        await self._connection.close()
