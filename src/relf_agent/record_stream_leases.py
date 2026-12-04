"""Shared record-stream scheduling leases, separate from Run and cursor authority."""

import re
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Protocol

from .errors import ValidationError
from .postgres import _connect, _PostgresAdapter
from .types import Scope

_TABLE = "ralf_record_stream_leases_v1"
_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS ralf_record_stream_leases_v1 (
        workspace TEXT NOT NULL, principal TEXT NOT NULL, series_key TEXT NOT NULL,
        token TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL,
        PRIMARY KEY (workspace,principal,series_key))""",
)
_KEY = re.compile(r"[0-9a-f]{64}")
_TOKEN = re.compile(r"[0-9a-f]{32}")


def _lease_duration(value):
    if type(value) not in (int, float) or not 0.1 <= value <= 600:
        raise ValidationError("Record stream lease requires seconds in [0.1,600]")
    return value


def _lease_prefix(scope, series_key, token):
    if (
        not isinstance(scope, Scope)
        or not isinstance(series_key, str)
        or not _KEY.fullmatch(series_key)
        or not isinstance(token, str)
        or not _TOKEN.fullmatch(token)
    ):
        raise ValidationError("Record stream lease requires a trusted Scope, series key and token")
    return scope.workspace, scope.principal, series_key


class RecordStreamLeaseStore(Protocol):
    async def acquire(
        self, scope: Scope, series_key: str, token: str, *, lease_seconds: float
    ) -> bool: ...

    async def renew(
        self, scope: Scope, series_key: str, token: str, *, lease_seconds: float
    ) -> bool: ...

    async def is_current(self, scope: Scope, series_key: str, token: str) -> bool: ...

    async def release(self, scope: Scope, series_key: str, token: str) -> bool: ...


class PostgresRecordStreamLeaseStore(_PostgresAdapter):
    """Use PostgreSQL time and compare an opaque, per-acquisition token."""

    @classmethod
    async def connect(cls, dsn, *, backend_id="record-stream-leases"):
        connection = await _connect(dsn)
        try:
            return cls(connection, backend_id=backend_id, owns_connection=True)
        except BaseException:
            await connection.close()
            raise

    async def initialize(self, *, create=True):
        if type(create) is not bool:
            raise ValidationError("Record stream lease create option must be a boolean")
        await self._initialize(_SCHEMA if create else (), tables=(_TABLE,))

    async def _change(self, prefix, statement, parameters):
        if not self._table_schemas:
            raise ValidationError("Initialize the PostgreSQL record stream lease store first")
        async with self._transaction(("record-stream-lease-v1", *prefix)):
            return await self._execute(statement, parameters, fetch="one") is not None

    async def acquire(self, scope, series_key, token, *, lease_seconds):
        prefix = _lease_prefix(scope, series_key, token)
        duration = _lease_duration(lease_seconds)
        return await self._change(
            prefix,
            """INSERT INTO ralf_record_stream_leases_v1 AS existing
               (workspace,principal,series_key,token,expires_at)
               VALUES (%s,%s,%s,%s,clock_timestamp() + INTERVAL '1 second' * %s)
               ON CONFLICT (workspace,principal,series_key) DO UPDATE SET
                   token=excluded.token, expires_at=clock_timestamp() + INTERVAL '1 second' * %s
               WHERE existing.expires_at <= clock_timestamp()
               RETURNING token""",
            (*prefix, token, duration, duration),
        )

    async def renew(self, scope, series_key, token, *, lease_seconds):
        prefix = _lease_prefix(scope, series_key, token)
        return await self._change(
            prefix,
            """UPDATE ralf_record_stream_leases_v1 SET
                   expires_at=clock_timestamp() + INTERVAL '1 second' * %s
               WHERE workspace=%s AND principal=%s AND series_key=%s AND token=%s
                 AND expires_at > clock_timestamp() RETURNING token""",
            (_lease_duration(lease_seconds), *prefix, token),
        )

    async def is_current(self, scope, series_key, token):
        prefix = _lease_prefix(scope, series_key, token)
        return await self._change(
            prefix,
            """SELECT token FROM ralf_record_stream_leases_v1
               WHERE workspace=%s AND principal=%s AND series_key=%s AND token=%s
                 AND expires_at > clock_timestamp()""",
            (*prefix, token),
        )

    async def release(self, scope, series_key, token):
        prefix = _lease_prefix(scope, series_key, token)
        return await self._change(
            prefix,
            """DELETE FROM ralf_record_stream_leases_v1
               WHERE workspace=%s AND principal=%s AND series_key=%s AND token=%s
               RETURNING token""",
            (*prefix, token),
        )


class _RecordStreamLeaseLost(Exception):
    pass


@dataclass(frozen=True)
class _RecordStreamLease:
    store: RecordStreamLeaseStore
    scope: Scope
    series_key: str
    token: str
    seconds: float

    async def call(self, operation):
        options = {"lease_seconds": self.seconds} if operation in {"acquire", "renew"} else {}
        result = await getattr(self.store, operation)(
            self.scope, self.series_key, self.token, **options
        )
        if type(result) is not bool:
            raise ValidationError(f"Record stream lease {operation} must return a boolean")
        return result

    async def require(self, operation="is_current"):
        if not await self.call(operation):
            raise _RecordStreamLeaseLost


_stream_admission = ContextVar("record_stream_admission", default=None)
