"""A durable, scoped insert-once record projection with read-only reconciliation."""

import hashlib

from .errors import IdempotencyConflict, ValidationError
from .executors import EffectObservation
from .postgres import _connect, _PostgresAdapter, _prefix
from .record_stream import _token
from .types import canonical

_TABLE = "ralf_stream_records"
_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS ralf_stream_records (
    workspace TEXT NOT NULL, principal TEXT NOT NULL, projection TEXT NOT NULL,
    record_id TEXT NOT NULL, value_json TEXT NOT NULL,
    PRIMARY KEY (workspace, principal, projection, record_id))""",
)


class PostgresRecordSink(_PostgresAdapter):
    def __init__(self, connection, *, backend_id, projection, owns_connection=False):
        self._projection = _token(projection, "PostgreSQL record projection", 256)
        super().__init__(connection, backend_id=backend_id, owns_connection=owns_connection)

    @classmethod
    async def connect(cls, dsn, *, backend_id, projection):
        _token(backend_id, "PostgreSQL record backend ID", 256)
        _token(projection, "PostgreSQL record projection", 256)
        return cls(
            await _connect(dsn), backend_id=backend_id, projection=projection, owns_connection=True
        )

    @property
    def identity(self):
        return {
            "kind": "postgres-record-sink",
            "version": "1",
            "backend_id": self.backend_id,
            "projection": self._projection,
            "schema": self._table_schemas.get(_TABLE),
        }

    async def initialize(self, *, create=True):
        if type(create) is not bool:
            raise ValidationError("PostgreSQL record table creation requires a boolean")
        await self._initialize(_SCHEMA if create else (), tables=(_TABLE,))

    def _record(self, input, config, context):
        if _TABLE not in self._table_schemas:
            raise ValidationError("Initialize the PostgreSQL record sink before execution")
        if not isinstance(input, dict) or set(input) != {"id", "value"} or config:
            raise ValidationError("The PostgreSQL record sink accepts ID and JSON value")
        record_id = _token(input["id"], "Stream record ID", 256)
        key = (*_prefix(context.scope, self._projection), record_id)
        return key, canonical(input["value"])

    async def _confirmed(self, key, encoded):
        row = await self._execute(
            "SELECT value_json FROM ralf_stream_records WHERE workspace=%s AND principal=%s AND projection=%s AND record_id=%s",
            key,
            fetch="one",
        )
        if row is None:
            return None
        if row[0] != encoded:
            raise IdempotencyConflict("Record ID already contains a different value")
        return {
            "projection": self._projection,
            "record_id": key[-1],
            "value_digest": hashlib.sha256(encoded.encode("utf-8")).hexdigest(),
        }

    async def execute(self, input, config, context):
        key, encoded = self._record(input, config, context)
        async with self._transaction():
            await self._execute(
                "INSERT INTO ralf_stream_records (workspace,principal,projection,record_id,value_json) "
                "VALUES (%s,%s,%s,%s,%s) ON CONFLICT (workspace,principal,projection,record_id) DO NOTHING",
                (*key, encoded),
            )
            result = await self._confirmed(key, encoded)
            if result is None:
                raise ValidationError("PostgreSQL record was not durably stored")
        return result

    async def reconcile(self, input, config, context):
        key, encoded = self._record(input, config, context)
        async with self._transaction():
            result = await self._confirmed(key, encoded)
        return None if result is None else EffectObservation(result, "postgres-record-sink")
