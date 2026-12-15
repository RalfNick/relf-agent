"""Native async JSON Artifact storage shared across PostgreSQL clients."""

from .artifacts import _artifact_limits, _ArtifactRecords, _name
from .errors import BudgetExceeded, NotFound, ValidationError
from .postgres import _connect, _PostgresAdapter
from .types import canonical

_TABLE = "ralf_context_artifacts"
_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS ralf_context_artifacts (
        artifact_id TEXT PRIMARY KEY, workspace TEXT NOT NULL,
        principal TEXT NOT NULL, namespace TEXT NOT NULL,
        receipt TEXT NOT NULL,
        payload BYTEA NOT NULL CHECK (octet_length(payload) BETWEEN 1 AND 1048576))""",
    """CREATE INDEX IF NOT EXISTS ralf_context_artifacts_scope
        ON ralf_context_artifacts (workspace, principal, namespace)""",
)


class PostgresArtifactStore(_PostgresAdapter, _ArtifactRecords):
    """Scoped immutable JSON with transactionally bounded retained artifacts."""

    def __init__(
        self,
        connection,
        *,
        backend_id,
        max_bytes=1024 * 1024,
        capacity=1024,
        owns_connection=False,
    ):
        _name(backend_id, "backend ID")
        self._max_bytes, self._capacity = _artifact_limits(max_bytes, capacity)
        super().__init__(connection, backend_id=backend_id, owns_connection=owns_connection)
        self._database = connection.info.dbname

    @classmethod
    async def connect(cls, dsn, *, backend_id, max_bytes=1024 * 1024, capacity=1024):
        _name(backend_id, "backend ID")
        _artifact_limits(max_bytes, capacity)
        connection = await _connect(dsn)
        try:
            return cls(
                connection,
                backend_id=backend_id,
                max_bytes=max_bytes,
                capacity=capacity,
                owns_connection=True,
            )
        except BaseException:
            await connection.close()
            raise

    @property
    def identity(self):
        return {
            "kind": "postgres-artifact-store",
            "version": "1",
            "backend_id": self.backend_id,
            "database": self._database,
            "schema": self._table_schemas.get(_TABLE),
            "max_bytes": self._max_bytes,
            "capacity": self._capacity,
        }

    async def initialize(self, *, create=True):
        if type(create) is not bool:
            raise ValidationError("PostgreSQL artifact table creation requires a boolean")
        await self._initialize(_SCHEMA if create else (), tables=(_TABLE,))

    def _location(self, reference):
        schema = self._table_schemas.get(_TABLE)
        if schema is None:
            raise ValidationError("Initialize the PostgreSQL Artifact store before use")
        location = (reference.workspace, reference.principal, reference.namespace)
        return location, (_TABLE, schema, *location)

    async def _read(self, ref, location, receipt):
        return await self._execute(
            "SELECT receipt=%s,substring(payload FROM 1 FOR %s) FROM ralf_context_artifacts "
            "WHERE artifact_id=%s AND workspace=%s AND principal=%s AND namespace=%s",
            (receipt, ref.byte_length + 1, ref.artifact_id, *location),
            fetch="one",
        )

    async def put(self, scope, namespace, value, *, expires_at=None):
        ref, text = self._prepare(scope, namespace, value, expires_at)
        location, lock = self._location(ref)
        receipt, payload = canonical(ref.to_dict()), text.encode("utf-8")
        async with self._transaction(lock):
            row = await self._read(ref, location, receipt)
            if row is not None:
                if row != (True, payload):
                    raise ValidationError("Stored artifact identity conflicts with content")
                return ref
            (count,) = await self._execute(
                "SELECT COUNT(*) FROM (SELECT 1 FROM ralf_context_artifacts "
                "WHERE workspace=%s AND principal=%s AND namespace=%s LIMIT %s) AS retained",
                (*location, self._capacity),
                fetch="one",
            )
            if count >= self._capacity:
                raise BudgetExceeded(
                    "Artifact namespace capacity is full; explicitly delete retained entries"
                )
            await self._execute(
                "INSERT INTO ralf_context_artifacts "
                "(artifact_id, workspace, principal, namespace, receipt, payload) "
                "VALUES (%s,%s,%s,%s,%s,%s)",
                (ref.artifact_id, *location, receipt, payload),
            )
        return ref

    async def get(self, scope, reference, *, max_bytes=None):
        ref = self._reference(scope, reference, read=True, max_bytes=max_bytes)
        location, _ = self._location(ref)
        receipt = canonical(ref.to_dict())
        async with self._transaction():
            row = await self._read(ref, location, receipt)
        if row is None:
            raise NotFound("Artifact is unavailable")
        if row[0] is not True:
            raise ValidationError("Stored artifact metadata changed")
        return self._decode(scope, ref, row[1], receipt, max_bytes)

    async def delete(self, scope, reference):
        ref = self._reference(scope, reference)
        location, lock = self._location(ref)
        async with self._transaction(lock):
            row = await self._execute(
                "DELETE FROM ralf_context_artifacts WHERE artifact_id=%s "
                "AND workspace=%s AND principal=%s AND namespace=%s RETURNING 1",
                (ref.artifact_id, *location),
                fetch="one",
            )
        return row is not None
