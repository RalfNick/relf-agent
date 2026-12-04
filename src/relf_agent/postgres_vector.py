"""Scoped pgvector similarity search behind the existing VectorIndex port."""

from dataclasses import asdict, dataclass

from .errors import MemoryBackendError, ValidationError
from .postgres import _connect, _PostgresAdapter
from .retrieval import _integer, _scope, _text
from .types import canonical, digest
from .vector import VectorHit, VectorSource, _entries, _prune_version, _source_page, _unit


@dataclass(frozen=True)
class _IndexOptions:
    backend: str
    collection: str
    schema: str
    dimensions: int


def index_options(*, backend_id, collection, dimensions, schema="public"):
    _text(backend_id, "PostgreSQL vector backend identity")
    _text(collection, "pgvector collection")
    _text(schema, "pgvector schema")
    try:
        backend_id.encode("utf-8")
        collection_bytes = collection.encode("utf-8")
        schema_bytes = schema.encode("utf-8")
    except UnicodeError:
        raise ValidationError("pgvector identifiers must be valid UTF-8 text") from None
    if "\0" in collection or len(collection_bytes) > 255:
        raise ValidationError("pgvector collection must fit within 255 UTF-8 bytes")
    if "\0" in schema or len(schema_bytes) > 63 or schema == "pg_temp":
        raise ValidationError("pgvector schema must be a persistent PostgreSQL identifier")
    _integer(dimensions, "pgvector dimensions", minimum=1)
    if dimensions > 16000:
        raise ValidationError("pgvector dimensions cannot exceed 16000")
    return _IndexOptions(backend_id, collection, schema, dimensions)


_COLLECTIONS = "ralf_vector_collections"
_POINTS = "ralf_vector_points"


class PostgresVectorIndex(_PostgresAdapter):
    """Use an existing pgvector extension for scoped, exact cosine ranking."""

    def __init__(
        self,
        connection,
        *,
        backend_id,
        collection,
        dimensions,
        schema="public",
        owns_connection=False,
    ):
        self._options = index_options(
            backend_id=backend_id, collection=collection, dimensions=dimensions, schema=schema
        )
        super().__init__(
            connection,
            backend_id="pgvector:" + digest(self.identity),
            owns_connection=owns_connection,
        )
        self._extension_schema = None

    @classmethod
    async def connect(cls, dsn, *, backend_id, collection, dimensions, schema="public"):
        options = {
            "backend_id": backend_id,
            "collection": collection,
            "dimensions": dimensions,
            "schema": schema,
        }
        index_options(**options)
        connection = await _connect(dsn)
        try:
            return cls(connection, owns_connection=True, **options)
        except BaseException:
            await connection.close()
            raise

    @property
    def identity(self):
        return {"kind": "postgres-vector", "version": "1", **asdict(self._options)}

    @property
    def dimensions(self):
        return self._options.dimensions

    def _table(self, name):
        from psycopg import sql

        return sql.Identifier(self._options.schema, name)

    async def initialize(self, *, create=False):
        from psycopg import sql

        if type(create) is not bool:
            raise ValidationError("pgvector create must be boolean")
        options = self._options
        collections = self._table(_COLLECTIONS)
        async with self._transaction(("pgvector-schema", options.schema)):
            row = await self._execute(
                "SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n "
                "ON n.oid=e.extnamespace WHERE e.extname='vector'",
                fetch="one",
            )
            if row is None:
                raise MemoryBackendError(
                    "Install the PostgreSQL vector extension before initialization"
                )
            extension_schema = row[0]
            if self._extension_schema not in (None, extension_schema):
                raise MemoryBackendError("The initialized pgvector extension schema changed")
            if create:
                await self._create_tables(extension_schema)
                await self._execute(
                    sql.SQL(
                        "INSERT INTO {} (name,dimensions) VALUES (%s,%s) ON CONFLICT DO NOTHING"
                    ).format(collections),
                    (options.collection, options.dimensions),
                )
            tables = await self._execute(
                "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname=%s AND tablename IN (%s,%s)",
                (options.schema, _COLLECTIONS, _POINTS),
                fetch="all",
            )
            if len(tables) != 2:
                raise MemoryBackendError(
                    "pgvector index tables are missing; initialize with create=True"
                )
            row = await self._execute(
                sql.SQL("SELECT dimensions FROM {} WHERE name=%s").format(collections),
                (options.collection,),
                fetch="one",
            )
            if row is None:
                raise MemoryBackendError(
                    "pgvector collection is missing; initialize with create=True"
                )
            if row[0] != options.dimensions:
                raise ValidationError("Existing pgvector collection dimensions do not match")
        self._extension_schema = extension_schema

    async def _create_tables(self, extension_schema):
        from psycopg import sql

        collections, points = self._table(_COLLECTIONS), self._table(_POINTS)
        await self._execute(
            sql.SQL("""
            CREATE TABLE IF NOT EXISTS {} (
                name TEXT PRIMARY KEY, dimensions INT NOT NULL CHECK (dimensions BETWEEN 1 AND 16000),
                UNIQUE (name, dimensions))
        """).format(collections)
        )
        await self._execute(
            sql.SQL("""
            CREATE TABLE IF NOT EXISTS {} (
                collection TEXT NOT NULL, dimensions INT NOT NULL,
                workspace TEXT NOT NULL, principal TEXT NOT NULL, namespace TEXT NOT NULL,
                chunk_id TEXT NOT NULL, document_id TEXT NOT NULL,
                version BIGINT NOT NULL CHECK (version >= 1), text_digest TEXT NOT NULL,
                embedding {} NOT NULL CHECK ({}(embedding) = dimensions),
                PRIMARY KEY (collection, workspace, principal, namespace, chunk_id),
                FOREIGN KEY (collection, dimensions) REFERENCES {} (name, dimensions))
        """).format(
                points,
                sql.Identifier(extension_schema, "vector"),
                sql.Identifier(extension_schema, "vector_dims"),
                collections,
            )
        )
        await self._execute(
            sql.SQL("""
            CREATE INDEX IF NOT EXISTS ralf_vector_document
                ON {} (collection, workspace, principal, namespace, document_id)
        """).format(points)
        )

    def _vector_type(self):
        from psycopg import sql

        self._assert_initialized()
        return sql.Identifier(self._extension_schema, "vector")

    def _assert_initialized(self):
        if self._extension_schema is None:
            raise MemoryBackendError("pgvector index requires initialize before use")

    async def upsert(self, scope, namespace, entries):
        from psycopg import sql

        prefix = (self._options.collection, *_scope(scope, namespace))
        values = [
            (
                *prefix,
                self.dimensions,
                entry.chunk_id,
                entry.document_id,
                entry.version,
                entry.text_digest,
                canonical(vector),
            )
            for entry, vector in _entries(entries, self.dimensions)
        ]
        async with self._transaction():
            vector_type = self._vector_type()
            if values:
                await self._execute(
                    sql.SQL("""
                    INSERT INTO {} (collection,workspace,principal,namespace,dimensions,chunk_id,
                                    document_id,version,text_digest,embedding)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::{})
                    ON CONFLICT (collection,workspace,principal,namespace,chunk_id) DO UPDATE
                        SET document_id=EXCLUDED.document_id, version=EXCLUDED.version,
                            text_digest=EXCLUDED.text_digest, embedding=EXCLUDED.embedding
                """).format(self._table(_POINTS), vector_type),
                    values,
                    many=True,
                )

    async def contains_sources(self, scope, namespace, sources):
        from psycopg import sql

        prefix = (self._options.collection, *_scope(scope, namespace))
        sources = _source_page(sources)
        async with self._transaction():
            self._assert_initialized()
            if not sources:
                return True
            rows = await self._execute(
                sql.SQL("""
                SELECT chunk_id,document_id,version,text_digest FROM {}
                WHERE collection=%s AND workspace=%s AND principal=%s
                  AND namespace=%s AND chunk_id=ANY(%s)
                """).format(self._table(_POINTS)),
                (*prefix, [source.chunk_id for source in sources]),
                fetch="all",
            )
        return {VectorSource(*row) for row in rows} == set(sources)

    async def search(self, scope, namespace, vector, *, limit=5):
        from psycopg import sql

        prefix = (self._options.collection, *_scope(scope, namespace))
        query = canonical(_unit(vector, self.dimensions))
        _integer(limit, "Vector result limit", minimum=1)
        if limit > 2**63 - 1:
            raise ValidationError("Vector result limit exceeds the supported integer range")
        async with self._transaction():
            vector_type = self._vector_type()
            rows = await self._execute(
                sql.SQL("""
                SELECT chunk_id, document_id, version, text_digest,
                       1.0 - (embedding OPERATOR({}.<=>) %s::{}) AS similarity
                FROM {} WHERE collection=%s AND workspace=%s AND principal=%s AND namespace=%s
                ORDER BY similarity DESC, document_id COLLATE "C", chunk_id COLLATE "C" LIMIT %s
            """).format(sql.Identifier(self._extension_schema), vector_type, self._table(_POINTS)),
                (query, *prefix, limit),
                fetch="all",
            )
        return [VectorHit(*row) for row in rows]

    async def delete_document(self, scope, namespace, document_id):
        await self._delete_document(scope, namespace, document_id)

    async def prune_document(self, scope, namespace, document_id, *, through_version):
        _prune_version(through_version)
        await self._delete_document(scope, namespace, document_id, through_version)

    async def _delete_document(self, scope, namespace, document_id, through_version=None):
        from psycopg import sql

        prefix = (self._options.collection, *_scope(scope, namespace))
        _text(document_id, "Document identity")
        parameters = (*prefix, document_id)
        version_filter = sql.SQL("")
        if through_version is not None:
            version_filter = sql.SQL(" AND version<=%s")
            parameters += (through_version,)
        async with self._transaction():
            self._assert_initialized()
            await self._execute(
                sql.SQL("""
                DELETE FROM {} WHERE collection=%s AND workspace=%s AND principal=%s
                                     AND namespace=%s AND document_id=%s{}
            """).format(self._table(_POINTS), version_filter),
                parameters,
            )
