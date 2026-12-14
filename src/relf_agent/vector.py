"""Exact, linear-scan cosine indexes for small local corpora.

There is no default or synthesized embedding provider. Query character limits
bound returned evidence, not embedding fees or corpus scan work.
"""

import asyncio
import copy
import heapq
import json
import math
import threading
import time
import uuid
from collections.abc import Awaitable
from dataclasses import asdict, dataclass
from typing import Literal, Protocol

from .errors import DefinitionMismatch, MemoryBackendError, ValidationError
from .ingestion_types import IngestionReceipt
from .knowledge_changes import KnowledgeChange, KnowledgeIndexProgress, _page_selection
from .knowledge_index_bootstrap import (
    KnowledgeIndexBootstrap,
    KnowledgeIndexBootstrapAbort,
    _page_bounds,
)
from .knowledge_index_checkpoint import _staging_binding, lease_duration
from .memory import memory_call
from .ports import is_async_callable
from .retrieval import (
    Chunk,
    DocumentRecord,
    KnowledgeDeletionReceipt,
    RetrievalQuery,
    _bounded_result,
    _check_method_bindings,
    _component_identity,
    _deletion_command,
    _integer,
    _method_bindings,
    _retrieved,
    _scope,
    _store_identity,
    _text,
    _validate_chunks,
    _validate_expiry,
)
from .storage import SQLiteStore
from .types import canonical, digest


def _vector(values, dimensions=None):
    if not isinstance(values, (list, tuple)) or not values:
        raise ValidationError("Embedding vector must be a non-empty numeric sequence")
    if dimensions is not None and len(values) != dimensions:
        raise ValidationError("Embedding vector dimensions do not match the index")
    result = []
    for value in values:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValidationError("Embedding vector must contain finite numbers")
        try:
            value = float(value)
        except OverflowError as exc:
            raise ValidationError("Embedding vector must contain finite numbers") from exc
        if not math.isfinite(value):
            raise ValidationError("Embedding vector must contain finite numbers")
        result.append(value)
    if not any(result):
        raise ValidationError("Embedding vector must have a non-zero norm")
    return tuple(result)


def _unit(values, dimensions):
    values = _vector(values, dimensions)
    scale = max(abs(value) for value in values)
    scaled = tuple(value / scale for value in values)
    norm = math.sqrt(sum(value * value for value in scaled))
    return tuple(value / norm for value in scaled)


@dataclass(frozen=True)
class VectorEntry:
    chunk_id: str
    document_id: str
    version: int
    text_digest: str
    vector: tuple[float, ...]

    def __post_init__(self):
        _text(self.chunk_id, "Chunk identity")
        _text(self.document_id, "Document identity")
        _integer(self.version, "Vector source version", minimum=1)
        _text(self.text_digest, "Vector source digest")
        object.__setattr__(self, "vector", _vector(self.vector))


@dataclass(frozen=True)
class VectorHit:
    chunk_id: str
    document_id: str
    version: int
    text_digest: str
    score: float

    def __post_init__(self):
        _text(self.chunk_id, "Chunk identity")
        _text(self.document_id, "Document identity")
        _integer(self.version, "Vector source version", minimum=1)
        _text(self.text_digest, "Vector source digest")
        if isinstance(self.score, bool) or not isinstance(self.score, (int, float)):
            raise ValidationError("Cosine score must be finite")
        try:
            score = float(self.score)
        except OverflowError as exc:
            raise ValidationError("Cosine score must be finite") from exc
        if not math.isfinite(score) or not -1.00000001 <= score <= 1.00000001:
            raise ValidationError("Cosine score must be between -1 and 1")
        object.__setattr__(self, "score", max(-1.0, min(1.0, score)))


@dataclass(frozen=True)
class VectorSource:
    """Chunk metadata used to verify a vector without returning its values."""

    chunk_id: str
    document_id: str
    version: int
    text_digest: str

    def __post_init__(self):
        _text(self.chunk_id, "Chunk identity")
        _text(self.document_id, "Document identity")
        _integer(self.version, "Vector source version", minimum=1)
        _text(self.text_digest, "Vector source digest")


@dataclass(frozen=True)
class VectorPublication:
    document_id: str
    document_version: int
    status: Literal["published", "already_indexed"]


class EmbeddingProvider(Protocol):
    identity: dict
    dimensions: int

    async def embed(self, texts: list[str]) -> list[list[float]]: ...


class VectorIndex(Protocol):
    backend_id: str
    dimensions: int

    def upsert(self, scope, namespace, entries) -> None | Awaitable[None]: ...
    def search(
        self, scope, namespace, vector, *, limit
    ) -> list[VectorHit] | Awaitable[list[VectorHit]]: ...
    def delete_document(self, scope, namespace, document_id) -> None | Awaitable[None]: ...


class VersionedVectorIndex(VectorIndex, Protocol):
    def prune_document(
        self, scope, namespace, document_id, *, through_version: int
    ) -> None | Awaitable[None]: ...


class VerifiableVectorIndex(VersionedVectorIndex, Protocol):
    def contains_sources(self, scope, namespace, sources) -> bool | Awaitable[bool]: ...


_SOURCE_PROBE_BATCH = 128


def _source_page(sources):
    if (
        not isinstance(sources, (tuple, list))
        or len(sources) > _SOURCE_PROBE_BATCH
        or any(type(source) is not VectorSource for source in sources)
        or len({source.chunk_id for source in sources}) != len(sources)
    ):
        raise ValidationError(
            "Vector evidence requires a bounded batch of distinct source identities"
        )
    return sources


def _vector_source(item):
    return VectorSource(item.chunk_id, item.document_id, item.version, item.text_digest)


def _prune_version(value, *, maximum=2**63 - 1):
    _integer(value, "Vector prune version")
    if value > maximum:
        raise ValidationError("Vector prune version exceeds the supported integer range")


def _entries(entries, dimensions):
    if not isinstance(entries, (list, tuple)) or not all(
        isinstance(entry, VectorEntry) for entry in entries
    ):
        raise ValidationError("Vector writes require VectorEntry values")
    return [(entry, _unit(entry.vector, dimensions)) for entry in entries]


def _hit(entry, unit, query):
    score = max(-1.0, min(1.0, sum(a * b for a, b in zip(unit, query, strict=True))))
    return VectorHit(entry.chunk_id, entry.document_id, entry.version, entry.text_digest, score)


class InMemoryVectorIndex:
    def __init__(self, *, dimensions, backend_id=None):
        self.dimensions = _integer(dimensions, "Index dimensions", minimum=1)
        self._instance_id = uuid.uuid4().hex
        self.backend_id = backend_id or f"vector-memory:{self._instance_id}"
        _text(self.backend_id, "Vector backend identity")
        self._entries = {}
        self._lock = threading.RLock()

    @property
    def checkpoint_identity(self):
        return {"memory_instance": self._instance_id}

    def upsert(self, scope, namespace, entries):
        prefix = _scope(scope, namespace)
        prepared = _entries(entries, self.dimensions)
        with self._lock:
            for entry, unit in prepared:
                self._entries[(*prefix, entry.chunk_id)] = (entry, unit)

    def contains_sources(self, scope, namespace, sources):
        prefix = _scope(scope, namespace)
        sources = _source_page(sources)
        with self._lock:
            for source in sources:
                value = self._entries.get((*prefix, source.chunk_id))
                if value is None or _vector_source(value[0]) != source:
                    return False
        return True

    def search(self, scope, namespace, vector, *, limit=5):
        prefix = _scope(scope, namespace)
        query = _unit(vector, self.dimensions)
        _integer(limit, "Vector result limit", minimum=1)
        with self._lock:
            return heapq.nsmallest(
                limit,
                (
                    _hit(entry, unit, query)
                    for key, (entry, unit) in self._entries.items()
                    if key[:3] == prefix
                ),
                key=lambda item: (-item.score, item.document_id, item.chunk_id),
            )

    def delete_document(self, scope, namespace, document_id):
        self._delete_document(scope, namespace, document_id)

    def prune_document(self, scope, namespace, document_id, *, through_version):
        _prune_version(through_version)
        self._delete_document(scope, namespace, document_id, through_version)

    def _delete_document(self, scope, namespace, document_id, through_version=None):
        prefix = _scope(scope, namespace)
        _text(document_id, "Document identity")
        with self._lock:
            self._entries = {
                key: value
                for key, value in self._entries.items()
                if key[:3] != prefix
                or value[0].document_id != document_id
                or (through_version is not None and value[0].version > through_version)
            }

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class SQLiteVectorIndex:
    def __init__(self, path_or_store, *, dimensions, backend_id=None):
        self.dimensions = _integer(dimensions, "Index dimensions", minimum=1)
        self._owns_store = not isinstance(path_or_store, SQLiteStore)
        self.store = SQLiteStore(path_or_store) if self._owns_store else path_or_store
        try:
            if self.store.readonly:
                raise ValidationError("Vector index requires a writable database")
            self.backend_id = backend_id or f"{self.store.backend_id}:cosine:{dimensions}"
            _text(self.backend_id, "Vector backend identity")
            self.store.conn.executescript("""
                CREATE TABLE IF NOT EXISTS vector_metadata (key TEXT PRIMARY KEY,value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS vector_entries (
                    workspace TEXT,principal TEXT,namespace TEXT,chunk_id TEXT,
                    document_id TEXT NOT NULL,version INTEGER NOT NULL,text_digest TEXT NOT NULL,vector TEXT NOT NULL,
                    PRIMARY KEY(workspace,principal,namespace,chunk_id));
                CREATE INDEX IF NOT EXISTS vector_document
                    ON vector_entries(workspace,principal,namespace,document_id);
            """)
            with self.store.transaction():
                row = self.store.conn.execute(
                    "SELECT value FROM vector_metadata WHERE key='dimensions'"
                ).fetchone()
                if row is not None and row[0] != str(dimensions):
                    raise ValidationError("Existing vector index dimensions do not match")
                self.store.conn.execute(
                    "INSERT OR IGNORE INTO vector_metadata VALUES ('dimensions',?)",
                    (str(dimensions),),
                )
        except BaseException:
            if self._owns_store:
                self.store.close()
            raise

    @property
    def checkpoint_identity(self):
        return {"sqlite_path": self.store.path}

    def upsert(self, scope, namespace, entries):
        prefix = _scope(scope, namespace)
        prepared = _entries(entries, self.dimensions)
        with self.store.transaction():
            for entry, unit in prepared:
                self.store.conn.execute(
                    "INSERT INTO vector_entries VALUES (?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(workspace,principal,namespace,chunk_id) DO UPDATE SET "
                    "document_id=excluded.document_id,version=excluded.version,text_digest=excluded.text_digest,vector=excluded.vector",
                    (
                        *prefix,
                        entry.chunk_id,
                        entry.document_id,
                        entry.version,
                        entry.text_digest,
                        canonical(unit),
                    ),
                )

    def contains_sources(self, scope, namespace, sources):
        prefix = _scope(scope, namespace)
        sources = _source_page(sources)
        if not sources:
            return True
        self.store._assert_file_identity()
        placeholders = ",".join("?" for _ in sources)
        rows = self.store.conn.execute(
            "SELECT chunk_id,document_id,version,text_digest FROM vector_entries "
            f"WHERE workspace=? AND principal=? AND namespace=? AND chunk_id IN ({placeholders})",
            (*prefix, *(source.chunk_id for source in sources)),
        )
        return {VectorSource(*row) for row in rows} == set(sources)

    def search(self, scope, namespace, vector, *, limit=5):
        prefix = _scope(scope, namespace)
        query = _unit(vector, self.dimensions)
        _integer(limit, "Vector result limit", minimum=1)
        self.store._assert_file_identity()
        rows = self.store.conn.execute(
            "SELECT * FROM vector_entries WHERE workspace=? AND principal=? AND namespace=?",
            prefix,
        )

        def hits():
            for row in rows:
                unit = _unit(json.loads(row["vector"]), self.dimensions)
                entry = VectorEntry(
                    row["chunk_id"], row["document_id"], row["version"], row["text_digest"], unit
                )
                yield _hit(entry, unit, query)

        return heapq.nsmallest(
            limit, hits(), key=lambda item: (-item.score, item.document_id, item.chunk_id)
        )

    def delete_document(self, scope, namespace, document_id):
        self._delete_document(scope, namespace, document_id)

    def prune_document(self, scope, namespace, document_id, *, through_version):
        _prune_version(through_version)
        self._delete_document(scope, namespace, document_id, through_version)

    def _delete_document(self, scope, namespace, document_id, through_version=None):
        prefix = _scope(scope, namespace)
        _text(document_id, "Document identity")
        statement = (
            "DELETE FROM vector_entries WHERE workspace=? AND principal=? "
            "AND namespace=? AND document_id=?"
        )
        parameters = (*prefix, document_id)
        if through_version is not None:
            statement += " AND version<=?"
            parameters += (through_version,)
        with self.store.transaction():
            self.store.conn.execute(statement, parameters)

    def close(self):
        if self._owns_store:
            self.store.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def _index_identity(index):
    return {
        "backend": _text(getattr(index, "backend_id", None), "Vector backend identity"),
        "dimensions": _integer(getattr(index, "dimensions", None), "Index dimensions", minimum=1),
    }


def _embedding_identity(embedding):
    return {
        "provider": _component_identity(embedding),
        "dimensions": _integer(
            getattr(embedding, "dimensions", None), "Embedding dimensions", minimum=1
        ),
    }


class _IngestionSuperseded(ValidationError):
    """The original receipt's version is absent, expired or superseded."""


class VectorRetriever:
    """Index IDs are hydrated from authority; stale hits may reduce result count.

    index_document is explicitly repeatable, but not a cross-service atomic
    transaction. Partial index failures require an explicit reindex. Embedding
    I/O and its cost remain the injected provider/host's responsibility.
    """

    def __init__(self, store, index, embedding, *, query_embedding_cache=None):
        self.store, self.index, self.embedding = store, index, embedding
        self.query_embedding_cache = query_embedding_cache
        _store_identity(store)
        if not all(callable(getattr(store, name, None)) for name in ("get", "get_chunk", "chunks")):
            raise ValidationError("Knowledge store must implement authoritative reads")
        if not all(
            callable(getattr(index, name, None)) for name in ("upsert", "search", "delete_document")
        ):
            raise ValidationError("Vector index must implement its configured port")
        if not is_async_callable(getattr(embedding, "embed", None)):
            raise ValidationError("EmbeddingProvider.embed must be async")
        if _index_identity(index)["dimensions"] != _embedding_identity(embedding)["dimensions"]:
            raise ValidationError("Embedding and vector index dimensions do not match")
        store_ports = ("get", "get_chunk", "chunks")
        store_ports += tuple(
            name
            for name in (
                "deletion_receipt",
                "ingestion_receipt",
                "knowledge_changes",
                "knowledge_index_bootstrap",
                "knowledge_index_checkpoint",
                "knowledge_index_lease",
            )
            if callable(getattr(store, name, None))
        )
        index_ports = ("upsert", "search", "delete_document")
        index_ports += tuple(
            name
            for name in ("prune_document", "contains_sources")
            if callable(getattr(index, name, None))
        )
        self._port_bindings = {
            "store": _method_bindings(store, store_ports),
            "index": _method_bindings(index, index_ports),
            "embedding": _method_bindings(embedding, ("embed",)),
        }
        if query_embedding_cache is not None:
            _component_identity(query_embedding_cache)
            self._port_bindings["query_embedding_cache"] = _method_bindings(
                query_embedding_cache, ("get", "put")
            )

    @property
    def identity(self):
        identity = {
            "kind": "vector-retriever",
            "version": "1",
            "store": _store_identity(self.store),
            "index": _index_identity(self.index),
            "embedding": _embedding_identity(self.embedding),
        }
        if self.query_embedding_cache is not None:
            identity["query_embedding_cache"] = _component_identity(self.query_embedding_cache)
        return identity

    def index_namespace(self, namespace):
        _text(namespace, "Namespace")
        return "vector:" + digest(
            {"namespace": namespace, "embedding": _embedding_identity(self.embedding)}
        )

    def _capture(self):
        self._check_methods()
        return (
            self.store,
            self.index,
            self.embedding,
            self.query_embedding_cache,
            copy.deepcopy(self.identity),
        )

    def _check_methods(self):
        if (self.query_embedding_cache is not None) != (
            "query_embedding_cache" in self._port_bindings
        ):
            raise DefinitionMismatch("The executing query embedding cache was replaced")
        for name, bindings in self._port_bindings.items():
            _check_method_bindings(getattr(self, name), bindings)

    def _check(self, captured):
        self._check_methods()
        store, index, embedding, cache, identity = captured
        if (
            self.store is not store
            or self.index is not index
            or self.embedding is not embedding
            or self.query_embedding_cache is not cache
        ):
            raise DefinitionMismatch("The executing vector retrieval component was replaced")
        if digest(self.identity) != digest(identity):
            raise DefinitionMismatch("The executing vector retrieval configuration changed")

    async def _embed(self, embedding, texts, dimensions):
        vectors = await memory_call(embedding.embed, list(texts))
        if not isinstance(vectors, (tuple, list)) or len(vectors) != len(texts):
            raise ValidationError("Embedding provider returned an incorrect vector count")
        return [_vector(vector, dimensions) for vector in vectors]

    async def _query_vector(self, captured, partition, text):
        _, _, embedding, cache, identity = captured
        dimensions = identity["embedding"]["dimensions"]
        if cache is None:
            return (await self._embed(embedding, [text], dimensions))[0]
        key = digest(
            {
                "kind": "relf-query-embedding-v1",
                "partition": partition,
                "embedding": identity["embedding"],
                "cache": identity["query_embedding_cache"],
                "text": text,
            }
        )
        try:
            vector = await memory_call(cache.get, key)
        except MemoryBackendError:
            vector = None
        self._check(captured)
        if vector is not None:
            try:
                return _vector(vector, dimensions)
            except ValidationError:
                pass
        vector = (await self._embed(embedding, [text], dimensions))[0]
        self._check(captured)
        try:
            await memory_call(cache.put, key, vector)
        except MemoryBackendError:
            pass
        return vector

    async def index_document(self, scope, namespace, document_id):
        _scope(scope, namespace)
        _text(document_id, "Document identity")
        await self._index_document(self._capture(), scope, namespace, document_id)

    async def index_ingested_document(self, scope, namespace, command_id):
        """Publish only the version named by the original ingestion receipt."""
        _scope(scope, namespace)
        _text(command_id, "Ingestion command ID")
        return await self._index_ingested(self._capture(), scope, namespace, command_id)

    async def _index_ingested(self, captured, scope, namespace, command_id, *, expected=None):
        store, _, _, _, identity = captured
        if (
            "ingestion_receipt" not in self._port_bindings["store"]
            or not {"prune_document", "contains_sources"} <= self._port_bindings["index"].keys()
        ):
            raise ValidationError(
                "Receipt publication requires ingestion receipts and a verifiable index"
            )
        receipt = await memory_call(store.ingestion_receipt, scope, namespace, command_id)
        self._check(captured)
        if (
            type(receipt) is not IngestionReceipt
            or receipt.scope != asdict(scope)
            or receipt.namespace != namespace
            or receipt.command_id != command_id
            or receipt.backend_id != identity["store"]["backend"]
        ):
            raise ValidationError("Knowledge ingestion receipt is unavailable in this scope")
        if expected is not None and (receipt.document_id, receipt.document_version) != (
            expected.document_id,
            expected.document_version,
        ):
            raise ValidationError("Knowledge change differs from its ingestion receipt")
        return await self._index_document(
            captured, scope, namespace, receipt.document_id, receipt=receipt
        )

    async def _index_document(
        self, captured, scope, namespace, document_id, *, receipt=None, baseline=False
    ):
        store, index, embedding, _, identity = captured
        index_namespace = self.index_namespace(namespace)
        record = await memory_call(store.get, scope, namespace, document_id)
        self._check(captured)
        verify = receipt is not None or baseline
        if record is None and verify:
            raise _IngestionSuperseded("Knowledge source version is no longer active")
        if (
            not isinstance(record, DocumentRecord)
            or record.scope != scope
            or record.namespace != namespace
            or record.document_id != document_id
        ):
            raise ValidationError("Knowledge source is unavailable")
        if record.expires_at is not None and record.expires_at <= time.time():
            if verify:
                raise _IngestionSuperseded("Knowledge source version has expired")
            raise ValidationError("Knowledge source is unavailable")
        if receipt is not None and record.version != receipt.document_version:
            if record.version > receipt.document_version:
                raise _IngestionSuperseded(
                    "Knowledge ingestion receipt version is no longer current"
                )
            raise ValidationError(
                "Knowledge authority returned an earlier version than its receipt"
            )
        chunks = await memory_call(store.chunks, scope, namespace, document_id)
        self._check(captured)
        if not isinstance(chunks, (list, tuple)) or any(
            not isinstance(chunk, Chunk)
            or chunk.document_id != document_id
            or chunk.version != record.version
            or chunk.scope != scope
            or chunk.namespace != namespace
            for chunk in chunks
        ):
            raise ValidationError("Knowledge source is unavailable or has changed")
        chunks = tuple(copy.deepcopy(chunk) for chunk in chunks)
        already_indexed, sources = False, ()
        if receipt is not None and [chunk.chunk_id for chunk in chunks] != receipt.chunk_ids:
            raise ValidationError("Current knowledge chunks differ from the ingestion receipt")
        if verify:
            sources = tuple(_vector_source(chunk) for chunk in chunks)
            already_indexed = await self._contains_sources(
                captured, scope, index_namespace, sources
            )
        vectors = ()
        if not already_indexed:
            vectors = await self._embed(
                embedding, [chunk.text for chunk in chunks], identity["embedding"]["dimensions"]
            )
            self._check(captured)
        await _validate_chunks(
            store,
            scope,
            namespace,
            chunks,
            check=lambda: self._check(captured),
        )
        current = await memory_call(store.get, scope, namespace, document_id)
        self._check(captured)
        if not isinstance(current, DocumentRecord) or current != record:
            raise ValidationError("Knowledge source is unavailable or has changed")
        entries = (
            []
            if already_indexed
            else [
                VectorEntry(
                    chunk.chunk_id, chunk.document_id, chunk.version, chunk.text_digest, vector
                )
                for chunk, vector in zip(chunks, vectors, strict=True)
            ]
        )
        if "prune_document" not in self._port_bindings["index"]:
            await memory_call(index.delete_document, scope, index_namespace, document_id)
            self._check(captured)
            await memory_call(index.upsert, scope, index_namespace, entries)
            self._check(captured)
            return

        if not already_indexed:
            await memory_call(index.upsert, scope, index_namespace, entries)
            self._check(captured)
            if verify and not await self._contains_sources(
                captured, scope, index_namespace, sources
            ):
                raise MemoryBackendError("Vector publication could not verify all original sources")
        current = await memory_call(store.get, scope, namespace, document_id)
        self._check(captured)
        stale = current != record or (
            record.expires_at is not None and record.expires_at <= time.time()
        )
        through_version = record.version if stale else record.version - 1
        if through_version:
            await self._prune(captured, scope, index_namespace, document_id, through_version)
        if stale:
            raise ValidationError("Knowledge source has changed during vector publication")
        if verify:
            return VectorPublication(
                document_id, record.version, "already_indexed" if already_indexed else "published"
            )
        return None

    async def _contains_sources(self, captured, scope, namespace, sources):
        index = captured[1]
        for offset in range(0, len(sources), _SOURCE_PROBE_BATCH):
            page = sources[offset : offset + _SOURCE_PROBE_BATCH]
            value = await memory_call(index.contains_sources, scope, namespace, page)
            self._check(captured)
            if type(value) is not bool:
                raise ValidationError("Vector source verification must return a boolean")
            if not value:
                return False
        return True

    async def _prune(self, captured, scope, index_namespace, document_id, through_version):
        index = captured[1]
        result = await memory_call(
            index.prune_document,
            scope,
            index_namespace,
            document_id,
            through_version=through_version,
        )
        self._check(captured)
        if result is not None:
            raise ValidationError("Vector prune must complete and return None")

    async def purge_deleted_document(self, scope, namespace, command_id):
        """Prune versions covered by the scoped original deletion receipt."""
        _scope(scope, namespace)
        _deletion_command(command_id)
        return await self._purge_deleted(self._capture(), scope, namespace, command_id)

    async def _purge_deleted(self, captured, scope, namespace, command_id, *, expected=None):
        store = captured[0]
        if (
            "deletion_receipt" not in self._port_bindings["store"]
            or "prune_document" not in self._port_bindings["index"]
        ):
            raise ValidationError("Vector purge requires deletion receipts and a versioned index")
        index_namespace = self.index_namespace(namespace)
        receipt = await memory_call(store.deletion_receipt, scope, namespace, command_id)
        self._check(captured)
        if type(receipt) is not KnowledgeDeletionReceipt:
            raise ValidationError("Knowledge deletion receipt is unavailable in this scope")
        if expected is not None and (receipt.document_id, receipt.document_version) != (
            expected.document_id,
            expected.document_version,
        ):
            raise ValidationError("Knowledge change differs from its deletion receipt")
        through_version = receipt.document_version - 1
        if through_version:
            await self._prune(
                captured, scope, index_namespace, receipt.document_id, through_version
            )
        return receipt

    @staticmethod
    def _checkpoint_binding(captured):
        _, index, _, _, identity = captured
        # Query-only caching does not affect publication or the destination.
        destination = getattr(index, "checkpoint_identity", None)
        if destination is None:
            destination = getattr(index, "identity", identity["index"])
        return digest(
            {
                "kind": "knowledge-index-checkpoint-v1",
                "destination": destination,
                **{name: identity[name] for name in ("store", "index", "embedding")},
            }
        )

    async def knowledge_index_position(self, scope, namespace, *, consumer):
        """Read or bind a named consumer to this knowledge and index selection."""
        _scope(scope, namespace)
        captured = self._capture()
        binding = self._checkpoint_binding(captured)
        return await self._checkpoint(captured, scope, namespace, consumer, binding)

    async def advance_knowledge_index(
        self, scope, namespace, *, consumer, limit=32, lease_seconds=None
    ):
        """Apply one page and commit the consumer's position only after success."""
        _page_selection(scope, namespace, 0, limit)
        captured = self._capture()
        binding = self._checkpoint_binding(captured)
        if "knowledge_index_lease" in self._port_bindings["store"]:
            seconds = lease_duration(30 if lease_seconds is None else lease_seconds)
            await self._checkpoint(captured, scope, namespace, consumer, binding)
            return await self._advance_with_lease(
                captured, scope, namespace, consumer, binding, limit, seconds
            )
        if lease_seconds is not None:
            raise ValidationError("Named index leasing requires a knowledge lease port")
        after = await self._checkpoint(captured, scope, namespace, consumer, binding)
        result = await self._reconcile_changes(captured, scope, namespace, after, limit)
        if result.next_sequence != after:
            observed = await self._checkpoint(
                captured, scope, namespace, consumer, binding, advance=(after, result.next_sequence)
            )
            if observed != result.next_sequence:
                raise ValidationError("Knowledge checkpoint acknowledged a different position")
        return result

    async def _advance_with_lease(
        self, captured, scope, namespace, consumer, binding, limit, seconds
    ):
        async def run_page(after):
            return await self._reconcile_changes(captured, scope, namespace, after, limit)

        async def settle(lease, after, result, _):
            advance = None if result.next_sequence == after else (after, result.next_sequence)
            observed = await lease("settle", advance=advance)
            if observed != result.next_sequence:
                raise ValidationError("Knowledge checkpoint acknowledged a different position")
            return result

        return await self._run_index_lease(
            captured, scope, namespace, consumer, binding, binding, seconds, run_page, settle
        )

    async def knowledge_index_bootstrap_status(
        self, scope, namespace, *, consumer
    ) -> KnowledgeIndexBootstrap | KnowledgeIndexBootstrapAbort | None:
        """Inspect a baseline without registering or advancing its consumer."""
        captured = self._capture()
        result = await self._call_bootstrap_port(
            captured, self._checkpoint_binding(captured), scope, namespace, consumer, "status"
        )
        if result is not None and type(result) not in (
            KnowledgeIndexBootstrap,
            KnowledgeIndexBootstrapAbort,
        ):
            raise ValidationError("Knowledge index bootstrap returned invalid status")
        return result

    async def abort_knowledge_index_bootstrap(
        self, scope, namespace, *, consumer
    ) -> KnowledgeIndexBootstrapAbort:
        """Abandon an incomplete baseline after its lease finishes or expires."""
        captured = self._capture()
        result = await self._call_bootstrap_port(
            captured, self._checkpoint_binding(captured), scope, namespace, consumer, "abort"
        )
        if type(result) is not KnowledgeIndexBootstrapAbort:
            raise ValidationError("Knowledge index bootstrap returned an invalid abort receipt")
        return result

    async def _call_bootstrap_port(
        self, captured, binding, scope, namespace, consumer, operation, *, limit=32, **options
    ):
        if "knowledge_index_bootstrap" not in self._port_bindings["store"]:
            raise ValidationError("Knowledge index bootstrap requires a durable baseline port")
        self._check(captured)
        if self._checkpoint_binding(captured) != binding:
            raise DefinitionMismatch("Knowledge index destination changed during bootstrap")
        result = await memory_call(
            captured[0].knowledge_index_bootstrap,
            scope,
            namespace,
            consumer,
            binding,
            operation=operation,
            limit=limit,
            **options,
        )
        self._check(captured)
        if self._checkpoint_binding(captured) != binding:
            raise DefinitionMismatch("Knowledge index destination changed during bootstrap")
        return result

    async def bootstrap_knowledge_index(
        self, scope, namespace, *, consumer, limit=32, lease_seconds=30, routable=False
    ) -> KnowledgeIndexBootstrap:
        """Build one bounded baseline page in a fresh vector target."""
        _page_selection(scope, namespace, 0, limit)
        seconds = lease_duration(lease_seconds)
        if type(routable) is not bool:
            raise ValidationError("Knowledge index routable option must be boolean")
        required = {"knowledge_index_bootstrap", "knowledge_index_lease"}
        if (
            not required <= self._port_bindings["store"].keys()
            or not {"prune_document", "contains_sources"} <= self._port_bindings["index"].keys()
        ):
            raise ValidationError(
                "Knowledge index bootstrap requires a durable baseline and verifiable index"
            )
        captured = self._capture()
        binding = self._checkpoint_binding(captured)

        async def access(operation, **options):
            return await self._call_bootstrap_port(
                captured, binding, scope, namespace, consumer, operation, limit=limit, **options
            )

        progress = await access("begin_routable" if routable else "begin")
        if type(progress) is not KnowledgeIndexBootstrap:
            raise ValidationError("Knowledge index bootstrap returned invalid progress")
        _page_selection(scope, namespace, progress.feed_after, 1)
        if progress.complete:
            return progress

        async def run_page(after):
            page = await access("page")
            _page_bounds(page, limit)
            if page.progress.feed_after != after or page.progress.complete:
                raise DefinitionMismatch("Knowledge index baseline has moved")
            for document in page.documents:
                try:
                    await self._index_document(captured, scope, namespace, document, baseline=True)
                except _IngestionSuperseded:
                    continue
            return page

        async def settle(_lease, _after, page, token):
            result = await access("settle", page=page, token=token)
            if result != _page_bounds(page, limit):
                raise ValidationError("Knowledge index bootstrap acknowledged a different page")
            return result

        return await self._run_index_lease(
            captured,
            scope,
            namespace,
            consumer,
            binding,
            _staging_binding(binding),
            seconds,
            run_page,
            settle,
        )

    async def _run_index_lease(
        self,
        captured,
        scope,
        namespace,
        consumer,
        binding,
        lease_binding,
        seconds,
        run_page,
        settle,
    ):
        token = uuid.uuid4().hex

        async def lease(operation, *, advance=None):
            self._check(captured)
            if self._checkpoint_binding(captured) != binding:
                raise DefinitionMismatch(
                    "Knowledge index destination changed during reconciliation"
                )
            sequence = await memory_call(
                captured[0].knowledge_index_lease,
                scope,
                namespace,
                consumer,
                lease_binding,
                operation=operation,
                token=token,
                seconds=seconds,
                advance=advance,
            )
            self._check(captured)
            if self._checkpoint_binding(captured) != binding:
                raise DefinitionMismatch(
                    "Knowledge index destination changed during reconciliation"
                )
            _page_selection(scope, namespace, sequence, 1)
            return sequence

        async def heartbeat():
            while True:
                await asyncio.sleep(seconds / 3)
                await lease("renew")

        try:
            after = await lease("acquire")
            page = asyncio.create_task(run_page(after))
            renewal = asyncio.create_task(heartbeat())
            try:
                ready, _ = await asyncio.wait((page, renewal), return_when=asyncio.FIRST_COMPLETED)
                if renewal in ready:
                    renewal.result()
                result = page.result()
            finally:
                page.cancel()
                renewal.cancel()
                await asyncio.gather(page, renewal, return_exceptions=True)
            return await settle(lease, after, result, token)
        except BaseException as exc:
            try:
                await lease("release")
            except Exception as cleanup:
                exc.add_note(f"Knowledge lease release failed ({type(cleanup).__name__})")
            raise

    async def _checkpoint(self, captured, scope, namespace, consumer, binding, *, advance=None):
        if "knowledge_index_checkpoint" not in self._port_bindings["store"]:
            raise ValidationError("Named index progress requires a knowledge checkpoint port")
        self._check(captured)
        if self._checkpoint_binding(captured) != binding:
            raise DefinitionMismatch("Knowledge index destination changed during reconciliation")
        sequence = await memory_call(
            captured[0].knowledge_index_checkpoint,
            scope,
            namespace,
            consumer,
            binding,
            advance=advance,
        )
        self._check(captured)
        if self._checkpoint_binding(captured) != binding:
            raise DefinitionMismatch("Knowledge index destination changed during reconciliation")
        _page_selection(scope, namespace, sequence, 1)
        return sequence

    async def reconcile_knowledge_changes(self, scope, namespace, *, after=0, limit=32):
        """Consume one bounded page. Save its returned cursor only after success."""
        _page_selection(scope, namespace, after, limit)
        return await self._reconcile_changes(self._capture(), scope, namespace, after, limit)

    async def _reconcile_changes(self, captured, scope, namespace, after, limit):
        if "knowledge_changes" not in self._port_bindings["store"]:
            raise ValidationError("Index reconciliation requires an original knowledge change feed")
        feed = await memory_call(
            captured[0].knowledge_changes, scope, namespace, after=after, limit=limit
        )
        self._check(captured)
        if not isinstance(feed, (list, tuple)) or len(feed) > limit:
            raise ValidationError("Knowledge change feed exceeds its page bounds")
        feed = tuple(feed)
        if any(
            type(event) is not KnowledgeChange or event.sequence != sequence
            for sequence, event in enumerate(feed, start=after + 1)
        ):
            raise ValidationError("Knowledge change feed must be contiguous within its page")
        published = already_indexed = superseded = purged = 0
        for event in feed:
            if event.kind == "delete":
                await self._purge_deleted(
                    captured, scope, namespace, event.command_id, expected=event
                )
                purged += 1
                continue
            try:
                result = await self._index_ingested(
                    captured, scope, namespace, event.command_id, expected=event
                )
            except _IngestionSuperseded:
                superseded += 1
            else:
                if result.status == "published":
                    published += 1
                else:
                    already_indexed += 1
        return KnowledgeIndexProgress(
            after + len(feed), published, already_indexed, superseded, purged
        )

    async def retrieve(self, scope, namespace, query):
        partition = _scope(scope, namespace)
        if not isinstance(query, RetrievalQuery):
            raise ValidationError("Knowledge retrieval requires RetrievalQuery")
        captured = self._capture()
        store, index, _, _, _ = captured
        index_namespace = self.index_namespace(namespace)
        vector = await self._query_vector(captured, partition, query.text)
        self._check(captured)
        hits = await memory_call(index.search, scope, index_namespace, vector, limit=query.limit)
        self._check(captured)
        if (
            not isinstance(hits, (list, tuple))
            or len(hits) > query.limit
            or not all(isinstance(hit, VectorHit) for hit in hits)
        ):
            raise ValidationError("Vector index returned invalid or excessive hits")
        items = []
        for hit in hits:
            chunk = await memory_call(store.get_chunk, scope, namespace, hit.chunk_id)
            self._check(captured)
            if not isinstance(chunk, Chunk) or chunk.scope != scope or chunk.namespace != namespace:
                continue
            if (
                chunk.version != hit.version
                or chunk.document_id != hit.document_id
                or chunk.text_digest != hit.text_digest
                or (chunk.expires_at is not None and chunk.expires_at <= time.time())
            ):
                continue
            items.append(_retrieved(chunk, hit.score))
        result = _bounded_result(items, query, "vector")
        _validate_expiry(result.items)
        return result

    async def validate(self, scope, namespace, items):
        _scope(scope, namespace)
        captured = self._capture()
        store = captured[0]
        await _validate_chunks(
            store,
            scope,
            namespace,
            tuple(items),
            check=lambda: self._check(captured),
        )
        self._check(captured)
