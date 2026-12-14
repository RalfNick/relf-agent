"""Bounded stores for exact query vectors, independent of the knowledge index."""

import json
import threading
from collections import OrderedDict
from collections.abc import Awaitable
from time import time as _now
from typing import Protocol

from .errors import ValidationError
from .retrieval import _integer
from .storage import SQLiteStore
from .types import canonical
from .vector import _vector


class EmbeddingCacheStore(Protocol):
    """Store validated embedding vectors under opaque, scoped keys."""

    identity: dict

    def get(self, key: str) -> tuple[float, ...] | None | Awaitable[tuple[float, ...] | None]: ...

    def put(self, key: str, vector: tuple[float, ...]) -> None | Awaitable[None]: ...


def _bounds(*, ttl_seconds=300, max_entries=128):
    _integer(ttl_seconds, "Embedding cache TTL", minimum=1)
    _integer(max_entries, "Embedding cache capacity", minimum=1)
    if ttl_seconds > 86400 or max_entries > 10000:
        raise ValidationError("Embedding cache TTL/capacity exceeds its supported range")
    return {"ttl_seconds": ttl_seconds, "max_entries": max_entries}


class InMemoryEmbeddingCache:
    def __init__(self, *, ttl_seconds=300, max_entries=128):
        self._bounds = _bounds(ttl_seconds=ttl_seconds, max_entries=max_entries)
        self._entries = OrderedDict()
        self._lock = threading.Lock()

    @property
    def identity(self):
        return {"kind": "embedding-cache-memory", "version": "1", **self._bounds}

    def get(self, key):
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                expires, vector = entry
                if expires > _now():
                    return vector
                del self._entries[key]
        return None

    def put(self, key, vector):
        vector = _vector(vector)
        with self._lock:
            self._entries[key] = (_now() + self._bounds["ttl_seconds"], vector)
            self._entries.move_to_end(key)
            if len(self._entries) > self._bounds["max_entries"]:
                self._entries.popitem(last=False)


class SQLiteEmbeddingCache:
    def __init__(self, path, *, ttl_seconds=300, max_entries=128):
        self._bounds = _bounds(ttl_seconds=ttl_seconds, max_entries=max_entries)
        self._store = SQLiteStore(path)
        try:
            self._store.conn.execute("PRAGMA busy_timeout=100")
            with self._store.transaction():
                self._store.conn.execute("""
                    CREATE TABLE IF NOT EXISTS query_embeddings (
                        cache_key TEXT PRIMARY KEY, expires_at REAL NOT NULL,
                        vector TEXT NOT NULL
                    )
                    """)
                self._store.conn.execute("""
                    CREATE INDEX IF NOT EXISTS query_embeddings_expiry
                        ON query_embeddings(expires_at)
                    """)
        except BaseException:
            self._store.close()
            raise

    @property
    def identity(self):
        return {
            "kind": "embedding-cache-sqlite",
            "version": "1",
            "backend": self._store.backend_id,
            **self._bounds,
        }

    def get(self, key):
        self._store._assert_file_identity()
        row = self._store.conn.execute(
            "SELECT vector FROM query_embeddings WHERE cache_key=? AND expires_at>?",
            (key, _now()),
        ).fetchone()
        return tuple(json.loads(row[0])) if row is not None else None

    def put(self, key, vector):
        encoded = canonical(_vector(vector))
        with self._store.transaction():
            now = _now()
            conn = self._store.conn
            conn.execute("DELETE FROM query_embeddings WHERE expires_at<=?", (now,))
            conn.execute(
                "INSERT INTO query_embeddings VALUES (?,?,?) "
                "ON CONFLICT(cache_key) DO UPDATE SET expires_at=excluded.expires_at, "
                "vector=excluded.vector",
                (key, now + self._bounds["ttl_seconds"], encoded),
            )
            conn.execute(
                "DELETE FROM query_embeddings WHERE rowid IN ("
                "SELECT rowid FROM query_embeddings ORDER BY expires_at DESC, rowid DESC "
                "LIMIT -1 OFFSET ?)",
                (self._bounds["max_entries"],),
            )

    def close(self):
        self._store.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
