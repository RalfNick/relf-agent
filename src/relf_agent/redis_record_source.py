"""Read-only windows over a pinned Redis stream snapshot."""

import asyncio
import json
import math
import re
from dataclasses import asdict
from itertools import pairwise
from urllib.parse import urlsplit

from .errors import AuthorizationDenied, MemoryBackendError, ValidationError
from .ports import is_async_callable
from .recall import _integer
from .record_stream import MAX_PAGE_BYTES, RecordPage, StreamRecord, _token
from .redis_streams import _decode
from .types import Scope, digest


def _stream_id(value):
    value = _decode(value)
    if (
        not isinstance(value, str)
        or re.fullmatch(r"(?:0|[1-9][0-9]{0,19})-(?:0|[1-9][0-9]{0,19})", value) is None
    ):
        raise ValidationError("Redis record source requires a canonical stream ID")
    high, low = map(int, value.split("-"))
    if (high, low) == (0, 0) or max(high, low) >= 2**64:
        raise ValidationError("Redis record source stream ID is out of range")
    return high, low


class RedisRecordSource:
    def __init__(
        self,
        client,
        *,
        backend_id,
        stream_key,
        end_id,
        scope,
        field="value",
        owns_client=False,
        timeout=10,
    ):  # noqa: ASYNC109
        if not (
            callable(getattr(client, "xrange", None))
            and (
                is_async_callable(getattr(client, "xrange", None))
                or is_async_callable(getattr(client, "execute_command", None))
            )
        ):
            raise ValidationError("Redis record source requires an async Redis client")
        if (
            type(owns_client) is not bool
            or owns_client
            and not is_async_callable(getattr(client, "aclose", None))
        ):
            raise ValidationError("Owned Redis record clients require async aclose")
        if not isinstance(scope, Scope):
            raise ValidationError("Redis record source requires a fixed Scope")
        if (
            type(timeout) not in {int, float}
            or not math.isfinite(timeout)
            or not 0 < timeout <= 300
        ):
            raise ValidationError("Redis record source timeout must be finite seconds in (0,300]")
        self._client, self._scope, self._owns_client, self._timeout = (
            client,
            scope,
            owns_client,
            timeout,
        )
        self._backend_id = _token(backend_id, "Redis record backend ID", 256)
        self._stream_key = _token(stream_key, "Redis stream key", 1024)
        self._field = _token(field, "Redis record field", 256)
        if end_id is not None:
            if not isinstance(end_id, str):
                raise ValidationError("Redis record source end ID must be text")
            _stream_id(end_id)
        self._end_id = end_id
        self._closed = False
        self._lock = asyncio.Lock()

    @classmethod
    def from_url(cls, url, **options):
        try:
            scheme = urlsplit(url).scheme if isinstance(url, str) else None
        except ValueError:
            scheme = None
        if scheme not in {"redis", "rediss", "unix"}:
            raise ValidationError("Redis record URL requires redis, rediss or unix")
        try:
            from redis.asyncio import Redis
        except ImportError as exc:
            raise ValidationError(
                "Redis record source requires the optional redis dependency"
            ) from exc
        timeout = options.get("timeout", 10)
        try:
            client = Redis.from_url(url, socket_connect_timeout=timeout, socket_timeout=timeout)
            client.connection_pool.connection_kwargs.update(
                socket_connect_timeout=timeout, socket_timeout=timeout
            )
            return cls(client, owns_client=True, **options)
        except ValidationError:
            raise
        except (ValueError, TypeError):
            raise ValidationError("Invalid Redis record connection declaration") from None

    def _read_identity(self):
        return {
            "kind": "redis-record-source",
            "version": "1",
            "backend_id": self._backend_id,
            "stream_key": self._stream_key,
            "end_id": self._end_id,
            "scope": asdict(self._scope),
            "field": self._field,
        }

    @property
    def identity(self):
        return {**self._read_identity(), "timeout": self._timeout}

    async def execute(self, input, config, context):
        if context.scope != self._scope:
            raise AuthorizationDenied("Redis record source is bound to a different Scope")
        limit = input["limit"]
        _integer(limit, "Stream page size", 1, 32)
        if input.get("parameters") or config:
            raise ValidationError("The fixed Redis record source accepts no per-call configuration")
        prefix = digest(self._read_identity()) + ":"
        cursor = input["cursor"]
        if cursor is not None:
            if not isinstance(cursor, str) or not cursor.startswith(prefix):
                raise ValidationError("Redis cursor belongs to a different record source")
            cursor = cursor[len(prefix) :]
            if self._end_id is None or _stream_id(cursor) > _stream_id(self._end_id):
                raise ValidationError("Redis record cursor exceeds its snapshot end")
        async with self._lock:
            if self._closed:
                raise MemoryBackendError("Redis record source is closed")
            if self._end_id is None:
                return RecordPage([]).to_dict()
            count = limit + 1 + int(cursor is not None)
            try:
                async with asyncio.timeout(self._timeout):
                    rows = await self._client.xrange(
                        self._stream_key, min=cursor or "-", max=self._end_id, count=count
                    )
            except Exception:
                raise MemoryBackendError("Redis record page read failed") from None
        if (
            not isinstance(rows, list)
            or len(rows) > count
            or any(
                not isinstance(row, (list, tuple)) or len(row) != 2 or not isinstance(row[1], dict)
                for row in rows
            )
        ):
            raise ValidationError("Invalid Redis record page")
        try:
            rows = [(_decode(ident), fields) for ident, fields in rows]
            ids = [_stream_id(ident) for ident, _ in rows]
            end = _stream_id(self._end_id)
            if any(left >= right for left, right in pairwise(ids)) or ids and ids[-1] > end:
                raise ValidationError("Redis record page has invalid row ordering")
            if cursor is not None and (not rows or rows[0][0] != cursor):
                raise ValidationError("Redis record cursor anchor is missing")
            if len(rows) < count and (not rows or ids[-1] != end):
                raise ValidationError("Redis record snapshot end is missing")
            if cursor is not None:
                rows = rows[1:]
            records = []
            for ident, fields in rows[:limit]:
                value = fields.get(self._field, fields.get(self._field.encode("utf-8")))
                if not isinstance(value, (bytes, str)) or len(value) > MAX_PAGE_BYTES:
                    raise ValidationError("Redis record must contain a bounded JSON field")
                records.append(StreamRecord(ident, json.loads(_decode(value))))
        except ValidationError:
            raise
        except (ValueError, RecursionError):
            raise ValidationError("Redis record field is not valid bounded JSON") from None
        return RecordPage(records, prefix + records[-1].id if len(rows) > limit else None).to_dict()

    async def aclose(self):
        async with self._lock:
            if self._closed:
                return
            if self._owns_client:
                try:
                    await self._client.aclose()
                except Exception:
                    raise MemoryBackendError("Redis record source close failed") from None
            self._closed = True
