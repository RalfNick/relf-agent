"""Live host membership and a durable catalog revision for record stream placement."""

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol

from .errors import CapacityExceeded, DefinitionMismatch, ValidationError
from .messaging import _integer, _text
from .postgres import _connect, _PostgresAdapter
from .record_stream_leases import _KEY, _TOKEN, _lease_duration
from .types import Scope

_MAX_MEMBERS = 64
_MAX_REVISION = 2**63 - 1
_CATALOG = "ralf_record_stream_placement_catalog_v1"
_MEMBERS = "ralf_record_stream_placement_members_v1"
_GROUP = "workspace=%s AND principal=%s AND group_id=%s"
_SCHEMA = (
    """CREATE TABLE IF NOT EXISTS ralf_record_stream_placement_catalog_v1 (
        workspace TEXT NOT NULL, principal TEXT NOT NULL, group_id TEXT NOT NULL,
        revision BIGINT NOT NULL, commitment TEXT NOT NULL,
        PRIMARY KEY (workspace,principal,group_id))""",
    """CREATE TABLE IF NOT EXISTS ralf_record_stream_placement_members_v1 (
        workspace TEXT NOT NULL, principal TEXT NOT NULL, group_id TEXT NOT NULL,
        member_id TEXT NOT NULL, token TEXT NOT NULL, capacity INTEGER NOT NULL,
        revision BIGINT NOT NULL, commitment TEXT NOT NULL, expires_at TIMESTAMPTZ NOT NULL,
        PRIMARY KEY (workspace,principal,group_id,member_id))""",
)


def _catalog_identity(revision, commitment):
    _integer(revision, "Record stream placement revision", 0, _MAX_REVISION)
    if not isinstance(commitment, str) or not _KEY.fullmatch(commitment):
        raise ValidationError("Record stream placement requires a catalog digest")


def _member_prefix(scope, group_id, member_id, token):
    if not isinstance(scope, Scope):
        raise ValidationError("Record stream membership requires a trusted Scope")
    _text(group_id, "Record stream placement group")
    _text(member_id, "Record stream placement member")
    if not isinstance(token, str) or not _TOKEN.fullmatch(token):
        raise ValidationError("Record stream membership requires an ownership token")
    return scope.workspace, scope.principal, group_id


@dataclass(frozen=True)
class RecordStreamMembershipView:
    revision: int
    commitment: str
    members: Mapping[str, int]

    def __post_init__(self):
        _catalog_identity(self.revision, self.commitment)
        if not isinstance(self.members, Mapping) or len(self.members) > _MAX_MEMBERS:
            raise ValidationError("Record stream placement membership exceeds its limit")
        members = dict(self.members)
        for name, capacity in members.items():
            _text(name, "Record stream placement member")
            _integer(capacity, "Record stream partition capacity", 0, _MAX_MEMBERS)
        object.__setattr__(self, "members", MappingProxyType(members))


class RecordStreamMembershipStore(Protocol):
    async def announce(
        self,
        scope: Scope,
        group_id: str,
        *,
        member_id: str,
        token: str,
        capacity: int,
        lease_seconds: float,
        revision: int,
        commitment: str,
        join: bool,
    ) -> RecordStreamMembershipView | None: ...

    async def release(self, scope: Scope, group_id: str, member_id: str, token: str) -> bool: ...


class PostgresRecordStreamMembershipStore(_PostgresAdapter):
    """Serialize membership observations and the catalog watermark within a group."""

    @classmethod
    async def connect(cls, dsn, *, backend_id="record-stream-membership"):
        connection = await _connect(dsn)
        try:
            return cls(connection, backend_id=backend_id, owns_connection=True)
        except BaseException:
            await connection.close()
            raise

    async def initialize(self, *, create=True):
        if type(create) is not bool:
            raise ValidationError("Record stream membership create option must be a boolean")
        await self._initialize(_SCHEMA if create else (), tables=(_CATALOG, _MEMBERS))

    def _membership_transaction(self, prefix):
        if not self._table_schemas:
            raise ValidationError("Initialize the PostgreSQL record stream membership store first")
        return self._transaction(("record-stream-placement-v1", *prefix))

    async def _update_member(
        self,
        prefix,
        member_id,
        token,
        capacity,
        duration,
        revision,
        commitment,
        join,
    ):
        await self._execute(
            f"DELETE FROM {_MEMBERS} WHERE {_GROUP} AND expires_at <= clock_timestamp()", prefix
        )
        row = await self._execute(
            f"""UPDATE {_MEMBERS} SET capacity=%s, revision=%s, commitment=%s,
                expires_at=clock_timestamp() + INTERVAL '1 second' * %s
                WHERE {_GROUP} AND member_id=%s AND token=%s
                AND expires_at > clock_timestamp() RETURNING member_id""",
            (capacity, revision, commitment, duration, *prefix, member_id, token),
            fetch="one",
        )
        if row is not None or not join:
            return row is not None
        (live_count,) = await self._execute(
            f"SELECT COUNT(*) FROM {_MEMBERS} WHERE {_GROUP} AND expires_at > clock_timestamp()",
            prefix,
            fetch="one",
        )
        if live_count >= _MAX_MEMBERS:
            raise CapacityExceeded("Record stream placement membership is full")
        row = await self._execute(
            f"""INSERT INTO {_MEMBERS} AS existing
                (workspace,principal,group_id,member_id,token,capacity,revision,commitment,expires_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp() + INTERVAL '1 second' * %s)
                ON CONFLICT (workspace,principal,group_id,member_id) DO UPDATE SET
                    token=excluded.token, capacity=excluded.capacity, revision=excluded.revision,
                    commitment=excluded.commitment, expires_at=excluded.expires_at
                WHERE existing.expires_at <= clock_timestamp() RETURNING member_id""",
            (*prefix, member_id, token, capacity, revision, commitment, duration),
            fetch="one",
        )
        return row is not None

    async def announce(
        self,
        scope,
        group_id,
        *,
        member_id,
        token,
        capacity,
        lease_seconds,
        revision,
        commitment,
        join,
    ):
        prefix = _member_prefix(scope, group_id, member_id, token)
        duration = _lease_duration(lease_seconds)
        _integer(capacity, "Record stream partition capacity", 0, _MAX_MEMBERS)
        _catalog_identity(revision, commitment)
        if type(join) is not bool:
            raise ValidationError("Record stream placement join must be a boolean")
        async with self._membership_transaction(prefix):
            if not await self._update_member(
                prefix, member_id, token, capacity, duration, revision, commitment, join
            ):
                return None
            prior = await self._execute(
                f"SELECT revision,commitment FROM {_CATALOG} WHERE {_GROUP}", prefix, fetch="one"
            )
            if prior is None or revision > prior[0]:
                await self._execute(
                    f"""INSERT INTO {_CATALOG} (workspace,principal,group_id,revision,commitment)
                        VALUES (%s,%s,%s,%s,%s)
                        ON CONFLICT (workspace,principal,group_id) DO UPDATE
                        SET revision=excluded.revision, commitment=excluded.commitment""",
                    (*prefix, revision, commitment),
                )
            elif revision == prior[0] and commitment != prior[1]:
                raise DefinitionMismatch(
                    "Record stream placement catalog changed at the same revision"
                )
            else:
                revision, commitment = prior
            members = await self._execute(
                f"""SELECT member_id,capacity FROM {_MEMBERS} WHERE {_GROUP}
                    AND revision=%s AND commitment=%s AND expires_at > clock_timestamp()
                    ORDER BY member_id""",
                (*prefix, revision, commitment),
                fetch="all",
            )
            return RecordStreamMembershipView(revision, commitment, dict(members))

    async def release(self, scope, group_id, member_id, token):
        prefix = _member_prefix(scope, group_id, member_id, token)
        async with self._membership_transaction(prefix):
            row = await self._execute(
                f"DELETE FROM {_MEMBERS} WHERE {_GROUP} AND member_id=%s AND token=%s RETURNING member_id",
                (*prefix, member_id, token),
                fetch="one",
            )
            return row is not None
