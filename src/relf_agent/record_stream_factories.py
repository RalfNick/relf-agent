"""Declarative assembly of bounded record pipelines and their connectors."""

import asyncio

from .errors import ValidationError
from .partitioned_record_stream import PARTITIONED_NAME, PartitionedRecordStreamPolicy
from .record_stream import (
    POLICY_NAME,
    RecordStreamPolicy,
    RecordValueOperator,
    SequenceRecordSource,
    StreamRecord,
    _token,
)
from .redis_record_source import RedisRecordSource, _stream_id
from .remote_factories import _env, _validate
from .types import Scope
from .workflow_executors import NodeExecutorRegistry, NodeExecutorSpec


def _policy(config):
    if type(config) is not dict or set(config) - {
        "page_size",
        "max_pages",
        "max_windows",
        "operator_graphs",
        "version",
    }:
        raise ValidationError("Invalid record stream policy configuration")
    return RecordStreamPolicy(**config)


def _sequence(config):
    if (
        type(config) is not dict
        or set(config) != {"records"}
        or not isinstance(config["records"], list)
    ):
        raise ValidationError("Record sequence configuration requires a records array")
    if any(type(row) is not dict or set(row) != {"id", "value"} for row in config["records"]):
        raise ValidationError("Record sequence requires ID and value on every record")
    return SequenceRecordSource([StreamRecord(**row) for row in config["records"]])


def _value_nodes():
    registry = NodeExecutorRegistry()
    registry.register(
        NodeExecutorSpec("value", "Return an unchanged record value", "read_only"),
        RecordValueOperator(),
    )
    return registry


def _build_nodes(config, context):
    registry = _value_nodes()
    registry.register(
        NodeExecutorSpec("records", "Read an immutable record sequence", "read_only"),
        _sequence(config),
    )
    return registry


def _remote_config(config):
    if type(config) is not dict or set(config) - {"redis", "postgres", "requires_approval"}:
        raise ValidationError("Invalid remote record pipeline configuration")
    redis, postgres = config.get("redis"), config.get("postgres")
    _validate(
        redis,
        {"url_env", "backend_id", "stream_key", "end_id", "field", "scope", "timeout"},
        envs=("url_env",),
        identities=("backend_id",),
    )
    _validate(
        postgres,
        {"dsn_env", "backend_id", "projection", "initialize", "timeout"},
        envs=("dsn_env",),
        identities=("backend_id",),
    )
    scope = redis.get("scope", {})
    if not isinstance(scope, dict) or set(scope) - {"workspace", "principal"}:
        raise ValidationError("Redis record source requires a fixed Scope declaration")
    Scope(**scope)
    _token(redis.get("stream_key"), "Redis stream key", 1024)
    _stream_id(redis.get("end_id"))
    _token(redis.get("field", "value"), "Redis record field", 256)
    _token(postgres.get("projection"), "PostgreSQL record projection", 256)
    if type(config.get("requires_approval", True)) is not bool:
        raise ValidationError("Record sink approval configuration requires a boolean")


async def _build_remote_nodes(config, context):
    from .postgres_record_sink import PostgresRecordSink

    redis, postgres = config["redis"], config["postgres"]
    source = context.own_async(
        RedisRecordSource.from_url(
            _env(redis, "url_env"),
            backend_id=redis["backend_id"],
            stream_key=redis["stream_key"],
            end_id=redis["end_id"],
            field=redis.get("field", "value"),
            scope=Scope(**redis.get("scope", {})),
            timeout=redis.get("timeout", 10),
        )
    )
    async with asyncio.timeout(postgres.get("timeout", 10)):
        sink = context.own_async(
            await PostgresRecordSink.connect(
                _env(postgres, "dsn_env"),
                backend_id=postgres["backend_id"],
                projection=postgres["projection"],
            )
        )
        await sink.initialize(create=postgres.get("initialize", False))
    registry = _value_nodes()
    registry.register(
        NodeExecutorSpec("redis-records", "Read a fixed Redis stream", "read_only"), source
    )
    registry.register(
        NodeExecutorSpec(
            "postgres-records",
            "Store a confirmed PostgreSQL record",
            "queryable_write",
            requires_approval=config.get("requires_approval", True),
        ),
        sink,
    )
    return registry


def _partition_policies(config, context=None):
    if type(config) is not dict or set(config) - {"max_concurrency", "version", "stream"}:
        raise ValidationError("Invalid partitioned record stream policy configuration")
    return {
        PARTITIONED_NAME: PartitionedRecordStreamPolicy(
            **{key: value for key, value in config.items() if key != "stream"}
        ),
        POLICY_NAME: _policy(config.get("stream", {})),
    }


def _validate_partition_policy(config):
    _partition_policies(config)


def _validate_policy(config):
    _policy(config)


def _validate_sequence(config):
    _sequence(config)


def register_record_stream_factories(registry):
    for role in ("planners", "plan_verifiers"):
        registry.register(
            role,
            POLICY_NAME,
            lambda config, context: {POLICY_NAME: _policy(config)},
            validator=_validate_policy,
        )
        registry.register(
            role,
            PARTITIONED_NAME,
            _partition_policies,
            validator=_validate_partition_policy,
        )
    registry.register(
        "workflow_executors", "record-sequence", _build_nodes, validator=_validate_sequence
    )
    registry.register_async(
        "workflow_executors",
        "redis-postgres-records",
        _build_remote_nodes,
        validator=_remote_config,
    )
