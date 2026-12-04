"""Scoped Artifact declarations reuse the original store registry and ownership."""

import asyncio

from .artifacts import InMemoryArtifactStore, _artifact_limits
from .binding_artifacts import ArtifactBindingResource
from .ports import is_async_callable
from .remote_factories import _env, _validate
from .runtime_config import component_declaration


def register_artifact_bindings(registry):
    from .runtime_builder import _fields

    def memory_options(config):
        _fields(config, {"backend_id", "max_bytes", "capacity"})
        InMemoryArtifactStore(**config)

    registry.register(
        "artifact_store",
        "memory",
        lambda config, context: context.own(InMemoryArtifactStore(**config)),
        validator=memory_options,
    )

    def postgres_options(config):
        _validate(
            config,
            {"dsn_env", "backend_id", "max_bytes", "capacity", "initialize", "timeout"},
            envs=("dsn_env",),
            identities=("backend_id",),
        )
        _artifact_limits(config.get("max_bytes", 1024 * 1024), config.get("capacity", 1024))

    async def postgres(config, context):
        from .postgres_artifacts import PostgresArtifactStore

        options = {key: config[key] for key in ("max_bytes", "capacity") if key in config}
        async with asyncio.timeout(config.get("timeout", 10)):
            store = context.own_async(
                await PostgresArtifactStore.connect(
                    _env(config, "dsn_env"), backend_id=config["backend_id"], **options
                )
            )
            await store.initialize(create=config.get("initialize", False))
            return store

    registry.register_async("artifact_store", "postgres", postgres, validator=postgres_options)


def prepare_artifact_binding(registry, declaration):
    from .errors import ValidationError
    from .runtime_builder import _completed, _fields

    config = declaration.get("config", {})
    _fields(config, {"backend", "version", "namespaces", "default_namespace", "sync_mode"})
    if "version" not in config:
        raise ValidationError("Artifact binding requires an explicit behavior version")
    options = {k: v for k, v in config.items() if k != "backend"}
    # Validate bounded ordinary resource options without connecting a store.
    ArtifactBindingResource(InMemoryArtifactStore(), **options)
    backend = component_declaration(config.get("backend", {"adapter": "memory"}))
    factory, settings = registry.prepare("artifact_store", backend)
    if is_async_callable(factory):

        async def construct(config, context):
            backend = _completed(await factory(config, context), "Artifact store factory")
            return ArtifactBindingResource(backend, **options)
    else:

        def construct(config, context):
            backend = _completed(factory(config, context), "Artifact store factory")
            return ArtifactBindingResource(backend, **options)

    return construct, settings
