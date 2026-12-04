"""Explicit default registration for borrowed async Workflow node executors."""

from .errors import DefinitionMismatch, ValidationError
from .workflow_executors import (
    IdentityNodeExecutor,
    NodeExecutorRegistry,
    NodeExecutorSpec,
    alias_name,
)


def validate(config):
    if type(config) is not dict or config:
        raise ValidationError("Identity Workflow nodes require empty configuration")


def build(config, context):
    validate(config)
    registry = NodeExecutorRegistry()
    registry.register(
        NodeExecutorSpec("identity", "Return the complete JSON input", effect="read_only"),
        IdentityNodeExecutor(),
    )
    return registry


def register_workflow_nodes(registry):
    registry.register("workflow_executors", "identity", build, validator=validate)


def prepare_retrieval_nodes(registry, declaration):
    from .runtime_builder import _fields, _prepare_bundle
    from .runtime_config import component_declaration
    from .workflow_retrieval import register_retrieval_node, retrieval_node_spec

    config = declaration["config"]
    _fields(config, {"knowledge", "name", "version", "cost", "requires_approval"})
    options = {key: value for key, value in config.items() if key != "knowledge"}
    retrieval_node_spec(**options)
    knowledge = component_declaration(config.get("knowledge", {"adapter": "sqlite-lexical"}))

    def assemble(contexts):
        nodes = NodeExecutorRegistry()
        register_retrieval_node(nodes, contexts[0], **options)
        return nodes

    return _prepare_bundle(registry, "knowledge", (knowledge,), assemble, "Workflow Knowledge")


def prepare_node_bundle(registry, declaration):
    from .runtime_builder import _prepare_bundle
    from .runtime_config import component_declaration

    config = declaration["config"]
    sources = config.get("sources")
    if set(config) != {"sources"} or type(sources) is not list or not 1 <= len(sources) <= 32:
        raise ValidationError("Workflow node bundle requires one to thirty-two source declarations")
    components = [component_declaration(value) for value in sources]
    names = set()
    for component in components:
        match component["adapter"]:
            case "bundle":
                raise ValidationError("Workflow node bundles cannot nest")
            case "identity":
                declared = {"identity"}
            case "knowledge-retrieval":
                name = component["config"].get("name", "retrieve")
                alias_name(name)
                declared = {name}
            case "record-sequence":
                declared = {"records", "value"}
            case "redis-postgres-records":
                declared = {"redis-records", "postgres-records", "value"}
            case _:
                declared = set()
        if names & declared:
            raise DefinitionMismatch(f"Node executor already registered: {min(names & declared)}")
        names.update(declared)

    return _prepare_bundle(
        registry,
        "workflow_executors",
        components,
        lambda values: NodeExecutorRegistry.combine(*values),
        "Workflow node bundle source factory",
    )
