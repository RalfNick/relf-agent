"""Scoped Knowledge reads as ordinary managed Workflow node operations."""

import json
from dataclasses import asdict

from .errors import DefinitionMismatch, ValidationError
from .ports import _complete_sync_none, validate_component_identity
from .retrieval import RetrievalQuery
from .task_controls import _binding
from .types import canonical
from .workflow_executors import NodeExecutorRegistry, NodeExecutorSpec

_METHODS = ("references", "validate")


class _RetrievalExecutor:
    def __init__(self, knowledge):
        self.knowledge = knowledge
        validate_component_identity(knowledge, _METHODS, label="Workflow Knowledge")
        self._bindings = tuple(_binding(getattr(knowledge, name)) for name in _METHODS)

    @property
    def identity(self):
        knowledge = self.knowledge
        identity = validate_component_identity(knowledge, _METHODS, label="Workflow Knowledge")
        if tuple(_binding(getattr(knowledge, name)) for name in _METHODS) != self._bindings:
            raise DefinitionMismatch("The Workflow Knowledge registration changed")
        query = RetrievalQuery("", knowledge.limit, knowledge.max_chars)
        return {
            "kind": "knowledge-retrieval-node",
            "version": "1",
            "knowledge": identity,
            "limit": query.limit,
            "max_chars": query.max_chars,
        }

    async def execute(self, input, config, context):
        try:
            return await self._references(input, context)
        except ValidationError:
            # A rejected read has a confirmed outcome. Record a redacted
            # receipt so the original node result Schema can reject it.
            return {"code": "knowledge_reference_rejected"}

    async def _references(self, input, context):
        knowledge, original = self.knowledge, canonical(self.identity)
        scope = asdict(context.scope)
        references = await knowledge.references(context.scope, input)
        if canonical(self.identity) != original or asdict(context.scope) != scope:
            raise DefinitionMismatch("The Workflow Knowledge changed during retrieval")
        if (
            type(references) is not list
            or len(references) > knowledge.limit
            or any(type(reference) is not dict for reference in references)
        ):
            raise ValidationError("Workflow Knowledge requires bounded reference objects")
        encoded = canonical(references)
        if len(encoded) > knowledge.max_chars:
            raise ValidationError("Workflow Knowledge exceeded its character allowance")
        published = json.loads(encoded)
        for reference in published:
            source = reference.get("_knowledge")
            if type(source) is not dict or source.get("scope") != scope:
                raise ValidationError("Workflow Knowledge reference belongs to another Scope")
        _complete_sync_none(
            await knowledge.validate(context.scope, published), "Workflow Knowledge validation"
        )
        if (
            canonical(self.identity) != original
            or asdict(context.scope) != scope
            or canonical(published) != encoded
        ):
            raise DefinitionMismatch("The original Workflow Knowledge references changed")
        return published


def retrieval_node_spec(name="retrieve", *, version="1", requires_approval=False, cost=1):
    return NodeExecutorSpec(
        name,
        "Retrieve and verify scoped Knowledge references",
        effect="read_only",
        version=version,
        input_schema={"type": "string"},
        config_schema={"type": "object", "additionalProperties": False},
        output_schema={
            "type": "array",
            "items": {"type": "object", "required": ["key", "version", "value", "_knowledge"]},
        },
        requires_approval=requires_approval,
        cost=cost,
    )


def register_retrieval_node(
    registry, knowledge, *, name="retrieve", version="1", requires_approval=False, cost=1
):
    """Register a read-only node with a borrowed Knowledge context."""
    if not isinstance(registry, NodeExecutorRegistry):
        raise ValidationError("Knowledge retrieval requires a NodeExecutorRegistry")
    spec = retrieval_node_spec(
        name, version=version, requires_approval=requires_approval, cost=cost
    )
    registry.register(spec, _RetrievalExecutor(knowledge))
