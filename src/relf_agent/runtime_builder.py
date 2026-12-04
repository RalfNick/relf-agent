"""Explicit adapter factories and resource ownership for the local runtime."""

import asyncio
import inspect
import json
import os
from dataclasses import asdict
from pathlib import Path
from types import MappingProxyType

from .anthropic_thinking import AnthropicThinkingProvider
from .context import ContextAssembler
from .deepseek_thinking import DeepSeekThinkingProvider
from .engine import LocalEngine
from .errors import RalfError, ValidationError
from .executors import PythonToolExecutor
from .gemini_functions import GeminiFunctionProvider
from .harness import NativeHarness
from .memory import InMemoryMemory, SQLiteMemory
from .model_native import AnthropicProvider, GeminiProvider
from .model_protocol import ModelCapabilities
from .model_responses import OpenAIResponsesProvider
from .ports import (
    _has_engine_close,
    is_async_callable,
    validate_component_identity,
    validate_engine,
)
from .ports import is_sync_callable as _synchronous
from .providers import DeepSeekChatProvider, OpenAIChatProvider
from .recall import FixedRecallPlanner, MemoryRecallPolicy, RecallQuery
from .responses_reasoning import OpenAIResponsesReasoningProvider
from .retrieval import KnowledgeContext, LexicalRetriever, SQLiteKnowledgeStore
from .runtime_config import COMPONENT_KINDS, RuntimeProfile
from .runtime_lifecycle import BuildContext, RuntimeInstance
from .storage import SQLiteStore
from .tools import ToolRegistry
from .types import ModelResponse, Scope, canonical


def _completed(value, label):
    if inspect.isawaitable(value) or inspect.isgenerator(value) or inspect.isasyncgen(value):
        if inspect.iscoroutine(value) or inspect.isgenerator(value):
            value.close()
        raise ValidationError(f"{label} must finish synchronously")
    return value


def _prepare_bundle(registry, kind, components, build, label):
    prepared = [registry.prepare(kind, component) for component in components]

    if any(is_async_callable(factory) for factory, _ in prepared):

        async def construct(options, context):
            values = []
            for factory, config in prepared:
                value = factory(config, context)
                if is_async_callable(factory):
                    value = await value
                values.append(_completed(value, label))
            return build(values)

    else:

        def construct(options, context):
            return build(
                [_completed(factory(config, context), label) for factory, config in prepared]
            )

    return construct, {}


def _close_complete(value, label):
    if _completed(value, label) is not None:
        raise ValidationError(f"{label} must return None after completion")


def _fields(config, allowed):
    if set(config) - set(allowed):
        raise ValidationError("Unknown adapter configuration fields")


class RuntimeBuildError(ValidationError):
    """Construction failed; cleanup can be retried through the retained handle."""

    def __init__(self, cleanup):
        super().__init__("Runtime component construction failed")
        self.cleanup = cleanup


class EchoProvider:
    def __init__(self, label):
        self.label = label

    @property
    def identity(self):
        return {"kind": "offline-echo", "version": "1", "label": self.label}

    async def complete(self, messages, tools):
        return ModelResponse(
            output={"echo": messages[1]["content"], "label": self.label},
            usage={"input_tokens": 0, "output_tokens": 0, "source": "offline-echo"},
        )


def _echo_config(config):
    _fields(config, {"label"})
    if not isinstance(config.get("label", "offline"), str):
        raise ValidationError("Echo label must be a string")


def _chat_config(config):
    _model_options(config, OpenAIChatProvider, "OPENAI_API_KEY")


def _chat(config, context):
    return _model(config, OpenAIChatProvider, "OPENAI_API_KEY")


def _model_options(config, provider_type, key_env):
    allowed = {
        "model",
        "base_url",
        "api_key_env",
        "max_output_tokens",
        "timeout",
        "temperature",
        "top_p",
        "stop",
        "stream",
        "capabilities",
    }
    if provider_type in {OpenAIChatProvider, GeminiProvider, GeminiFunctionProvider}:
        allowed.add("seed")
    if provider_type in {GeminiProvider, GeminiFunctionProvider}:
        allowed.add("output_schema")
    if provider_type is OpenAIChatProvider:
        allowed.add("token_parameter")
    if provider_type in {
        OpenAIChatProvider,
        DeepSeekChatProvider,
        OpenAIResponsesProvider,
        OpenAIResponsesReasoningProvider,
    }:
        allowed.add("json_mode")
    if provider_type in {OpenAIResponsesProvider, OpenAIResponsesReasoningProvider}:
        allowed.discard("stop")
        allowed.update({"output_schema", "schema_name", "reasoning_effort"})
    if provider_type is OpenAIResponsesReasoningProvider:
        allowed.difference_update({"temperature", "top_p"})
        allowed.update({"reasoning_context", "reasoning_summary", "reasoning_mode"})
    if provider_type in {AnthropicProvider, AnthropicThinkingProvider}:
        allowed.update({"api_version", "output_schema"})
    if provider_type is AnthropicThinkingProvider:
        allowed.difference_update({"temperature", "top_p", "stop"})
        allowed.add("reasoning_effort")
    if provider_type is DeepSeekThinkingProvider:
        allowed.discard("temperature")
        allowed.update({"reasoning_effort", "json_mode"})
    _fields(config, allowed)
    if not isinstance(config.get("model"), str) or not config["model"].strip():
        raise ValidationError("Model adapter requires model")
    if config["model"] == "YOUR_MODEL":
        raise ValidationError("Replace YOUR_MODEL in runtime.toml with an explicit model name")
    name = config.get("api_key_env", key_env)
    if not isinstance(name, str) or not name.strip():
        raise ValidationError("api_key_env must name an environment variable")
    options = {key: value for key, value in config.items() if key != "api_key_env"}
    if "capabilities" in options:
        values = options["capabilities"]
        if not isinstance(values, dict) or set(values) - {"text", "tools", "streaming", "images"}:
            raise ValidationError("Invalid model capability configuration")
        options["capabilities"] = ModelCapabilities(
            **{**asdict(provider_type.default_capabilities()), **values}
        )
    provider_type(api_key="configuration-validation", **options)
    return name, options


def _model(config, provider_type, key_env):
    name, options = _model_options(config, provider_type, key_env)
    key = os.environ.get(name)
    if not key:
        raise ValidationError("Configured model credential environment variable is unavailable")
    return provider_type(api_key=key, **options)


def _policy(config, context):
    _fields(config, {"facts", "session", "max_pages"})
    values = dict(config)
    for name in ("facts", "session"):
        if name in values:
            if not isinstance(values[name], dict):
                raise ValidationError("Recall query config must be an object")
            values[name] = RecallQuery(**values[name])
    return MemoryRecallPolicy(**values)


def _sqlite_memory(config, context):
    _fields(config, {"path"})
    return (
        context.own(SQLiteMemory(context.path(config["path"])))
        if "path" in config
        else SQLiteMemory(context.store)
    )


def _sqlite_memory_config(config):
    _fields(config, {"path"})
    if "path" in config and (type(config["path"]) is not str or not config["path"].strip()):
        raise ValidationError("Resource path must be a non-empty string")


def _lexical_config(config):
    from .retrieval import RetrievalQuery, _chunk_config, _text

    _fields(config, {"path", "namespace", "limit", "max_chars", "chunk_size", "overlap"})
    _chunk_config(config.get("chunk_size", 1000), config.get("overlap", 100))
    _text(config.get("namespace", "default"), "Knowledge namespace")
    if "path" in config:
        _text(config["path"], "Knowledge path")
    RetrievalQuery("", config.get("limit", 5), config.get("max_chars", 8000))


def _lexical(config, context):
    _fields(config, {"path", "namespace", "limit", "max_chars", "chunk_size", "overlap"})
    path = (
        context.path(config["path"]) if "path" in config else context.db_path + ".knowledge.sqlite"
    )
    store = context.own(
        SQLiteKnowledgeStore(
            path, chunk_size=config.get("chunk_size", 1000), overlap=config.get("overlap", 100)
        )
    )
    return KnowledgeContext(
        LexicalRetriever(store),
        namespace=config.get("namespace", "default"),
        limit=config.get("limit", 5),
        max_chars=config.get("max_chars", 8000),
    )


def _tool_names_config(config):
    from .binding_catalog import component_identity

    _fields(config, {"names"})
    component_identity("tool_set", config.get("names", []))


def _tool_names(config, context):
    _tool_names_config(config)
    return tuple(config.get("names", []))


_BINDING_FACTORY_KINDS = {
    "provider": "provider",
    "decision_policy": "harness",
    "context": "context_assembler",
    "session": "session_store",
    "facts": "memory_store",
    "knowledge": "knowledge",
    "tool_set": "tool_set",
    "verifier": "verifier",
    "limits": "limits",
    "stage_policy": "stage_policy",
    "workspace": "workspace",
    "skills": "skills",
    "sandbox": "sandbox",
    "artifacts": "artifacts",
    "model_history": "model_history",
    "runner": "runner",
}


def model_history_declarations(profile):
    return (
        [profile.components["model_history"]] if "model_history" in profile.components else []
    ) + [
        value["component"]
        for value in profile.binding_components or []
        if value["role"] == "model_history"
    ]


def validate_session_history_declarations(profile, *, source_available=False):
    """Reject an explicit session scope before creating execution or data stores."""
    if any(
        declaration["config"].get("scope", "run") == "session"
        for declaration in model_history_declarations(profile)
    ) and not (
        source_available
        or "session_store" in profile.components
        or "conversation_resource" in profile.components
        or any(value["role"] == "session" for value in profile.binding_components or [])
    ):
        raise ValidationError("Session model history requires an available Session source")


def validate_continuation_declarations(profile, *, enabled):
    """Validate explicit native continuation adapters before constructing resources."""

    def requires_continuation(declaration):
        while declaration["adapter"] == "streamed":
            from .streamed_provider import streamed_provider_config

            declaration, _ = streamed_provider_config(declaration)
        return declaration["adapter"] in {
            "gemini-functions",
            "deepseek-thinking",
            "openai-responses-reasoning",
        }

    if not enabled and any(
        requires_continuation(declaration)
        for declaration in [
            *profile.providers.values(),
            *(
                item["component"]
                for item in profile.binding_components or []
                if item["role"] == "provider"
            ),
        ]
    ):
        raise ValidationError(
            "Native continuation providers require explicit model_continuation configuration"
        )


class ComponentRegistry:
    def __init__(self):
        self._factories = {}
        self.register("tool_set", "names", _tool_names, validator=_tool_names_config)
        self.register(
            "provider",
            "offline-echo",
            lambda c, ctx: EchoProvider(c.get("label", "offline")),
            validator=_echo_config,
        )
        self.register("provider", "chat-completions", _chat, validator=_chat_config)
        for name, provider_type, key_env in [
            ("openai-responses", OpenAIResponsesProvider, "OPENAI_API_KEY"),
            ("openai-responses-reasoning", OpenAIResponsesReasoningProvider, "OPENAI_API_KEY"),
            ("deepseek-chat", DeepSeekChatProvider, "DEEPSEEK_API_KEY"),
            ("deepseek-thinking", DeepSeekThinkingProvider, "DEEPSEEK_API_KEY"),
            ("anthropic-messages", AnthropicProvider, "ANTHROPIC_API_KEY"),
            ("anthropic-thinking", AnthropicThinkingProvider, "ANTHROPIC_API_KEY"),
            ("gemini-content", GeminiProvider, "GEMINI_API_KEY"),
            ("gemini-functions", GeminiFunctionProvider, "GEMINI_API_KEY"),
        ]:
            # Bind values now, rather than capture the loop's final adapter.
            self.register(
                "provider",
                name,
                lambda c, ctx, cls=provider_type, env=key_env: _model(c, cls, env),
                validator=lambda c, cls=provider_type, env=key_env: (
                    _model_options(c, cls, env) and None
                ),
            )
        self.register(
            "tools", "empty", lambda c, ctx: ToolRegistry(), validator=lambda c: _fields(c, {})
        )
        self.register(
            "context_assembler",
            "default",
            lambda c, ctx: ContextAssembler(**c),
            validator=lambda c: _fields(c, {}),
        )
        from .context_factories import budgeted_context, managed_context

        self.register(
            "context_assembler",
            "budgeted",
            lambda c, ctx: budgeted_context(c),
            validator=lambda c: budgeted_context(c) and None,
        )
        self.register(
            "context_assembler",
            "managed-summary",
            lambda c, ctx: managed_context(c),
            validator=lambda c: managed_context(c) and None,
        )
        self.register(
            "harness", "native", lambda c, ctx: NativeHarness(), validator=lambda c: _fields(c, {})
        )
        from .tool_selection import (
            FollowUpToolSelectionHarness,
            LexicalToolSelectionHarness,
            TaskToolSelectionHarness,
        )

        def lexical_tools(config):
            _fields(config, {"max_tools", "always_include"})
            return LexicalToolSelectionHarness(**config)

        self.register(
            "harness",
            "lexical-tools",
            lambda c, ctx: lexical_tools(c),
            validator=lambda c: lexical_tools(c) and None,
        )

        def task_tools(config):
            _fields(config, {"max_tools", "always_include"})
            return TaskToolSelectionHarness(**config)

        self.register(
            "harness",
            "task-tools",
            lambda c, ctx: task_tools(c),
            validator=lambda c: task_tools(c) and None,
        )

        def followup_tools(config):
            _fields(config, {"max_tools", "always_include", "followups"})
            if "followups" not in config:
                raise ValidationError("followup-tools requires followups")
            return FollowUpToolSelectionHarness(**config)

        self.register(
            "harness",
            "followup-tools",
            lambda c, ctx: followup_tools(c),
            validator=lambda c: followup_tools(c) and None,
        )
        self.register(
            "model_continuation",
            "native",
            lambda c, ctx: True,
            validator=lambda c: _fields(c, {}),
        )
        from .model_history import CompleteModelHistory

        def complete_history(config):
            _fields(config, {"scope", "allow_tool_result_projection"})
            return CompleteModelHistory(**config)

        self.register(
            "model_history",
            "complete",
            lambda c, ctx: complete_history(c),
            validator=lambda c: complete_history(c) and None,
        )
        from .agent_limits import FixedAgentLimits
        from .completion import SchemaCompletionVerifier, ToolReceiptVerifier

        def fixed_limits(config):
            _fields(config, {"max_decisions", "max_context_chars", "max_tool_actions"})
            return FixedAgentLimits(**config)

        self.register(
            "limits",
            "fixed",
            lambda c, ctx: fixed_limits(c),
            validator=lambda c: fixed_limits(c) and None,
        )

        self.register(
            "verifier",
            "schema",
            lambda c, ctx: SchemaCompletionVerifier(),
            validator=lambda c: _fields(c, {}),
        )

        def receipt_verifier(config):
            _fields(
                config,
                {"tool", "when", "result_schema", "argument_bindings", "on_missing", "feedback"},
            )
            if "tool" not in config:
                raise ValidationError("Tool receipt verification requires a tool")
            return ToolReceiptVerifier(**config)

        self.register(
            "verifier",
            "tool-receipt",
            lambda c, ctx: receipt_verifier(c),
            validator=lambda c: receipt_verifier(c) and None,
        )
        self.register(
            "tool_executor",
            "python",
            lambda c, ctx: PythonToolExecutor(ctx.tools),
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "recall_policy",
            "bounded-recall",
            _policy,
            validator=lambda c: _policy(c, None) and None,
        )
        self.register(
            "recall_planner",
            "fixed",
            lambda c, ctx: FixedRecallPlanner(_policy(c, ctx)),
            validator=lambda c: _policy(c, None) and None,
        )
        for kind in ("session_store", "memory_store"):
            self.register(kind, "sqlite", _sqlite_memory, validator=_sqlite_memory_config)
            self.register(
                kind,
                "in-memory",
                lambda c, ctx: InMemoryMemory(**c),
                validator=lambda c: (_fields(c, {"backend_id"}) or InMemoryMemory(**c)) and None,
            )
        from .conversation_factories import colocated_conversation, conversation_config

        self.register(
            "conversation_resource",
            "colocated-session",
            colocated_conversation,
            validator=conversation_config,
        )
        self.register("knowledge", "sqlite-lexical", _lexical, validator=_lexical_config)
        from .workflow import IdentityTransform, StaticWorkflowCompiler, StaticWorkflowInterpreter
        from .workflow_scheduler import StaticWorkflowScheduler

        self.register(
            "workflow_compiler",
            "static",
            lambda c, ctx: StaticWorkflowCompiler(),
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "workflow_interpreter",
            "static",
            lambda c, ctx: StaticWorkflowInterpreter(),
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "workflow_scheduler",
            "static-ready",
            lambda c, ctx: StaticWorkflowScheduler(),
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "workflow_transforms",
            "identity",
            lambda c, ctx: {"identity": IdentityTransform()},
            validator=lambda c: _fields(c, {}),
        )
        from .agent_tool_team import AgentToolTeam
        from .dag_planning import ModelDAGPlanner, RuleDAGPlanner
        from .planning import CompleteVerifier, ModelPlanner, RulePlanner
        from .remote_factories import (
            knowledge_config,
            memory_config,
            postgres_knowledge,
            postgres_memory,
            redis_memory,
        )
        from .team_handoff import HandoffTeam
        from .team_model_selector import ModelSelectorTeam
        from .teams import ReducerTeam, RoundRobinTeam, RouterTeam, SequentialTeam, SupervisorTeam

        self.register(
            "planners",
            "rule",
            lambda c, ctx: {"rule": RulePlanner(**c)},
            validator=lambda c: (_fields(c, {"members"}) or RulePlanner(**c)) and None,
        )
        self.register(
            "planners",
            "model",
            lambda c, ctx: {"model": ModelPlanner(**c)},
            validator=lambda c: (
                (
                    _fields(c, {"provider", "instructions", "version", "input_requests"})
                    or ModelPlanner(**c)
                )
                and None
            ),
        )
        self.register(
            "plan_verifiers",
            "complete",
            lambda c, ctx: {"complete": CompleteVerifier()},
            validator=lambda c: _fields(c, {}),
        )
        from .parent_completion_factories import (
            configured_parent_completion,
            parent_completion_config,
        )

        self.register(
            "parent_completion_policies",
            "configured",
            configured_parent_completion,
            validator=parent_completion_config,
        )
        self.register(
            "planners",
            "dag-rule",
            lambda c, ctx: {"dag-rule": RuleDAGPlanner()},
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "planners",
            "dag-model",
            lambda c, ctx: {"dag-model": ModelDAGPlanner(**c)},
            validator=lambda c: (
                (
                    _fields(
                        c,
                        {
                            "provider",
                            "instructions",
                            "version",
                            "state_updates",
                            "success_quorum",
                            "failure_routes",
                            "compensation",
                            "array_bindings",
                            "node_input_schemas",
                            "compound_conditions",
                            "comparison_conditions",
                            "membership_conditions",
                        },
                    )
                    or ModelDAGPlanner(**c)
                )
                and None
            ),
        )
        self.register(
            "team_strategies",
            "defaults",
            lambda c, ctx: {
                "sequential": SequentialTeam(),
                "router": RouterTeam(),
                "supervisor": SupervisorTeam(),
            },
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "team_strategies",
            "handoff",
            lambda c, ctx: {"handoff": HandoffTeam()},
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "team_strategies",
            "state-reducer",
            lambda c, ctx: {"state-reducer": ReducerTeam()},
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "team_strategies",
            "round-robin",
            lambda c, ctx: {"round-robin": RoundRobinTeam()},
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "team_strategies",
            "model-selector",
            lambda c, ctx: {"model-selector": ModelSelectorTeam()},
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "team_strategies",
            "agent-tools",
            lambda c, ctx: {"agent-tools": AgentToolTeam()},
            validator=lambda c: _fields(c, {}),
        )
        for kind in ("session_store", "memory_store"):
            self.register_async(
                kind, "redis", redis_memory, validator=lambda c: memory_config(c, redis=True)
            )
            self.register_async(kind, "postgres", postgres_memory, validator=memory_config)
        self.register_async(
            "knowledge", "postgres-lexical", postgres_knowledge, validator=knowledge_config
        )

        async def vector_knowledge(config, context):
            return await postgres_knowledge(config, context, vector=True)

        self.register_async(
            "knowledge",
            "postgres-qdrant",
            vector_knowledge,
            validator=lambda c: knowledge_config(c, vector=True),
        )

        from .knowledge_factories import (
            hybrid_config,
            postgres_pgvector_hybrid,
            postgres_qdrant_hybrid,
            sqlite_hybrid,
            sqlite_hybrid_http,
        )

        self.register("knowledge", "sqlite-hybrid", sqlite_hybrid, validator=hybrid_config)
        self.register_async(
            "knowledge",
            "sqlite-hybrid-http",
            sqlite_hybrid_http,
            validator=lambda c: hybrid_config(c, http=True),
        )
        self.register_async(
            "knowledge",
            "sqlite-hybrid-rerank-http",
            sqlite_hybrid_http,
            validator=lambda c: hybrid_config(c, rerank_http=True),
        )
        self.register_async(
            "knowledge",
            "postgres-qdrant-hybrid",
            postgres_qdrant_hybrid,
            validator=lambda c: hybrid_config(c, remote=True),
        )
        self.register_async(
            "knowledge",
            "postgres-pgvector-hybrid",
            postgres_pgvector_hybrid,
            validator=lambda c: hybrid_config(c, remote=True, pgvector=True),
        )

        from .middleware_factories import register_middleware_factories

        register_middleware_factories(self)
        from .managed_memory_factories import register_memory_stages

        register_memory_stages(self)
        from .data_context_factories import register_data_context

        register_data_context(self)
        from .relevant_context_factories import register_relevant_context

        register_relevant_context(self)
        from .query_factories import register_query_knowledge
        from .semantic_memory_factories import register_semantic_memory

        register_query_knowledge(self)
        register_semantic_memory(self)
        from .fact_index_factories import register_fact_index

        register_fact_index(self)
        from .fact_index_maintenance_factories import register_fact_index_maintenance

        register_fact_index_maintenance(self)
        from .temporal_journal_factories import register_effect_journal

        register_effect_journal(self)
        from .temporal_policy_factories import register_execution_policy

        register_execution_policy(self)
        from .local_policy_factories import register_local_execution_policy

        register_local_execution_policy(self)
        from .admission_factories import register_admission_policy

        register_admission_policy(self)
        from .tool_execution_factories import register_tool_execution

        register_tool_execution(self)
        from .cli_tool_factories import register_cli_tools

        register_cli_tools(self)
        from .http_tool_factories import register_http_tools

        register_http_tools(self)
        from .openapi_tools import register_openapi_http_tools

        register_openapi_http_tools(self)
        from .mcp_http_factories import register_mcp_http

        register_mcp_http(self)
        from .mcp_stdio_factories import register_mcp_stdio

        register_mcp_stdio(self)
        from .a2a_tool_factories import register_a2a_tools

        register_a2a_tools(self)
        from .workspace_factories import register_workspace_tools

        register_workspace_tools(self)
        from .skill_factories import register_skill_tools

        register_skill_tools(self)
        from .skill_retrieval_factories import register_skill_discovery

        register_skill_discovery(self)
        from .sandbox_factories import register_sandbox_tools

        register_sandbox_tools(self)
        from .coding_factories import register_coding_factories

        register_coding_factories(self)
        from .user_input_factories import register_user_input_factories

        register_user_input_factories(self)

        from .specialist_approval import SpecialistApproval

        self.register(
            "provider",
            "specialist-approval",
            lambda c, ctx: SpecialistApproval(),
            validator=lambda c: _fields(c, {}),
        )
        self.register(
            "tools",
            "specialist-approval",
            lambda c, ctx: SpecialistApproval.tools(),
            validator=lambda c: _fields(c, {}),
        )

        from .artifact_binding_factories import register_artifact_bindings

        register_artifact_bindings(self)

        from .stream_update_factories import register_stream_updates

        register_stream_updates(self)

        from .workflow_node_factories import register_workflow_nodes

        register_workflow_nodes(self)
        from .fan_out_factories import register_fan_out_factory

        register_fan_out_factory(self)
        from .bounded_loop_factories import register_bounded_loop_factories

        register_bounded_loop_factories(self)
        from .record_stream_factories import register_record_stream_factories

        register_record_stream_factories(self)

    def register(self, kind, name, factory, *, validator=None):
        self._register(kind, name, factory, validator, asynchronous=False)

    def register_async(self, kind, name, factory, *, validator=None):
        self._register(kind, name, factory, validator, asynchronous=True)

    def _register(self, kind, name, factory, validator, *, asynchronous):
        if (
            kind
            not in COMPONENT_KINDS
            | {
                "provider",
                "tool_set",
                "workspace",
                "skills",
                "sandbox",
                "artifact_store",
                "artifacts",
                "reference_selector",
                "embedding_provider",
                "vector_index",
                "fact_index_catalog",
                "effect_journal",
                "execution_policy",
                "tool_execution",
                "runner",
            }
            or not isinstance(name, str)
            or not name.strip()
        ):
            raise ValidationError("Register a known component kind and non-empty adapter name")
        if not (is_async_callable(factory) if asynchronous else _synchronous(factory)):
            raise ValidationError(
                "Async adapter factories must be async"
                if asynchronous
                else "Adapter factories must be synchronous"
            )
        if validator is not None and not _synchronous(validator):
            raise ValidationError("Adapter validators must be synchronous")
        if (
            (
                kind == "provider"
                and name
                in {
                    "ordered-fallback",
                    "model-router",
                    "model-retry",
                    "tool-structured",
                    "agent-tools",
                    "streamed",
                }
            )
            or (kind, name) == ("tools", "bundle")
            or (kind, name) == ("workflow_executors", "knowledge-retrieval")
            or (kind, name) == ("workflow_executors", "bundle")
            or (kind, name) in self._factories
        ):
            raise ValidationError("An adapter name is already registered")
        self._factories[kind, name] = (factory, validator)

    def prepare(self, kind, declaration):
        if (kind, declaration["adapter"]) == ("workflow_executors", "bundle"):
            from .workflow_node_factories import prepare_node_bundle

            return prepare_node_bundle(self, declaration)
        if (kind, declaration["adapter"]) == ("workflow_executors", "knowledge-retrieval"):
            from .workflow_node_factories import prepare_retrieval_nodes

            return prepare_retrieval_nodes(self, declaration)
        if (kind, declaration["adapter"]) == ("tools", "bundle"):
            from .tool_bundle import prepare_tool_bundle

            return prepare_tool_bundle(self, declaration)
        if (kind, declaration["adapter"]) == ("provider", "ordered-fallback"):
            from .model_fallback import prepare_model_fallback

            return prepare_model_fallback(self, declaration)
        if (kind, declaration["adapter"]) == ("provider", "model-retry"):
            from .model_retry import prepare_model_retry

            return prepare_model_retry(self, declaration)
        if (kind, declaration["adapter"]) == ("provider", "model-router"):
            from .model_router import prepare_model_router

            return prepare_model_router(self, declaration)
        if (kind, declaration["adapter"]) == ("provider", "tool-structured"):
            from .tool_structured_provider import prepare_tool_structured_provider

            return prepare_tool_structured_provider(self, declaration)
        if (kind, declaration["adapter"]) == ("provider", "agent-tools"):
            from .agent_tool_team import prepare_agent_tool_provider

            return prepare_agent_tool_provider(self, declaration)
        if (kind, declaration["adapter"]) == ("provider", "streamed"):
            from .streamed_provider import prepare_streamed_provider

            return prepare_streamed_provider(self, declaration)
        if (kind, declaration["adapter"]) == ("artifacts", "scoped-store"):
            from .artifact_binding_factories import prepare_artifact_binding

            return prepare_artifact_binding(self, declaration)
        if (kind, declaration["adapter"]) in {
            ("session_store", "session-resource"),
            ("conversation_resource", "session-resource"),
            ("memory_store", "facts-resource"),
            ("knowledge", "knowledge-resource"),
        }:
            from .binding_data import (
                FactsBindingResource,
                KnowledgeBindingResource,
                data_namespace_options,
            )
            from .binding_sessions import SessionBindingResource, namespace_options
            from .runtime_config import component_declaration

            resource_type, validate, default = {
                "session_store": (SessionBindingResource, namespace_options, None),
                "conversation_resource": (SessionBindingResource, namespace_options, None),
                "memory_store": (FactsBindingResource, data_namespace_options, "default"),
                "knowledge": (KnowledgeBindingResource, data_namespace_options, "default"),
            }[kind]
            config = declaration.get("config", {})
            _fields(config, {"backend", "namespaces", "default_namespace"})
            if "backend" not in config:
                raise ValidationError("Binding resource requires a backend declaration")
            namespaces = validate(
                config.get("namespaces", [default]), config.get("default_namespace", default)
            )
            default_namespace = config.get("default_namespace", default)
            backend = component_declaration(config["backend"])
            if backend["adapter"] in {"session-resource", "facts-resource", "knowledge-resource"}:
                raise ValidationError("Binding resources cannot wrap another resource")
            factory, options = self.prepare(
                "session_store" if kind == "conversation_resource" else kind, backend
            )
            if is_async_callable(factory):

                async def wrap(config, context):
                    return resource_type(
                        await factory(config, context),
                        namespaces=namespaces,
                        default_namespace=default_namespace,
                    )
            else:

                def wrap(config, context):
                    return resource_type(
                        _completed(factory(config, context), "Session backend factory"),
                        namespaces=namespaces,
                        default_namespace=default_namespace,
                    )

            return wrap, options
        entry = self._factories.get((kind, declaration["adapter"]))
        if entry is None:
            raise ValidationError("Adapter is not explicitly registered")
        factory, validator = entry
        config = json.loads(canonical(declaration["config"]))
        if validator is not None:
            try:
                outcome = _completed(validator(json.loads(canonical(config))), "Adapter validator")
                if outcome is not None:
                    raise ValidationError("Adapter validator must return None")
            except ValidationError:
                raise
            except Exception as exc:
                raise ValidationError("Adapter configuration is invalid") from exc
        return factory, config


class RuntimeBuilder:
    def __init__(
        self, registry=None, *, store_factory=SQLiteStore, engine_factory=LocalEngine, base_dir=None
    ):
        self.registry = ComponentRegistry() if registry is None else registry
        self.store_factory, self.engine_factory = store_factory, engine_factory
        self.base_dir = Path.cwd().resolve() if base_dir is None else Path(base_dir).resolve()
        if (
            not isinstance(self.registry, ComponentRegistry)
            or not _synchronous(store_factory)
            or not _synchronous(engine_factory)
        ):
            raise ValidationError(
                "RuntimeBuilder requires an explicit registry and synchronous factories"
            )

    def _prepare_profile(self, profile):
        if not isinstance(profile, RuntimeProfile):
            raise ValidationError("Build a RuntimeProfile")
        tools = profile.components.get("tools")
        if (
            tools is not None
            and tools["adapter"] in {"codex-coding-postgres", "codex-coding-connected-postgres"}
            and ("tools", tools["adapter"]) in self.registry._factories
        ):
            raise ValidationError("PostgreSQL Coding requires original Temporal History")
        from .parent_completion_factories import preflight_parent_completion_providers
        from .query_factories import preflight_query_providers
        from .user_input_factories import preflight_user_input

        preflight_query_providers(profile)
        preflight_parent_completion_providers(profile)
        preflight_user_input(profile)
        from .coding_factories import preflight_coding_references

        preflight_coding_references(profile)
        histories = model_history_declarations(profile)
        if histories and "model_continuation" not in profile.components:
            raise ValidationError(
                "Model history requires explicit model_continuation configuration"
            )
        validate_session_history_declarations(
            profile,
            source_available=_synchronous(getattr(self.store_factory, "create_memory", None)),
        )
        validate_continuation_declarations(
            profile, enabled="model_continuation" in profile.components
        )
        providers = {
            name: self.registry.prepare("provider", value)
            for name, value in profile.providers.items()
        }
        components = {
            kind: self.registry.prepare(kind, value) for kind, value in profile.components.items()
        }
        bindings = [
            (
                declaration,
                self.registry.prepare(
                    _BINDING_FACTORY_KINDS[declaration["role"]], declaration["component"]
                ),
            )
            for declaration in profile.binding_components or []
        ]
        return providers, components, bindings

    def validate_profile(self, profile):
        """Check declarations through the registered validators without constructing resources."""
        self._prepare_profile(profile)
        return profile.identity

    def _prepare(self, profile, db_path, scope):
        scope = Scope() if scope is None else scope
        if not isinstance(scope, Scope):
            raise ValidationError("Runtime scope must be supplied by a trusted host")
        providers, components, bindings = self._prepare_profile(profile)
        path = str(Path(db_path).resolve())
        return scope, path, providers, components, bindings

    def _store(self, path):
        try:
            return _completed(self.store_factory(path), "Execution store factory")
        except RalfError:
            raise
        except Exception as exc:
            raise ValidationError("Execution authority could not be constructed") from exc

    def build(
        self, profile, db_path, *, scope=None, admission_policy=None, telemetry=None, metrics=None
    ):
        from .admission_factories import host_options
        from .runtime_metrics import metrics_option
        from .telemetry import tracing_option

        tracing_option(telemetry)
        metrics_option(metrics)
        host_admission = host_options(profile, admission_policy)
        scope, path, providers, components, bindings = self._prepare(profile, db_path, scope)
        if any(
            not _synchronous(factory)
            for factory, _ in [
                *providers.values(),
                *components.values(),
                *(prepared for _, prepared in bindings),
            ]
        ):
            raise ValidationError("Async adapter factories require await RuntimeBuilder.abuild")
        store = self._store(path)
        context, candidate = BuildContext(store, path, scope, self.base_dir), None

        def construct(prepared):
            factory, config = prepared
            return _completed(factory(config, context), "Adapter factory")

        try:
            built_providers = {name: construct(prepared) for name, prepared in providers.items()}
            for provider in built_providers.values():
                validate_component_identity(provider, ("complete",), label="Provider")
            context.providers = MappingProxyType(built_providers)
            context.tools = (
                construct(components.pop("tools")) if "tools" in components else ToolRegistry()
            )
            options = {kind: construct(prepared) for kind, prepared in components.items()}
            from .local_policy_factories import validate_local_policy_result

            validate_local_policy_result(options)
            from .admission_factories import validate_admission_result

            validate_admission_result(options)
            options.update(host_admission)
            if telemetry is not None:
                options["telemetry"] = telemetry
            if metrics is not None:
                options["metrics"] = metrics
            if profile.binding_components is not None:
                from .binding_catalog import BindingCatalog

                catalog = BindingCatalog(scope=scope)
                for declaration, prepared in bindings:
                    catalog.register(
                        declaration["role"],
                        declaration["component_id"],
                        declaration["version"],
                        construct(prepared),
                    )
                options["binding_catalog"] = catalog
            candidate = _completed(
                self.engine_factory(
                    store,
                    providers=built_providers,
                    tools=context.tools,
                    scope=scope,
                    runtime_profile=profile.identity,
                    **options,
                ),
                "Execution engine factory",
            )
            validate_engine(candidate)
            from .user_input_factories import validate_user_input_controls

            validate_user_input_controls(
                candidate,
                context.tools,
                policies_selected="user_input_policies" in profile.components,
            )
            return RuntimeInstance(candidate, context)
        except BaseException as exc:
            # Retain the candidate before inspecting its cleanup port: even
            # metadata lookup can fail while it still owns the coordinator.
            cleanup = RuntimeInstance._for_cleanup(candidate, context)
            try:
                if not _has_engine_close(candidate):
                    cleanup = RuntimeInstance._for_cleanup(None, context)
                cleanup.close()
            except BaseException as cleanup_error:
                raise RuntimeBuildError(cleanup) from cleanup_error
            if isinstance(exc, RalfError) or not isinstance(exc, Exception):
                raise
            raise RuntimeBuildError(cleanup) from exc

    async def abuild(
        self, profile, db_path, *, scope=None, admission_policy=None, telemetry=None, metrics=None
    ):
        from .admission_factories import host_options
        from .runtime_metrics import metrics_option
        from .telemetry import tracing_option

        tracing_option(telemetry)
        metrics_option(metrics)
        host_admission = host_options(profile, admission_policy)
        scope, path, providers, components, bindings = self._prepare(profile, db_path, scope)
        store = self._store(path)
        context = BuildContext(store, path, scope, self.base_dir, allow_async=True)
        candidate = None

        async def construct(prepared):
            factory, config = prepared
            value = (
                await factory(config, context)
                if is_async_callable(factory)
                else factory(config, context)
            )
            return _completed(value, "Adapter factory")

        try:
            built_providers = {
                name: await construct(prepared) for name, prepared in providers.items()
            }
            for provider in built_providers.values():
                validate_component_identity(provider, ("complete",), label="Provider")
            context.providers = MappingProxyType(built_providers)
            context.tools = (
                await construct(components.pop("tools"))
                if "tools" in components
                else ToolRegistry()
            )
            options = {kind: await construct(prepared) for kind, prepared in components.items()}
            from .local_policy_factories import validate_local_policy_result

            validate_local_policy_result(options)
            from .admission_factories import validate_admission_result

            validate_admission_result(options)
            options.update(host_admission)
            if telemetry is not None:
                options["telemetry"] = telemetry
            if metrics is not None:
                options["metrics"] = metrics
            if profile.binding_components is not None:
                from .binding_catalog import BindingCatalog

                catalog = BindingCatalog(scope=scope)
                for declaration, prepared in bindings:
                    catalog.register(
                        declaration["role"],
                        declaration["component_id"],
                        declaration["version"],
                        await construct(prepared),
                    )
                options["binding_catalog"] = catalog
            candidate = _completed(
                self.engine_factory(
                    store,
                    providers=built_providers,
                    tools=context.tools,
                    scope=scope,
                    runtime_profile=profile.identity,
                    **options,
                ),
                "Execution engine factory",
            )
            validate_engine(candidate)
            from .user_input_factories import validate_user_input_controls

            validate_user_input_controls(
                candidate,
                context.tools,
                policies_selected="user_input_policies" in profile.components,
            )
            return RuntimeInstance(candidate, context)
        except BaseException as exc:
            # Rejected candidates may not implement a valid drain port. Their
            # synchronous close remains responsible for the authority gate.
            cleanup = RuntimeInstance._for_cleanup(candidate, context)
            try:
                if not _has_engine_close(candidate):
                    cleanup = RuntimeInstance._for_cleanup(None, context)
                await cleanup.aclose()
            except BaseException as cleanup_error:
                raise RuntimeBuildError(cleanup) from cleanup_error
            if isinstance(exc, (RalfError, asyncio.CancelledError)):
                raise
            if not isinstance(exc, Exception):
                raise
            raise RuntimeBuildError(cleanup) from exc
