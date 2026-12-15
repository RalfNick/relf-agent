"""Deterministic Temporal Run state. Only a Workflow may persist this value.

The PostgreSQL journal is deliberately absent here: commands, credits, Actions,
and terminal decisions are replayed exclusively from Temporal History.
"""

import copy
import hashlib
import json

from jsonschema import Draft202012Validator

from .approval_feedback import MODEL_FEEDBACK, rejection_message, tool_pending
from .decisions import final_output, validate_call_ids, validate_decision
from .errors import (
    AgentLimitExceeded,
    AuthorizationDenied,
    DefinitionMismatch,
    IdempotencyConflict,
    ValidationError,
)
from .governance import TemporalExecutionPolicy
from .harness import DecisionProposal
from .model_evidence import settlement_usage, validate_model_usage, validate_received_response
from .run_listing import STATUS_TIMESTAMP_KEY
from .temporal_artifact_bindings import validate_protocol as validate_artifacts
from .temporal_facts_state import validate_protocol as validate_facts_protocol
from .temporal_facts_state import validate_snapshot as validate_facts_snapshot
from .temporal_knowledge_state import validate_protocol as validate_knowledge_protocol
from .temporal_knowledge_state import validate_snapshot as validate_knowledge_snapshot
from .temporal_parallel_reads import enabled as parallel_reads_enabled
from .temporal_parallel_reads import pending_tools, retry_read
from .temporal_parallel_reads import validate_registration as validate_parallel_reads
from .temporal_session_data_state import validate_protocol as validate_session_data_protocol
from .temporal_session_data_state import validate_snapshot as validate_session_snapshot
from .temporal_session_model_history import freeze as freeze_native_history
from .temporal_session_save_state import validate_protocol as validate_session_save_protocol
from .temporal_session_state import validate_history as validate_session_history
from .temporal_session_state import validate_protocol as validate_session_protocol
from .tool_selection import recent_committed_tool, uses_followups
from .tools import ToolSpec
from .types import AgentSpec, ToolCall, canonical, credits, digest

TERMINAL = frozenset({"succeeded", "failed", "cancelled"})
KERNEL = "temporal-1"
WORKFLOW_NAME = "ralf.temporal.run.v1"
MODEL_ACTIVITY = "ralf.temporal.model.v1"
MODEL_ADOPTION_ACTIVITY = "ralf.temporal.model-adoption.v1"
TOOL_ACTIVITY = "ralf.temporal.tool.v1"
RECONCILE_ACTIVITY = "ralf.temporal.reconcile.v1"
ACK_ACTIVITY = "ralf.temporal.evidence.v1"
CONTEXT_ACTIVITY = "ralf.temporal.context.v1"


def detached(value):
    canonical(value)
    return _copy_json_tree(value, {})


def _copy_json_tree(value, memo):
    # Most History evidence is made of native JSON containers. Keep their
    # order and shared references, and delegate Python-specific values such
    # as tuples and subclasses to the original copy implementation.
    kind = type(value)
    if value is None or kind is str or kind is int or kind is bool or kind is float:
        return value
    identity = id(value)
    previous = memo.get(identity, memo)
    if previous is not memo:
        return previous
    if kind is list:
        items = []
        memo[identity] = items
        for item in value:
            items.append(_copy_json_tree(item, memo))
        return items
    if kind is dict:
        fields = {}
        memo[identity] = fields
        for key, item in value.items():
            copied = _copy_json_tree(item, memo)
            fields[_copy_json_tree(key, memo)] = copied
        return fields
    return copy.deepcopy(value, memo)


def text(value, label):
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{label} must be a non-empty string")


def validate_schema_references(schema):
    """Keep every Workflow Schema check deterministic and free of network I/O."""
    if not isinstance(schema, dict):
        return
    for key in ("$ref", "$dynamicRef", "$recursiveRef"):
        reference = schema.get(key)
        if isinstance(reference, str) and not reference.startswith("#"):
            raise ValidationError("Temporal requires local Schema references")
    for key in (
        "additionalProperties",
        "unevaluatedProperties",
        "propertyNames",
        "additionalItems",
        "unevaluatedItems",
        "contains",
        "not",
        "if",
        "then",
        "else",
        "contentSchema",
    ):
        validate_schema_references(schema.get(key))
    for key in ("allOf", "anyOf", "oneOf", "prefixItems"):
        for value in schema.get(key, ()):
            validate_schema_references(value)
    items = schema.get("items")
    for value in items if isinstance(items, list) else (items,):
        validate_schema_references(value)
    for key in (
        "$defs",
        "definitions",
        "properties",
        "patternProperties",
        "dependentSchemas",
        "dependencies",
    ):
        values = schema.get(key, {})
        if isinstance(values, dict):
            for value in values.values():
                validate_schema_references(value)


def validate_manifest(manifest):
    from .temporal_deployment_protocol import validate_protocol as validate_deployment

    validate_deployment(manifest)
    if isinstance(manifest, dict) and "runtime_profile" in manifest:
        from .types import runtime_profile_identity

        runtime_profile_identity(manifest["runtime_profile"])
    if not isinstance(manifest, dict) or manifest.get("kernel") not in {
        KERNEL,
        "temporal-2",
        "temporal-3",
    }:
        raise DefinitionMismatch("Unsupported Temporal runtime release")
    if "workflow_vision_protocol" in manifest and (
        type(manifest["workflow_vision_protocol"]) is not int
        or manifest["workflow_vision_protocol"] != 1
    ):
        raise DefinitionMismatch("Unsupported Temporal Workflow image protocol")
    if "graph_vision_protocol" in manifest and (
        type(manifest["graph_vision_protocol"]) is not int or manifest["graph_vision_protocol"] != 1
    ):
        raise DefinitionMismatch("Unsupported Temporal Graph Workflow image protocol")
    from .vision import MEMBER_VISION_PROTOCOLS

    for protocol in MEMBER_VISION_PROTOCOLS.values():
        if protocol in manifest and (
            type(manifest[protocol]) is not int or manifest[protocol] != 1
        ):
            raise DefinitionMismatch(f"Unsupported Temporal image protocol: {protocol}")
    if "stream_updates" in manifest:
        from .stream_updates import StreamUpdatePolicy

        StreamUpdatePolicy.from_identity(manifest["stream_updates"])
    if manifest["kernel"] == "temporal-3":
        if (
            type(manifest.get("binding_protocol")) is not int
            or manifest.get("binding_protocol")
            not in (
                1,
                2,
                3,
                4,
                5,
                6,
                7,
                8,
                9,
                10,
                11,
                12,
                13,
                14,
                15,
                16,
                17,
                18,
                19,
                20,
                21,
                22,
                23,
            )
            or manifest.get("dispatch_admission") != "history-1"
        ):
            raise DefinitionMismatch("Unsupported Temporal binding/memory protocol")
    if manifest["kernel"] == "temporal-2" or (
        manifest["kernel"] == "temporal-3" and "managed_context" in manifest
    ):
        managed = manifest.get("managed_context", {})
        if (
            managed.get("version") != 1
            or managed.get("summary_credits") != 1
            or managed.get("policy") != manifest.get("context_builder")
        ):
            raise DefinitionMismatch("Unsupported managed Temporal context release")
    elif "managed_context" in manifest:
        raise DefinitionMismatch("Managed context requires an explicit Temporal protocol")
    from .temporal_context_read_protocol import validate_protocol as validate_context_reads

    validate_context_reads(manifest)
    from .temporal_tool_execution import validate_protocol as validate_tool_execution

    validate_tool_execution(manifest)
    from .temporal_coding_composition_protocol import validate_protocol as validate_composition

    validate_composition(manifest)
    if "coding_execution_protocol" in manifest or manifest.get("binding_protocol") in (
        11,
        12,
        13,
        14,
        15,
        16,
        17,
        18,
        19,
        20,
        21,
        22,
        23,
    ):
        from .temporal_coding_protocol import validate_protocol as validate_coding_protocol

        validate_coding_protocol(manifest)
    from .binding_sandbox import validate_sandbox_protocol

    validate_sandbox_protocol(manifest)
    validate_artifacts(manifest)
    validate_facts_protocol(manifest)
    validate_knowledge_protocol(manifest)
    validate_session_protocol(manifest)
    validate_session_data_protocol(manifest)
    validate_session_save_protocol(manifest)
    from .temporal_limits_state import validate_protocol as validate_limits_protocol

    validate_limits_protocol(manifest)
    from .temporal_completion_state import validate_protocol as validate_completion_protocol

    validate_completion_protocol(manifest)
    if "parent_completion_protocol" in manifest or manifest.get("binding_protocol") == 9:
        from .temporal_parent_completion_state import (
            validate_protocol as validate_parent_completion,
        )

        validate_parent_completion(manifest)
    from .temporal_decision_state import validate_protocol as validate_decision_protocol

    validate_decision_protocol(manifest)
    from .temporal_decision_state import validate_continuation_protocol

    validate_continuation_protocol(manifest)
    from .temporal_decision_state import validate_model_history_protocol

    validate_model_history_protocol(manifest)
    from .temporal_user_input import validate_protocol as validate_inputs

    validate_inputs(manifest)
    from .temporal_mcp_forms import validate as validate_mcp_forms

    validate_mcp_forms(manifest)
    if "workspace_binding_protocol" in manifest:
        if type(manifest["workspace_binding_protocol"]) is not int or manifest[
            "workspace_binding_protocol"
        ] not in {1, 2}:
            raise DefinitionMismatch("Unsupported Temporal Workspace binding protocol")
        from .binding_workspace import _record, has_writable_workspace

        writable = has_writable_workspace(manifest.get("tools", {}))
        if writable != (manifest["workspace_binding_protocol"] == 2):
            raise DefinitionMismatch(
                "Workspace protocol differs from native published capabilities"
            )

        for record in manifest.get("binding_catalog", {}).get("records", {}).values():
            if record["role"] == "workspace":
                _record(record["identity"])
    if "skills_binding_protocol" in manifest:
        if (
            type(manifest["skills_binding_protocol"]) is not int
            or manifest["skills_binding_protocol"] != 1
        ):
            raise DefinitionMismatch("Unsupported Temporal Skills binding protocol")
        from .binding_skills import _record

        for record in manifest.get("binding_catalog", {}).get("records", {}).values():
            if record["role"] == "skills":
                _record(record["identity"])
    for key in ("tools", "providers", "harness", "context_builder", "tool_executor", "policy"):
        if not isinstance(manifest.get(key), dict):
            raise ValidationError(f"Temporal runtime release requires {key}")
    from .temporal_node_protocol import validate_protocol as validate_nodes

    validate_nodes(manifest)
    if not manifest["providers"] and manifest.get("workflow_node_protocol") != 1:
        raise ValidationError("Temporal runtime requires explicit providers")
    for name, identity in manifest["providers"].items():
        text(name, "Provider name")
        if not isinstance(identity, dict) or not identity:
            raise ValidationError("Temporal requires non-empty provider identities")
    for name, value in manifest["tools"].items():
        try:
            implementation = value["implementation_digest"]
            if not isinstance(implementation, str) or len(implementation) != 64:
                raise ValidationError("Invalid Temporal tool manifest implementation identity")
            spec = ToolSpec(
                **{key: item for key, item in value.items() if key != "implementation_digest"}
            )
            if spec.name != name:
                raise ValidationError("Invalid Temporal tool manifest name")
            validate_schema_references(spec.input_schema)
        except (KeyError, TypeError, ValueError) as exc:
            raise ValidationError("Invalid Temporal tool manifest") from exc
    validate_parallel_reads(manifest)
    canonical(manifest)
    return detached(manifest)


def validate_coding_selection(manifest, names):
    """Only explicitly published finite original Coding releases may select tools."""
    for name in names:
        tool = manifest.get("tools", {}).get(name, {})
        config = tool.get("config", {})
        if "delegated_runner" in config and "coding_execution_protocol" not in manifest:
            raise DefinitionMismatch(
                "Delegated coding is supported only by the original Local authority"
            )


def validate_request(request, manifest, *, fresh_handoffs=False, session_binding=False):
    validate_session_history(request, manifest)
    credits(request["budget"])
    if request.get("session_id") is not None:
        raise ValidationError("Temporal shared sessions are not supported")
    definition = request["definition"]
    from .temporal_node_protocol import MARKER, is_node_request, validate_node_request

    lineage = request.get("session_lineage")
    if isinstance(lineage, dict) and "image_digest" in lineage and "vision_images" not in request:
        raise DefinitionMismatch("Session lineage lost the original image snapshot")
    if "vision_images" in request:
        from .vision import (
            MEMBER_VISION_PROTOCOLS,
            WORKFLOW_VISION_PROTOCOLS,
            VisionInput,
            require_image_session_release,
            validate_image_definition,
            vision_prompt,
        )

        kind = definition["kind"]
        if is_node_request(request):
            raise ValidationError("Image input requires an Agent or orchestration definition")
        validate_image_definition(definition)
        protocol = WORKFLOW_VISION_PROTOCOLS.get(kind)
        if protocol is not None and manifest.get(protocol) != 1:
            raise ValidationError("Image Workflow requires a supported release")
        if (
            (kind != "agent" or manifest.get("session_deployment_protocol") == 1)
            and "session_turn" in request
            or "session_lineage" in request
            or "session_observer" in request
        ):
            require_image_session_release(kind, manifest)
        prompt = request["input"]
        if kind == "agent" and any(
            manifest.get(name) == 1 for name in MEMBER_VISION_PROTOCOLS.values()
        ):
            prompt = vision_prompt(prompt)
        VisionInput.from_parts(prompt, request["vision_images"])
    if is_node_request(request):
        validate_node_request(request, manifest)
        policy = (
            TemporalExecutionPolicy.from_identity(manifest["execution_policy"])
            if "execution_policy" in manifest
            else TemporalExecutionPolicy()
        )
        alias = definition["steps"][0]["tool"]
        if policy.allowed_tools is not None and alias not in policy.allowed_tools:
            raise ValidationError("Tool forbidden by execution policy")
        return
    if MARKER in request:
        raise ValidationError("Ordinary Agent cannot import a private node origin")
    policy = (
        TemporalExecutionPolicy.from_identity(manifest["execution_policy"])
        if "execution_policy" in manifest
        else TemporalExecutionPolicy()
    )
    if definition.get("kind") in {"graph", "team", "dynamic"}:
        if "orchestration" not in manifest:
            raise ValidationError(
                "Temporal supports native AgentSpec or sequential WorkflowSpec; registered orchestration release required"
            )
        from .spec_codec import agent_steps, decode_spec, validate_definition_tree
        from .workflow import GraphWorkflowSpec

        value = validate_definition_tree(definition)
        decode_spec(value)
        if not session_binding:
            from .schema_validation import validate_workflow_input

            validate_workflow_input(definition, request["input"])
        stack = [(definition, 0)]
        planner_agents = []
        while stack:
            current, depth = stack.pop()
            if depth >= policy.max_depth:
                raise ValidationError("Distributed definition exceeds registered depth")
            if current.get("max_concurrency", 1) > policy.max_concurrency:
                raise ValidationError("Concurrency exceeds execution policy")
            kind = current.get("kind", "agent")
            if kind == "graph":
                graph = GraphWorkflowSpec.from_dict(current)
                from .temporal_node_protocol import validate_graph

                validate_graph(graph, request, manifest)
                for node in graph.nodes:
                    validate_schema_references(node.output_schema)
                graph_value = graph.to_dict()
                from .workflow_compensation import validate_compensation_tools
                from .workflow_join import validate_alternative_tools

                validate_alternative_tools(graph_value["nodes"], manifest["tools"])
                validate_compensation_tools(graph_value["nodes"], manifest["tools"])
                if "workflow_nodes" in manifest:
                    from .workflow_state_reducer import validate_reducer_nodes

                    validate_reducer_nodes(graph_value, manifest["tools"])
                validate_schema_references(graph_value["output_schema"])
                validate_schema_references(graph_value.get("state", {}).get("schema"))
            elif kind in {"team", "dynamic"}:
                if "state" in current:
                    validate_schema_references(current["state"].get("schema"))
                if (
                    kind == "team"
                    and current.get("max_steps") is not None
                    and current["max_steps"] > policy.max_children
                ):
                    raise ValidationError("Team step limit exceeds execution policy")
                if current.get("input_policy") is not None and (
                    manifest.get("user_input_protocol") != 1
                    or current["input_policy"] not in manifest.get("user_input_policies", {})
                ):
                    raise DefinitionMismatch("Original planner input policy unavailable")
                registries = manifest["orchestration"]
                fields = (
                    [("strategy", "teams")]
                    if kind == "team"
                    else [("planner", "planners"), ("verifier", "verifiers")]
                )
                for field, registry in fields:
                    if current[field] not in registries[registry]:
                        raise DefinitionMismatch("Orchestration component unavailable")
                if kind == "team":
                    from .teams import ReducerTeam
                    from .workflow_state_reducer import validate_team_reducer_members

                    if registries["teams"][current["strategy"]]["identity"] == ReducerTeam.identity:
                        ReducerTeam.validate_definition(current)
                    if current.get("state_reducer_members"):
                        validate_team_reducer_members(current, manifest["tools"])
                if fresh_handoffs and kind == "team":
                    from .team_handoff import HandoffTeam, validate_handoff_schemas

                    if registries["teams"][current["strategy"]]["identity"] == HandoffTeam.identity:
                        validate_handoff_schemas(current)
                if current.get("completion_policy") is not None:
                    name = current["completion_policy"]
                    if manifest.get("parent_completion_protocol") != 1 or name not in manifest.get(
                        "parent_completion_policies", {}
                    ):
                        raise DefinitionMismatch("Parent completion policy unavailable")
                    registration = manifest["parent_completion_policies"][name]
                    if registration["stage_registration"] is not None:
                        if kind == "team" and current.get("max_steps") == policy.max_children:
                            raise ValidationError(
                                "Team step limit must leave a child slot for its verifier"
                            )
                        executor = registration.get("effective_executor_release")
                        if executor is None:
                            planner_agents.append(registration["effective_agent_release"]["step"])
                        else:
                            stack.append((executor["definition"], depth + 1))
                if kind == "dynamic":
                    planner = registries["planners"][current["planner"]]
                    if planner.get("agent") is not None:
                        planner_agents.append(planner["agent"])
                stack.extend((member, depth + 1) for member in current["members"].values())
        steps = agent_steps(definition) + planner_agents
    else:
        if definition.get("kind") not in {"agent", "sequence"}:
            raise ValidationError("Temporal supports native AgentSpec or sequential WorkflowSpec")
        if not isinstance(definition.get("steps"), list) or not definition["steps"]:
            raise ValidationError("Temporal requires at least one native Agent step")
        steps = definition["steps"]
        if not session_binding:
            from .schema_validation import validate_workflow_input

            validate_workflow_input(definition, request["input"])
    resolved_topology = False
    if request.get("agent_bindings"):
        from .binding_paths import agent_paths
        from .binding_types import AgentBindingDescriptor
        from .temporal_bindings import effective_step, validate_bindings

        validate_bindings(request, manifest)
        steps = [
            effective_step(
                value,
                manifest,
                request["agent_bindings"].get(path, AgentBindingDescriptor().to_dict()),
            )
            for path, value in agent_paths(definition).items()
        ] + (planner_agents if definition["kind"] in {"graph", "team", "dynamic"} else [])
        from .temporal_bindings import _plain_binding_inputs

        protocol = manifest.get("deployment_admission_protocol") if type(manifest) is dict else None
        resolved_topology = (
            type(request) is dict
            and type(protocol) is dict
            and type(protocol.get("version")) is int
            and protocol["version"] == 4
            and "coding_execution_protocol" in manifest
            and definition["kind"] in {"graph", "team", "dynamic"}
            and _plain_binding_inputs(manifest, request)
        )
    from .temporal_coding_composition_protocol import enabled as composition_enabled
    from .temporal_coding_composition_protocol import validate_topology

    if composition_enabled(manifest):
        if resolved_topology:
            from .temporal_coding_composition_protocol import (
                _topology_definitions,
                _validate_hidden_agents,
            )

            for composite in _topology_definitions(definition, manifest):
                _validate_hidden_agents(composite, manifest)
        else:
            validate_topology(request, manifest)
    if (
        not composition_enabled(manifest)
        and definition.get("kind") not in {"agent", "sequence"}
        and any(
            "delegated_runner" in manifest.get("tools", {}).get(name, {}).get("config", {})
            for value in steps
            for name in value.get("tools", ())
        )
    ):
        raise DefinitionMismatch("Temporal Coding requires original Agent or sequence topology")
    for value in steps:
        spec = AgentSpec(**value)
        if manifest.get("workflow_node_protocol") == 1:
            from .workflow_executors import is_alias

            if any(is_alias(name) for name in spec.tools):
                raise ValidationError("Agent cannot select private Workflow node tools")
        validate_coding_selection(manifest, spec.tools)
        validate_schema_references(spec.output_schema)
        validate_schema_references(spec.input_schema)
        if spec.provider not in manifest["providers"]:
            raise DefinitionMismatch(f"Model provider not configured: {spec.provider}")
        for name in spec.tools:
            if policy.allowed_tools is not None and name not in policy.allowed_tools:
                raise ValidationError("Tool forbidden by execution policy")
            if name not in manifest["tools"]:
                raise DefinitionMismatch(f"Tool not registered: {name}")
    from .temporal_bindings import validate_bindings

    validate_bindings(request, manifest)
    from .binding_paths import agent_paths
    from .temporal_bindings import effective_step

    for path, descriptor in request.get("agent_bindings", {}).items():
        effective_step(agent_paths(definition)[path], manifest, descriptor)
    canonical(request)


class TemporalRunState:
    """One bounded Agent/sequence. No clocks, generated IDs, I/O, or hidden retry."""

    def __init__(self, run_id, scope, command_id, request, manifest, execution_epoch=None):
        text(run_id, "Run ID")
        text(command_id, "Command ID")
        manifest = validate_manifest(manifest)
        validate_request(request, manifest)
        self.run_id, self.scope = run_id, detached(scope)
        self.request, self.manifest = detached(request), manifest
        validate_session_history(request, manifest, scope)
        from .temporal_bindings import request_release_digest, validate_bindings
        from .temporal_node_protocol import is_node_request, validate_node_identity

        if is_node_request(request):
            validate_node_identity(request, scope, run_id, command_id)
        else:
            validate_bindings(request, manifest, scope)
        self.release_digest = request_release_digest(request, manifest)
        from .temporal_user_input import initialize as initialize_inputs

        initialize_inputs(self)
        self.epoch = execution_epoch or f"history:{run_id}"
        if "context_read_protocol" in manifest and (
            execution_epoch is not None
            and (
                type(execution_epoch) is not str
                or not execution_epoch.strip()
                or len(execution_epoch) > 1024
            )
        ):
            raise ValidationError("Context reads require a bounded original execution epoch")
        self.state, self.revision, self.result, self.error = "queued", 0, None, None
        self.node, self.decisions, self.actions = 0, 0, []
        self.limits_stages = {}
        self.completion_stages, self.pending_verification = {}, None
        self.completion_task = detached(request["input"])
        self.current_task = detached(request["input"])
        self.native_history_episodes = []
        self.native_history_snapshots = {}
        self.messages = (
            [] if is_node_request(request) else self._turn_messages(self.step, request["input"])
        )
        self.receipts, self.command_digests, self.event_log = {}, {}, []
        self.reservations, self.pending_acks = {}, []
        self.active_action, self.remote_uncertain = None, False
        self.active_read_tools = ()
        self.parallel_read_sequence = False
        self.tool_end_evidence_version = 0  # Workflow patch preserves old History replay.
        self.mcp_form_round_evidence = False
        self.reconcile_requests = []
        self.active_reconciliation = None
        self.active_evidence_ack = None
        self.deferred_acks = []
        self.context_snapshot = None
        self.session_private_snapshots = {}
        self.context_signature = None
        self.memory_stages, self.pending_completion, self.memory_recovery = {}, None, []
        self.session_stages, self.pending_session, self.session_recovery = {}, None, []
        self.managed_context_stages = {}
        self.context_read_stages = {}
        self.tool_executions = {}
        self.context_artifact_dispatches = {}
        self.context_artifact_receipts = {}
        from .temporal_managed_context import check_scope

        check_scope(manifest, self.scope)
        payload = {"kind": "submit", "scope": self.scope, "request": self.request}
        self.command_digests[command_id] = digest(payload)
        self.receipts[command_id] = self._receipt(command_id, "submit", {"state_revision": 0})
        self._emit("run_submitted", {"release_digest": self.release_digest}, bump=False)

    @property
    def step(self):
        from .temporal_node_protocol import is_node_request

        if is_node_request(self.request):
            return self.request["definition"]["steps"][0]
        from .temporal_bindings import effective_step

        step = effective_step(
            self.request["definition"]["steps"][self.node], self.manifest, self.step_bindings
        )
        from .temporal_limits_state import effective_step as limited_step

        return limited_step(self, step)

    @property
    def step_bindings(self):
        from .temporal_node_protocol import is_node_request

        if is_node_request(self.request):
            return {}
        from .temporal_bindings import step_descriptor

        return step_descriptor(self.request, self.node)

    @property
    def step_manifest(self):
        from .temporal_node_protocol import is_node_request

        if is_node_request(self.request):
            return self.manifest
        from .temporal_bindings import effective_manifest

        return effective_manifest(self.manifest, self.step_bindings)

    def context_cache_signature(self):
        source = [self.step, self.messages]
        if "session_history" in self.request:
            source.append(self.request["session_history"])
        if self.manifest["kernel"] == "temporal-3":
            source.extend([self.node, self.step_bindings])
        return digest(source)

    @staticmethod
    def _messages(step, value):
        return [
            {"role": "system", "content": step["instructions"]},
            {"role": "user", "content": value if isinstance(value, str) else canonical(value)},
        ]

    def _turn_messages(self, step, value):
        return self._messages(step, value)

    def _unsettled_credits(self):
        reserved = sum(v["amount"] for v in self.reservations.values() if v["status"] == "reserved")
        unknown = sum(v["amount"] for v in self.reservations.values() if v["status"] == "unknown")
        return reserved, unknown

    @property
    def budget(self):
        reserved, unknown = self._unsettled_credits()
        spent = sum(
            v.get("actual", 0) for v in self.reservations.values() if v["status"] == "settled"
        )
        return {
            "allowance": self.request["budget"],
            "reserved": reserved,
            "unknown": unknown,
            "spent": spent,
            "remaining": self.request["budget"] - reserved - unknown - spent,
            "reservations": detached(list(self.reservations.values())),
        }

    def _emit(self, kind, data=None, *, bump=True):
        if kind == "plan_revision_adopted" and self.kind == "dynamic":
            # Query projection only. Replay records the same event and commands.
            from collections import deque

            from .workflow_plan_revision import _RETAINED_REVISIONS, topology

            if not hasattr(self, "_plan_revisions"):
                self._plan_revisions = deque(maxlen=_RETAINED_REVISIONS)
            self._plan_revisions.append((self.plan_revision, topology(self.dag["proposal"])))
        timing = getattr(self, "run_timing_v1", None)
        if timing is not None:
            just_closed = self.state in TERMINAL and timing["terminal_at_ns"] is None
            if bump or just_closed:
                stamp = self.run_timing_clock()
                timing[STATUS_TIMESTAMP_KEY] = stamp
                if just_closed:
                    timing["terminal_at_ns"] = stamp
        if "stream_updates" in self.manifest:
            from .temporal_stream_updates import decorate_fact

            data = decorate_fact(self, kind, data or {})
        if (
            bump
            and data
            and data.get("workflow_nodes")
            and getattr(self, "kind", None) in {"dynamic", "graph"}
        ):
            from .workflow_node_checkpoint import capture_temporal

            capture_temporal(self, data)
        if bump:
            self.revision += 1
        self.event_log.append(
            {
                "run_id": self.run_id,
                "seq": len(self.event_log) + 1,
                "kind": kind,
                "data": detached(data or {}),
            }
        )

    def _receipt(self, command_id, kind, outcome, *, apply_state="applied"):
        return {
            "command_id": command_id,
            "run_id": self.run_id,
            "kind": kind,
            "record_state": "durably_recorded",
            "apply_state": apply_state,
            "outcome": detached(outcome),
        }

    def authorize(self, scope):
        if scope != self.scope:
            raise AuthorizationDenied("Run belongs to another workspace or principal")

    def command(self, command_id, payload):
        text(command_id, "Command ID")
        self.authorize(payload.get("scope"))
        identity = digest(payload)
        if command_id in self.command_digests:
            if identity != self.command_digests[command_id]:
                raise IdempotencyConflict("Command ID already identifies different content")
            return detached(self.receipts[command_id])
        from .temporal_deployment_release_state import check_unsealed

        check_unsealed(self)
        kind = payload.get("kind")
        if kind not in {"approve", "cancel", "reconcile", "drive", "send_input"}:
            raise ValidationError("Unknown Temporal command")
        if kind == "send_input":
            from .temporal_user_input import validate_command

            validate_command(self, payload)
        self._emit(
            "command_recorded", {"command_id": command_id, "kind": kind}, bump=kind != "send_input"
        )
        try:
            outcome = self._apply(kind, payload, command_id)
            receipt = self._receipt(
                command_id,
                kind,
                outcome,
                apply_state="rejected"
                if kind == "send_input" and outcome.get("rejected")
                else "applied",
            )
        except (ValidationError, DefinitionMismatch) as exc:
            receipt = self._receipt(command_id, kind, {"error": exc.code}, apply_state="rejected")
        self.command_digests[command_id] = identity
        self.receipts[command_id] = receipt
        self._emit(
            "command_applied",
            {"command_id": command_id, "kind": kind, "apply_state": receipt["apply_state"]},
            bump=kind != "send_input",
        )
        return detached(receipt)

    def _apply(self, kind, payload, command_id):
        if kind == "send_input":
            from .temporal_user_input import apply_reply

            return apply_reply(self, payload, command_id)
        if kind == "cancel":
            if self.state in {"succeeded", "failed"}:
                return {"rejected": True, "reason": "too_late"}
            if self.state == "cancelled":
                return {"reason": "already_terminal"}
            from .temporal_coding_state import enabled as coding_enabled
            from .temporal_coding_state import request_stop, stopped

            request_stop(self, {"code": "cancel_requested"})
            self.state = (
                "cancelling" if coding_enabled(self.manifest) and not stopped(self) else "cancelled"
            )
            from .temporal_node_capacity import cancel_waiting

            cancel_waiting(self)
            from .temporal_completion_state import close_pending

            close_pending(self)
            from .temporal_user_input import close_pending as close_inputs

            close_inputs(self)
            self._emit(
                "cancel_applied", {"state": self.state, "remote_stop_confirmed": self.quiescent}
            )
            return {"state_revision": self.revision, "remote_stop_confirmed": self.quiescent}
        if kind == "drive":
            return {"state_revision": self.revision}
        action = next((a for a in self.actions if a["id"] == payload.get("action_id")), None)
        if kind == "approve":
            if self.state in TERMINAL:
                return {"rejected": True, "reason": "target_closed"}
            if (
                action is None
                or action["status"] != "waiting_approval"
                or action["digest"] != payload.get("digest")
                or type(payload.get("approved")) is not bool
            ):
                raise ValidationError("Approval does not match the pending operation")
            approved = payload["approved"]
            feedback = (
                not approved
                and self.request["definition"]["kind"] != "executor"
                and self.step_manifest["tools"][action["tool"]].get("approval_rejection")
                == MODEL_FEEDBACK
            )
            if feedback:
                message = rejection_message(action)
                if self.step_manifest.get("model_history_protocol") == 2:
                    action["native_history_message"] = {
                        "order": len(self.messages),
                        "message": detached(message),
                    }
                self.messages.append(message)
                self.state, self.error = "running", None
            else:
                action["approved"] = approved
                action["status"] = "ready" if approved else "failed"
                self.state = "running" if approved else "failed"
            if not approved and not feedback:
                self.error = {"code": "approval_rejected"}
            self._emit(
                "approval_applied", {"action_id": action["id"], "approved": action["approved"]}
            )
            return {"state_revision": self.revision}
        if (
            action is None
            or action["kind"] != "tool"
            or action["status"] not in {"outcome_unknown", "completed"}
        ):
            raise ValidationError("No unknown tool effect to reconcile")
        if (
            parallel_reads_enabled(self)
            and action["status"] == "outcome_unknown"
            and (self.active_read_tools or next(pending_tools(self))["id"] != action["id"])
        ):
            raise ValidationError("Resolve the earlier read before confirming this outcome")
        if payload.get("query", False):
            if action["status"] == "completed":
                return {"reason": "already_confirmed", "state_revision": self.revision}
            if any(a["id"] == action["id"] for a in self.reconcile_requests):
                return {"reason": "query_pending", "state_revision": self.revision}
            self.reconcile_requests.append(detached(action))
            self._emit("reconciliation_requested", {"action_id": action["id"]})
            return {"state_revision": self.revision, "evidence_pending": True}
        if "result" not in payload:
            raise ValidationError("Manual reconciliation requires explicit evidence")
        from .temporal_tool_execution_state import requires_native_recovery

        if requires_native_recovery(self.manifest["tools"][action["tool"]]):
            raise ValidationError("This Action requires original native recovery with query=True")
        self.accept_tool(
            action["id"],
            {
                "ok": True,
                "result": payload["result"],
                "source": "operator",
                "command_id": command_id,
            },
            reconciled=True,
        )
        return {"state_revision": self.revision}

    @property
    def quiescent(self):
        from .temporal_coding_state import stopped as coding_stopped

        return (
            coding_stopped(self)
            and self.active_action is None
            and not self.active_read_tools
            and not self.remote_uncertain
            and not any(a.get("execution_unconfirmed", False) for a in self.actions)
            and not (
                self.mcp_form_round_evidence
                and any(
                    a["status"] == "outcome_unknown" and a["id"] in self.mcp_form_intents
                    for a in self.actions
                )
            )
            and all(value["execution_stopped"] for value in self.tool_executions.values())
            and (
                self.manifest["kernel"] != "temporal-3"
                or self.budget["reserved"] == self.budget["unknown"] == 0
            )
        )

    def snapshot(self, *, include_result=True, include_actions=True):
        from .temporal_user_input import pending as pending_inputs

        return {
            "run_id": self.run_id,
            "state": self.state,
            "state_revision": self.revision,
            "result": detached(self.result) if include_result else None,
            "error": detached(self.error),
            "pending": [
                {
                    "action_id": a["id"],
                    "digest": a["digest"],
                    "tool": a["tool"],
                    "arguments": detached(a["arguments"]),
                }
                for a in self.actions
                if a["status"] == "waiting_approval" and self.state not in TERMINAL
            ]
            + pending_inputs(self),
            "actions": detached(self.actions) if include_actions else [],
            "consistency": "authoritative",
        }

    def _workflow_evidence(self, *, details=False):
        quiescent = self.quiescent
        return {
            "backend": "temporal",
            **(
                {"node": self.node, "steps": len(self.request["definition"]["steps"])}
                if details
                else {}
            ),
            "quiescent": quiescent,
            "remote_stop_confirmed": quiescent,
            **({"active_action": self.active_action} if details else {}),
            **(
                {"active_read_tools": list(self.active_read_tools)}
                if details and "parallel_read_tools" in self.manifest
                else {}
            ),
            "unknown_remote_execution": self.remote_uncertain,
            "reconciliation_pending": bool(self.reconcile_requests or self.active_reconciliation),
            "evidence_ack_pending": bool(
                self.pending_acks
                or self.active_evidence_ack
                or self.request["definition"]["kind"] == "executor"
                and self.deferred_acks
            ),
            "deferred_evidence_acks": len(self.deferred_acks),
            **(
                {"tool_executions": detached(list(self.tool_executions.values()))}
                if details and "tool_execution_protocol" in self.manifest
                else {}
            ),
        }

    def session_completion_evidence(self):
        reserved, unknown = self._unsettled_credits()
        return {
            "snapshot": {"state": self.state},
            "budget": {"reserved": reserved, "unknown": unknown},
            "workflow": self._workflow_evidence(),
        }

    def diagnostics(self):
        return {
            "snapshot": self.snapshot(),
            "manifest": detached(self.manifest),
            "release_digest": self.release_digest,
            "budget": self.budget,
            **(
                {"input_requests": detached(self.input_requests)}
                if hasattr(self, "input_requests")
                else {}
            ),
            **(
                {"native_history_episodes": detached(self.native_history_episodes)}
                if self.manifest.get("model_history_protocol") == 2
                else {}
            ),
            **(
                {"completion_stages": detached(list(self.completion_stages.values()))}
                if self.manifest.get("completion_protocol") == 1
                else {}
            ),
            **(
                {"limits_stages": detached(list(self.limits_stages.values()))}
                if self.manifest.get("limits_protocol") == 1
                else {}
            ),
            **(
                {"memory_stages": detached(list(self.memory_stages.values()))}
                if self.manifest["kernel"] == "temporal-3"
                else {}
            ),
            **(
                {"session_stages": detached(list(self.session_stages.values()))}
                if "session_save_protocol" in self.manifest
                else {}
            ),
            **(
                {"context_stages": detached(list(self.managed_context_stages.values()))}
                if "managed_context" in self.manifest or self.managed_context_stages
                else {}
            ),
            **(
                {"context_reads": detached(list(self.context_read_stages.values()))}
                if "context_read_protocol" in self.manifest
                else {}
            ),
            "workflow": self._workflow_evidence(details=True),
        }

    def _reserve(self, action, amount):
        if amount > self.budget["remaining"]:
            self.state, self.error = "failed", {"code": "budget_exceeded"}
            self._emit("run_failed", self.error)
            return False
        attempt_id = f"{action['id']}:attempt:1"
        action["attempts"] = [{"id": attempt_id, "status": "executing"}]
        self.reservations[attempt_id] = {"id": attempt_id, "amount": amount, "status": "reserved"}
        action["status"] = "executing"
        self.active_action, self.state = action["id"], "running"
        self._emit(
            "dispatch_intent_recorded",
            {
                "action_id": action["id"],
                "attempt_id": attempt_id,
                "effect_key": action.get("effect_key"),
                "credits": amount,
            },
        )
        return True

    def _settle(self, action, usage=None, *, undispatched=False):
        if action["attempts"]:
            attempt = action["attempts"][0]
            attempt["status"] = "not_dispatched" if undispatched else "completed"
            reservation = self.reservations[attempt["id"]]
            reservation.update(
                status="settled",
                actual=0 if undispatched else reservation["amount"],
                usage=usage or {},
            )
        if self.active_action == action["id"]:
            self.active_action = None

    def envelope(self, action):
        if "delegated_execution" in action:
            return detached(action["delegated_execution"]["tool_request"])
        return {
            "runtime_manifest": detached(self.manifest),
            "scope": self.scope,
            "run_id": self.run_id,
            "action_id": action["id"],
            "attempt_id": action["attempts"][0]["id"],
            "effect_key": action["effect_key"],
            "execution_epoch": self.epoch,
            "tool": action["tool"],
            "tool_manifest": self.manifest["tools"][action["tool"]],
            "arguments": detached(action["arguments"]),
            "operation_digest": action["digest"],
            **(
                {"node_request": detached(self.request)}
                if self.request["definition"]["kind"] == "executor"
                else {}
            ),
            **(
                {"release_digest": self.release_digest}
                if "tool_execution_protocol" in self.manifest or "stream_updates" in self.manifest
                else {}
            ),
        }

    def next_operation(self):
        if getattr(self, "deployment_seal", None) is not None:
            return None
        if self.active_action is not None:
            return None
        from .temporal_coding_state import next_stop

        stop_operation = next_stop(self)
        if stop_operation is not None:
            return stop_operation
        if self.state == "cancelling":
            return None
        if self.pending_session is not None or self.session_recovery:
            from .temporal_session_save_state import next_stage as next_session

            operation = next_session(self)
            if operation is not None:
                return operation
        if self.manifest["kernel"] == "temporal-3" and (
            self.pending_completion is not None or self.memory_recovery
        ):
            from .temporal_memory_state import next_stage

            operation = next_stage(self)
            if operation is not None:
                return operation
        if self.state in TERMINAL:
            return None
        if self.state == "waiting_input":
            return None
        read = retry_read(self)
        if read is not None:
            return read
        if any(not value["execution_stopped"] for value in self.tool_executions.values()):
            return None
        if self.request["definition"]["kind"] == "executor":
            from .temporal_node_state import next_operation

            return next_operation(self)
        if str(self.node) in self.session_stages:
            # An accepted completion already owns this node. A held save may
            # only resume through its original recovery phases, never a model.
            return None
        if self.manifest.get("model_continuation_protocol") == 1:
            from .temporal_decision_state import next_adoption

            operation = next_adoption(self)
            if operation is not None:
                return operation
        from .temporal_completion_state import next_stage as next_completion

        operation = next_completion(self)
        if operation is not None:
            return operation
        from .temporal_limits_state import next_stage as next_limits

        operation = next_limits(self)
        if operation is not None:
            return operation
        pending = [
            a
            for a in self.actions
            if a["node"] == self.node and a["kind"] == "tool" and tool_pending(a)
        ]
        if pending:
            action = pending[0]
            from .temporal_node_capacity import retry_operation

            retry = retry_operation(self, action)
            if retry is not None:
                return retry
            if action["status"] in {"outcome_unknown", "waiting_approval", "blocked"}:
                return None
            from .tool_approval import requires_tool_approval

            manifest = self.step_manifest["tools"][action["tool"]]
            if requires_tool_approval(manifest, action):
                action["status"], self.state = "waiting_approval", "waiting_approval"
                self._emit(
                    "approval_requested", {"action_id": action["id"], "digest": action["digest"]}
                )
                return None
            from .temporal_mcp_forms import prepare as prepare_forms
            from .temporal_mcp_forms import resume as resume_forms

            resumed = resume_forms(self, action)
            if resumed is not None:
                return resumed
            if not self._reserve(action, manifest["cost"]):
                return None
            from .temporal_coding_state import prepare as prepare_coding
            from .temporal_tool_execution_state import prepare

            return action, prepare_forms(
                self,
                action,
                prepare(self, action, prepare_coding(self, action, self.envelope(action))),
            )
        if self.decisions >= self.step["max_decisions"]:
            self.state, self.error = "failed", {"code": "decision_limit"}
            self._emit("run_failed", self.error)
            return None
        if "managed_context" in self.step_manifest:
            from .temporal_managed_context import next_stage

            operation = next_stage(self)
            if operation is not None or self.state in TERMINAL:
                return operation
        if ("managed_context" not in self.step_manifest) and (
            self.step_manifest.get("session_data") is not None
            or self.step_manifest.get("facts_context") is not None
            or self.step_manifest.get("knowledge_context") is not None
            or self.step_manifest.get("context_registration") is not None
            or bool(self.request.get("session_history"))
            or self.step_manifest.get("model_history_protocol") == 2
            or self.request.get("session_root_snapshot") is not None
        ):
            signature = self.context_cache_signature()
            if signature != self.context_signature:
                context_id = f"{self.run_id}:context:{self.node}:{self.decisions + 1}"
                retry = getattr(self, "context_read_retries", {}).get(
                    f"{self.node}:{self.decisions}:context", 0
                )
                if retry:
                    context_id += f":retry:{retry}"
                action = {
                    "id": context_id,
                    "kind": "context",
                    "node": self.node,
                    "status": "executing",
                    "attempts": [],
                }
                self.actions.append(action)
                self.active_action, self.state = action["id"], "running"
                self._emit("context_dispatch_intent_recorded", {"action_id": action["id"]})
                request = {
                    "runtime_manifest": detached(self.manifest),
                    "scope": self.scope,
                    "run_id": self.run_id,
                    "step": detached(self.step),
                    **self.session_context_fields(),
                    **(
                        {"session_data_node": self.node}
                        if "session_data" in self.step_manifest
                        else {}
                    ),
                    **(
                        {"step_bindings": self.step_bindings}
                        if self.manifest["kernel"] == "temporal-3"
                        else {}
                    ),
                    "messages": detached(self.messages),
                    **(
                        {"session_history": detached(self.request["session_history"])}
                        if "session_history" in self.request
                        else {}
                    ),
                    **(
                        {"session_id": self.request.get("session_id") or self.run_id}
                        if "facts_context" in self.step_manifest
                        else {}
                    ),
                }
                from .temporal_context_read_state import envelope as read_envelope

                return action, read_envelope(self, action, request, "context")
        self.decisions += 1
        action = {
            "id": f"{self.run_id}:model:{self.node}:{self.decisions}",
            "kind": "model",
            "node": self.node,
            "status": "ready",
            "attempts": [],
        }
        self.actions.append(action)
        if not self._reserve(action, self.step["model_credits"]):
            return None
        request = {
            "runtime_manifest": detached(self.manifest),
            "step": detached(self.step),
            "messages": detached(self.messages),
        }
        step_manifest = self.step_manifest
        if uses_followups(step_manifest["harness"]):
            request["recent_committed_tool"] = recent_committed_tool(
                self.actions, self.messages, self.node
            )
        if self.node == 0 and "vision_images" in self.request:
            from .vision import vision_prompt

            request["vision_input"] = {
                "text": vision_prompt(self.request["input"]),
                "images": detached(self.request["vision_images"]),
            }
        if "session_data" in step_manifest:
            request["session_data_node"] = self.node
        if "session_history" in self.request:
            request["session_history"] = detached(self.request["session_history"])
        request.update(self.session_context_fields())
        if "stream_updates" in self.manifest:
            request.update(
                scope=self.scope,
                run_id=self.run_id,
                action_id=action["id"],
                attempt_id=action["attempts"][0]["id"],
                release_digest=self.release_digest,
                execution_epoch=self.epoch,
            )
        if self.manifest.get("session_protocol") == 1 or "runtime_profile" in self.manifest:
            request["scope"] = self.scope
        if self.manifest["kernel"] == "temporal-3":
            request.update(step_bindings=self.step_bindings, scope=self.scope)
        if self.context_snapshot is not None and (
            step_manifest.get("session_data") is not None
            or step_manifest.get("facts_context") is not None
            or step_manifest.get("knowledge_context") is not None
            or step_manifest.get("context_registration") is not None
            or bool(self.request.get("session_history"))
            or step_manifest.get("model_history_protocol") == 2
            or self.request.get("session_root_snapshot") is not None
        ):
            request.update(context=detached(self.context_snapshot), scope=self.scope)
        admit_dispatch = (
            self.manifest["kernel"] == "temporal-3"
            or self.manifest.get("dispatch_admission") == "history-1"
            or step_manifest.get("managed_context", {}).get("dispatch_admission") == "history-1"
        )
        if admit_dispatch:
            request.update(
                run_id=self.run_id,
                action_id=action["id"],
                release_digest=self.release_digest,
                scope=self.scope,
            )
        if self.manifest.get("model_continuation_protocol") == 1:
            # Both the digest and the independently retained request describe
            # the same JSON sent over the Activity boundary.
            encoded = canonical(request).encode()
            retained = json.loads(encoded)
            if retained != request:
                # Direct state callers may still supply Python tuples before
                # the SDK's JSON conversion. Preserve their exact values.
                retained = _copy_json_tree(request, {})
            action["dispatch_request"] = retained
            if admit_dispatch:
                action["dispatch_request_digest"] = hashlib.sha256(encoded).hexdigest()
        elif admit_dispatch:
            action["dispatch_request_digest"] = digest(request)
        return action, request

    def session_context_fields(self):
        from .temporal_session_model_history import request_fields as native_fields
        from .temporal_session_tree_reads import request_fields

        return {**request_fields(self), **native_fields(self)}

    def accept_context(self, action_id, response):
        from .temporal_context_read_state import observe, owns

        if owns(self, action_id):
            return observe(self, action_id, response, TemporalRunState._accept_context)
        return self._accept_context(action_id, response)

    def _accept_context(self, action_id, response):
        action = next(a for a in self.actions if a["id"] == action_id)
        self.active_action = None
        if not response.get("ok"):
            from .temporal_context_read_state import recreate_unadmitted

            if recreate_unadmitted(self, action, response):
                return
            action["status"] = "failed"
            if self.state not in TERMINAL:
                self.state, self.error = "failed", {"code": response.get("code", "context_failed")}
            self._emit("context_failed", {"action_id": action_id})
            return
        canonical(response)
        step = self.step
        if (
            not isinstance(response.get("references"), list)
            or not isinstance(response.get("messages"), list)
            or len(canonical(response["messages"])) > step["max_context_chars"]
        ):
            raise ValidationError("Invalid received model context")
        step_manifest = self.step_manifest
        context_fields = self.session_context_fields()
        validate_facts_snapshot(response, step_manifest)
        validate_knowledge_snapshot(response, step_manifest, self.scope)
        from .temporal_session_state import validate_context_evidence

        validate_context_evidence(response, {**self.request, **context_fields})
        validate_session_snapshot(
            response,
            step_manifest,
            {
                "scope": self.scope,
                "run_id": self.run_id,
                "session_data_node": self.node,
                "step": step,
                **context_fields,
            },
        )
        from .temporal_session_tree_reads import adopt

        adopt(self, response)
        if step_manifest.get("model_history_protocol") == 2:
            from .session_model_history import validate_model_history_frame
            from .temporal_session_model_history import frame

            validate_model_history_frame(
                frame(self),
                response["messages"],
                allow_tool_result_projection=step_manifest["model_history"]["identity"].get(
                    "allow_tool_result_projection", False
                ),
            )
        elif step_manifest.get("model_history_protocol") == 1:
            from .model_history import validate_model_history

            validate_model_history(
                self.messages,
                response["messages"],
                allow_tool_result_projection=step_manifest["model_history"]["identity"].get(
                    "allow_tool_result_projection", False
                ),
            )
        from .temporal_session_model_history import validate_native_snapshot

        validate_native_snapshot(
            response,
            step_manifest,
            {
                **self.request,
                "scope": self.scope,
                "messages": self.messages,
                **self.session_context_fields(),
            },
        )
        if "native_history_snapshot" in response:
            self.native_history_snapshots.setdefault(
                str(self.node), detached(response["native_history_snapshot"])
            )
        self.context_snapshot = detached(response)
        self.context_signature = self.context_cache_signature()
        action["status"], action["response"] = "completed", detached(response)
        self._emit(
            "context_snapshot_recorded", {"action_id": action_id, "digest": digest(response)}
        )

    def accept_managed_context(self, action_id, response):
        from .temporal_context_read_state import observe, owns
        from .temporal_managed_context import accept_stage

        if owns(self, action_id):
            return observe(self, action_id, response, accept_stage)
        accept_stage(self, action_id, response)

    def context_execution_ended(self, payload):
        from .temporal_context_read_state import ended

        return ended(self, payload)

    def accept_limits(self, action_id, response):
        from .temporal_limits_state import accept_stage

        accept_stage(self, action_id, response)

    def admit_context_dispatch(self, payload):
        from .temporal_deployment_release_state import check_unsealed

        check_unsealed(self)
        from .temporal_managed_context import admit_history

        return admit_history(self, payload)

    def operation_unknown(self, action_id, code, *, execution_stopped=False):
        action = next(a for a in self.actions if a["id"] == action_id)
        from .temporal_tool_execution_state import unknown

        unknown(self, action_id)
        from .temporal_coding_state import unknown as coding_unknown

        coding_unknown(self, action_id)
        action["status"], action["attempts"][0]["status"] = "outcome_unknown", "unknown"
        if not execution_stopped:
            if (
                getattr(self, "tool_end_evidence_version", 0) == 1
                and action["kind"] == "tool"
                and "tool_execution_protocol" not in self.manifest
            ):
                action["execution_unconfirmed"] = True
            self.remote_uncertain = True
        self.reservations[action["attempts"][0]["id"]]["status"] = "unknown"
        self.active_action = None
        if action_id in self.tool_executions:
            from .temporal_tool_execution_state import refresh

            refresh(self)
        if self.state not in TERMINAL and self.state != "cancelling":
            self.state = "waiting_reconciliation" if action["kind"] == "tool" else "failed"
            self.error = {"code": code, "action_id": action_id}
        self._emit("action_outcome_unknown", {"action_id": action_id, "code": code})

    def admit_tool_dispatch(self, payload):
        from .temporal_deployment_release_state import check_unsealed

        check_unsealed(self)
        action = (
            next((a for a in self.actions if a["id"] == payload.get("action_id")), None)
            if type(payload) is dict
            else None
        )
        if action is not None and "delegated_execution" in action:
            from .temporal_coding_state import admit_dispatch

            return admit_dispatch(self, payload)
        from .temporal_tool_execution_state import admit

        return admit(self, payload)

    def tool_execution_ended(self, payload):
        from .temporal_tool_execution_state import ended

        result = ended(self, payload)
        from .temporal_coding_state import refresh as refresh_coding

        refresh_coding(self)
        return result

    def coding_state(self, payload):
        from .temporal_coding_state import query

        return query(self, payload)

    def admit_coding_phase(self, payload):
        from .temporal_coding_state import grant

        return grant(self, payload)

    def coding_receipt(self, payload):
        from .temporal_coding_state import adopt

        return adopt(self, payload)

    def admit_coding_stop(self, payload):
        from .temporal_coding_state import admit_stop

        return admit_stop(self, payload)

    def coding_owner_stopped(self, payload):
        from .temporal_coding_state import owner_stopped

        return owner_stopped(self, payload)

    def accept_coding_stop(self, action_id, response):
        from .temporal_coding_state import accept_stop

        return accept_stop(self, action_id, response)

    def accept_failure(self, action_id, response, *, undispatched_usage=None):
        from .temporal_stream_updates import remember_observation

        remember_observation(self, action_id, response)
        if response.get("dispatched", True):
            self.operation_unknown(action_id, response.get("code", "activity_failed"))
            return
        action = next(a for a in self.actions if a["id"] == action_id)
        self._settle(action, undispatched_usage, undispatched=True)
        if response.get("blocked"):
            action["status"] = "blocked"
            if self.state not in TERMINAL:
                self.state, self.error = "waiting_reconciliation", {"code": "prior_effect_unknown"}
            self._emit(
                "prior_effect_blocks_write",
                {"action_id": action_id, "prior": response.get("prior")},
            )
            return
        action["status"] = "failed"
        if self.state not in TERMINAL:
            self.state, self.error = "failed", {"code": response.get("code", "activity_failed")}
        self._emit("run_failed", {"code": response.get("code", "activity_failed")})

    def accept_model(self, action_id, response):
        from .temporal_stream_updates import remember_observation

        remember_observation(self, action_id, response)
        if self.manifest.get("model_continuation_protocol") == 1:
            from .temporal_decision_state import accept_receipt

            return accept_receipt(self, action_id, response)
        return self._accept_model_decision(action_id, response)

    def accept_model_adoption(self, action_id, response):
        from .temporal_decision_state import accept_adoption

        return accept_adoption(self, action_id, response)

    def _accept_tool_argument_feedback(self, action, response, received):
        from .model_continuation import validate_continuation
        from .tool_argument_feedback import feedback_message, invalid_tool_arguments

        if self.state == "cancelling":
            self._emit("late_model_evidence", {"action_id": action["id"]})
            return
        marker = response["argument_feedback"]
        if type(marker) is not dict or set(marker) != {"tools", "invalid"}:
            raise ValidationError("Invalid tool argument feedback evidence")
        prepared = action.get("model_receipt", response.get("decision_evidence", {})).get(
            "prepared_request"
        )
        spec = AgentSpec(**self.step)
        manifests = self.manifest["tools"]
        if prepared is None:
            # The default Harness passes these descriptions and the response through.
            offered = [
                {
                    "type": "function",
                    "function": {
                        "name": name,
                        "description": manifests[name]["description"],
                        "parameters": manifests[name]["input_schema"],
                    },
                }
                for name in spec.tools
            ]
            if any(response.get(key) != received[key] for key in ("output", "tool_calls")):
                raise ValidationError("Tool argument feedback changed the original native decision")
        else:
            offered = prepared["tools"]
        if marker["tools"] != offered:
            raise ValidationError("Tool argument feedback changed the original offered tools")
        calls = response.get("tool_calls")
        try:
            if type(calls) is not list or "output" not in response:
                raise TypeError
            proposal = DecisionProposal(
                response["output"], tuple(ToolCall(**call) for call in calls)
            )
        except TypeError:
            raise ValidationError("Malformed tool argument feedback proposal") from None
        validate_continuation(
            received,
            proposal,
            self.step_manifest.get("provider_continuations", {}).get(spec.provider),
            enabled=self.manifest.get("model_continuation_protocol") == 1,
        )
        invalid = invalid_tool_arguments(spec, proposal, manifests, offered)
        if not invalid or invalid != marker["invalid"]:
            raise ValidationError("Tool argument feedback differs from the original Schemas")
        message = feedback_message(self.actions, self.node, self.decisions, spec, invalid)
        action.update(
            status="rejected",
            decision_error={"code": "validation_error"},
            argument_feedback=invalid,
        )
        if self.step_manifest.get("model_history_protocol") == 2:
            action["native_history_message"] = {
                "order": len(self.messages),
                "message": detached(message),
            }
        self.messages.append(message)
        self._emit("tool_argument_feedback", {"action_id": action["id"], "tools": invalid})

    def _accept_model_decision(self, action_id, response, *, already_received=False):
        decision_required = self.manifest.get("decision_protocol") == 1
        received_v2 = response.get("model_evidence_version") == 2 or (
            decision_required and "received_response" in response
        )
        if not received_v2 and not response["ok"]:
            # Recorded legacy Activity failures must replay their original History.
            self.accept_failure(action_id, response)
            return
        action = next(a for a in self.actions if a["id"] == action_id)
        if received_v2:
            received = detached(response["received_response"])
            action["received_response"] = received
            if not already_received:
                self._settle(action, settlement_usage(received.get("usage")))
        else:
            self._settle(action, response.get("usage"))
        action["status"], action["response"] = "completed", detached(response)
        if not already_received:
            self._emit("model_response_recorded", {"action_id": action_id})
        if self.state in TERMINAL:
            self._emit("late_model_evidence", {"action_id": action_id})
            return
        try:
            if decision_required and not received_v2:
                raise ValidationError("DecisionPolicy requires original received model evidence")
            if received_v2:
                validate_received_response(received)
                validate_model_usage(received["usage"])
                if not response["ok"]:
                    self._reject_model(action, response.get("code", "validation_error"))
                    return
                if response.get("usage") != received["usage"]:
                    raise ValidationError("Model evidence usage disagrees with its proposal")
                if self.manifest.get("decision_protocol") == 1:
                    from .temporal_decision_state import valid_adoption

                    if not valid_adoption(self, action, response):
                        raise ValidationError(
                            "Decision evidence differs from original request or registration"
                        )
                if "argument_feedback" in response:
                    self._accept_tool_argument_feedback(action, response, received)
                    return
                proposal = validate_decision(
                    AgentSpec(**self.step),
                    DecisionProposal(
                        response["output"],
                        tuple(ToolCall(**call) for call in response["tool_calls"]),
                    ),
                    self.manifest["tools"],
                )
                response = {
                    **response,
                    "output": proposal.output,
                    "tool_calls": [
                        {"name": call.name, "arguments": call.arguments, "call_id": call.call_id}
                        for call in proposal.tool_calls
                    ],
                }
            from .temporal_decision_state import continuation_adoption

            continuation = continuation_adoption(self, response, received if received_v2 else None)
            from .temporal_decision_state import model_history_proposal

            history_proposal = model_history_proposal(self, response)
            calls = response["tool_calls"]
            proposals = []
            for i, call in enumerate(calls):
                if call["name"] not in self.step["tools"]:
                    raise ValidationError("Model proposed an undeclared tool")
                manifest = self.manifest["tools"][call["name"]]
                if not isinstance(call["arguments"], dict) or not Draft202012Validator(
                    manifest["input_schema"]
                ).is_valid(call["arguments"]):
                    raise ValidationError("Model tool arguments do not match Schema")
                identity = f"{self.run_id}:tool:{self.node}:{self.decisions}:{i}"
                operation = {
                    "run_id": self.run_id,
                    "action_id": identity,
                    "scope": self.scope,
                    "tool": manifest,
                    "arguments": call["arguments"],
                }
                proposals.append(
                    {
                        "id": identity,
                        "kind": "tool",
                        "node": self.node,
                        "tool": call["name"],
                        "arguments": detached(call["arguments"]),
                        "digest": digest(operation),
                        "effect_key": "ralf-temporal:"
                        + digest([self.scope, self.run_id, identity]),
                        "call_id": call.get("call_id") or identity,
                        "approved": False,
                        "status": "ready",
                        "attempts": [],
                    }
                )
            if received_v2:
                validate_call_ids([item["call_id"] for item in proposals])
            from .temporal_user_input import validate_authorization, validate_batch

            validate_batch(self, proposals)
            validate_authorization(self, action, response, proposals)
            from .temporal_limits_state import tool_batch_allowed

            if not tool_batch_allowed(self, proposals):
                raise AgentLimitExceeded("Agent tool action limit exceeded")
            if proposals:
                self.actions.extend(proposals)
                from .model_continuation import assistant_message

                native_proposals = proposals
                if history_proposal is not None:
                    native_proposals = [
                        {
                            "tool": raw["name"],
                            "arguments": raw["arguments"],
                            "call_id": actual["call_id"],
                        }
                        for raw, actual in zip(
                            history_proposal["tool_calls"], proposals, strict=True
                        )
                    ]
                message = assistant_message(
                    response["output"],
                    native_proposals,
                    received=received if received_v2 else None,
                    continuation=continuation,
                )
                if (
                    history_proposal is not None
                    and response["output"] is not None
                    and not isinstance(response["output"], str)
                ):
                    message["content"] = canonical(response["output"])
                if self.step_manifest.get("model_history_protocol") == 2:
                    action["native_history_message"] = {
                        "order": len(self.messages),
                        "message": detached(message),
                    }
                self.messages.append(message)
                self._emit(
                    "decision_adopted",
                    {"action_id": action_id, "proposed_actions": [a["id"] for a in proposals]},
                )
                from .temporal_user_input import adopt_tool

                if len(proposals) == 1:
                    adopt_tool(self, proposals[0])
            else:
                result = final_output(response["output"], self.step["output_schema"])
                if self.step_manifest.get("model_history_protocol") in (1, 2):
                    from .model_continuation import assistant_message

                    message = assistant_message(
                        response["output"],
                        [],
                        received=received if received_v2 else None,
                        continuation=continuation,
                    )
                    # Preserve raw text/null; map finite non-text JSON to chat content.
                    # The original received/proposed DTO keeps its JSON value type.
                    if response["output"] is not None and not isinstance(response["output"], str):
                        message["content"] = canonical(response["output"])
                    if self.step_manifest.get("model_history_protocol") == 2:
                        action["native_history_message"] = {
                            "order": len(self.messages),
                            "message": detached(message),
                        }
                    self.messages.append(message)
                    self._emit("decision_adopted", {"action_id": action_id, "proposed_actions": []})
                from .temporal_completion_state import prepare as prepare_completion

                if not prepare_completion(self, action, result):
                    self.finish_output(action, result)
        except (
            ValidationError,
            AuthorizationDenied,
            AgentLimitExceeded,
            DefinitionMismatch,
        ) as exc:
            if received_v2:
                self._reject_model(action, exc.code)
            else:
                self.state, self.error = "failed", {"code": exc.code}
                self._emit("run_failed", self.error)

    def finish_output(self, action, result):
        from .temporal_memory_state import prepare

        if not prepare(self, action, result):
            self.complete_node(result)

    def accept_completion(self, action_id, response):
        from .temporal_completion_state import accept_stage

        accept_stage(self, action_id, response)

    def complete_node(self, result):
        if not self._freeze_native_history():
            return
        from .temporal_session_save_state import prepare as prepare_session

        if not prepare_session(self, result):
            self._complete_node(result)

    def _complete_node(self, result):
        if not self._freeze_native_history():
            return
        self._emit("node_completed", {"node": self.node, "result_digest": digest(result)})
        if self.node + 1 < len(self.request["definition"]["steps"]):
            from .schema_validation import validate_agent_input

            try:
                validate_agent_input(self.request["definition"]["steps"][self.node + 1], result)
            except ValidationError as exc:
                self.state, self.error = "failed", {"code": exc.code}
                self._emit("run_failed", self.error)
                return
            self.node += 1
            self.completion_task = detached(result)
            self.current_task = detached(result)
            self.decisions, self.messages = 0, self._turn_messages(self.step, result)
        else:
            self.state, self.result = "succeeded", detached(result)
            self._emit("run_succeeded", {"result_digest": digest(result)})

    def _freeze_native_history(self):
        try:
            freeze_native_history(self)
            return True
        except (DefinitionMismatch, ValidationError) as exc:
            self.state, self.error = "failed", {"code": exc.code}
            self._emit("run_failed", self.error)
            return False

    def accept_memory(self, action_id, response):
        from .temporal_memory_state import accept_stage

        accept_stage(self, action_id, response)

    def accept_session(self, action_id, response):
        from .temporal_session_save_state import accept_stage

        accept_stage(self, action_id, response)

    def session_execution_ended(self, proof):
        self.authorize(proof.get("scope"))
        action = next((a for a in self.actions if a["id"] == proof.get("action_id")), None)
        if (
            set(proof) != {"scope", "action_id", "request_digest", "release_digest"}
            or proof["release_digest"] != self.release_digest
            or action is None
            or (action["kind"], action.get("phase"))
            not in {
                ("managed_session", "session-write"),
                ("session_root_read", "session-root-read"),
            }
            or proof["request_digest"] != action["request_digest"]
            or not action.get("dispatch_grant", {}).get("allowed")
        ):
            raise DefinitionMismatch("Session execution end lost original admitted identity")
        if action["kind"] == "session_root_read":
            from .temporal_parent_session import end_read

            return end_read(self, action, proof)
        stage = self.session_stages[action["stage_key"]]
        if "execution_end_proof" in action:
            return {"action_id": action["id"], "execution_stopped": True}
        if stage.get("write_action") != action["id"]:
            if action["status"] != "completed_no_record":
                raise DefinitionMismatch("Session execution end targets another original attempt")
            # A settled, definitively unwritten attempt still owns its actual
            # end notification. ACK it without stopping a newer writer.
            action["execution_end_proof"] = detached(proof)
            self._emit("session_execution_ended", {"action_id": action["id"]})
            return {"action_id": action["id"], "execution_stopped": True}
        if "execution_end_proof" not in action:
            action["execution_end_proof"] = detached(proof)
            stage["execution_stopped"] = True
            if stage.get("owns_remote_uncertainty"):
                self.remote_uncertain = stage["prior_remote_uncertain"] or any(
                    "write_action" in s
                    and s["status"] == "outcome_unknown"
                    and not s["execution_stopped"]
                    for s in self.session_stages.values()
                )
                stage["owns_remote_uncertainty"] = False
            self._emit("session_execution_ended", {"action_id": action["id"]})
        return {"action_id": action["id"], "execution_stopped": True}

    def _reject_model(self, action, code):
        action.update(status="rejected", decision_error={"code": code})
        self._emit("decision_rejected", {"action_id": action["id"], "code": code})
        self.state, self.error = "failed", {"code": code}
        self._emit("run_failed", self.error)

    def accept_tool(self, action_id, response, *, reconciled=False):
        from .temporal_mcp_forms import adopt as adopt_forms

        if self.manifest.get("mcp_form_protocol") == 1 and adopt_forms(self, action_id, response):
            return
        from .temporal_stream_updates import remember_observation

        remember_observation(self, action_id, response)
        from .temporal_node_capacity import fail_unadmitted, observe

        if observe(self, action_id, response):
            return
        if not response["ok"]:
            action = next(a for a in self.actions if a["id"] == action_id)
            if response.get("dispatched") is False and fail_unadmitted(
                self, action, response.get("code", "activity_failed")
            ):
                return
            self.accept_failure(action_id, response)
            return
        action = next(a for a in self.actions if a["id"] == action_id)
        result = detached(response["result"])
        from .temporal_coding_state import accepts_result

        if not accepts_result(self, action, result):
            self.operation_unknown(action_id, "coding_result_unverified")
            return
        if "delegated_execution" in action:
            action["delegated_execution"]["effect_case"] = "confirmed"
        if (
            getattr(self, "tool_end_evidence_version", 0) == 1
            and "tool_execution_protocol" not in self.manifest
            and not reconciled
        ):
            # A genuine original Activity result proves only its own handler end.
            # Operator/query evidence and another Tool's success never do.
            action.pop("execution_unconfirmed", None)
            self.remote_uncertain = any(
                a.get("execution_unconfirmed", False)
                or a["id"] != action_id
                and a["status"] == "outcome_unknown"
                for a in self.actions
            )
        if action["status"] == "completed":
            self._emit(
                "late_effect_evidence",
                {
                    "action_id": action_id,
                    "matches_committed_result": digest(result) == digest(action["result"]),
                    "result_digest": digest(result),
                },
            )
            return
        self._settle(action, {"effect": "confirmed"})
        action.update(
            status="completed",
            result=result,
            receipt={"source": response.get("source", "tool-handler")},
        )
        self.pending_acks.append(
            {
                **self.envelope(action),
                "result": result,
                "source": response.get("source", "tool-handler"),
            }
        )
        if "tool_execution_protocol" in self.manifest:
            from .temporal_tool_execution_state import refresh

            refresh(self)
        elif not reconciled:
            # A real completed Activity proves its awaited handler returned. A
            # query/operator receipt alone never proves a lost handler stopped.
            self.remote_uncertain = any(
                a["status"] == "outcome_unknown" or a.get("execution_unconfirmed", False)
                for a in self.actions
            )
        self._emit(
            "effect_reconciled" if reconciled else "tool_result_committed",
            {"action_id": action_id, "source": response.get("source", "tool-handler")},
        )
        from .tool_output_policy import publish_tool_result

        public, blocked = publish_tool_result(
            action, self.manifest["tools"][action["tool"]], result
        )
        if self.state not in TERMINAL and self.state != "cancelling":
            if blocked:
                self.state, self.error = "failed", {"code": "guardrail_rejected"}
                self._emit("run_failed", self.error)
                return
            self.state, self.error = "running", None
            if self.request["definition"]["kind"] == "executor":
                return
            message = {
                "role": "tool",
                "tool_call_id": action["call_id"],
                "content": canonical(public),
            }
            if self.step_manifest.get("model_history_protocol") == 2:
                action["native_history_message"] = {
                    "order": len(self.messages),
                    "message": detached(message),
                }
            self.messages.append(message)

    def retry_blocked(self):
        from .temporal_coding_state import retry_stops

        retry_stops(self)
        self.pending_acks.extend(self.deferred_acks)
        self.deferred_acks = []
        # Stop and receipt recovery may proceed after business has closed;
        # dispatching a blocked operation must never reopen a stopping Run.
        if self.manifest["kernel"] == "temporal-3":
            from .temporal_memory_state import request_recovery

            request_recovery(self)
            from .temporal_session_save_state import request_recovery as session_recovery

            session_recovery(self)
        if self.state in TERMINAL or self.state == "cancelling":
            return
        for action in self.actions:
            if action["status"] == "blocked":
                # No handler was dispatched. A fresh attempt after journal
                # reconciliation is safe, with unchanged action/effect identity.
                action["status"] = "ready"
                self.state, self.error = "running", None
                self._emit("blocked_write_rechecked", {"action_id": action["id"]})


COMMAND_REGISTRY_NAME = "ralf.temporal.commands.v1"
COMMAND_REGISTRY_CAPACITY = 4096


class TemporalCommandRegistryState:
    """Scoped identity guard only. It never stores Run state or applied outcomes."""

    def __init__(
        self,
        scope=None,
        *,
        admission_policy=None,
        namespace=None,
        capacity=COMMAND_REGISTRY_CAPACITY,
        admission_protocol=1,
        registry_execution_epoch=None,
    ):
        if type(capacity) is not int or not 1 <= capacity <= COMMAND_REGISTRY_CAPACITY:
            raise ValidationError("Invalid Temporal command registry capacity")
        if type(admission_protocol) is not int or admission_protocol not in (1, 2, 3, 4):
            raise ValidationError("Invalid deployment Registry protocol")
        self.admission_protocol = admission_protocol
        self.deployment = None
        if admission_policy is not None or namespace is not None:
            from .temporal_deployment_admission import DeploymentAdmissionState

            if scope is not None:
                raise ValidationError("Deployment Registry cannot select a single scope")
            if admission_protocol == 4:
                from .temporal_deployment_session_registry import SessionDeploymentAdmissionState

                self.deployment = SessionDeploymentAdmissionState(
                    admission_policy,
                    namespace,
                    capacity=capacity,
                    registry_execution_epoch=registry_execution_epoch,
                )
            elif admission_protocol == 3:
                from .temporal_deployment_coding_registry import CodingDeploymentAdmissionState

                self.deployment = CodingDeploymentAdmissionState(
                    admission_policy, namespace, capacity=capacity
                )
            elif admission_protocol == 2:
                from .temporal_deployment_registry import PublicDeploymentAdmissionState

                self.deployment = PublicDeploymentAdmissionState(
                    admission_policy, namespace, capacity=capacity
                )
            else:
                self.deployment = DeploymentAdmissionState(
                    admission_policy, namespace, capacity=capacity
                )
            if admission_protocol in (3, 4):
                self.deployment.deployment_configuration_version = admission_protocol
            self.scope = None
            return
        self.scope, self.capacity, self.identities = detached(scope), capacity, {}
        self.scoped_cancellations = {}
        self.scoped_drives = {}
        self.scoped_manual_slots = {}
        self.scoped_manual_bindings = {}
        self.scoped_manual_epochs = {}
        self.composition_submissions = {}

    def scoped_drive_command(self, request):
        self._require_scoped_mode()
        if request.get("scope") != self.scope:
            raise AuthorizationDenied("Scoped recovery belongs to another trusted Scope")
        target = request.get("target")
        text(target, "Recovery target")
        if len(target) > 1024:
            raise ValidationError("Recovery target exceeds its allowance")
        identity = {
            "kind": "drive",
            "target": target,
            "payload_digest": digest({"scope": self.scope, "kind": "drive"}),
        }
        saved = self.scoped_drives.get(target)
        for index in range(len(self.identities) + 1):
            candidate = saved or "drive:" + digest(
                [self.scope, target] if index == 0 else [self.scope, target, index]
            )
            previous = self.identities.get(candidate)
            if previous is None or previous == identity:
                return detached(
                    {"version": 1, "scope": self.scope, "target": target, "command_id": candidate}
                )
        raise ValidationError("Original scoped recovery identity unavailable")

    def reserve(self, request):
        if self.deployment is not None:
            return self.deployment.reserve(request)
        if "recovery" in request:
            raise DefinitionMismatch("Scoped manual proof requires its verified Update")
        if request.get("scope") != self.scope:
            raise AuthorizationDenied("Command registry belongs to another trusted scope")
        for key in ("command_id", "kind", "target", "payload_digest"):
            text(request.get(key), f"Command {key}")
        identity = detached({key: request[key] for key in ("kind", "target", "payload_digest")})
        command_id = request["command_id"]
        previous = self.identities.get(command_id)
        if previous is not None and previous != identity:
            raise IdempotencyConflict(
                "Scoped command ID already identifies different content or target"
            )
        if previous is not None and command_id in self.scoped_manual_bindings:
            from .temporal_scoped_manual_recovery import receipt

            return receipt(self, request)
        if previous is None:
            protected = None
            if len(self.identities) >= self.capacity:
                slots = {
                    "cancel": self.scoped_cancellations,
                    "drive": self.scoped_drives,
                }.get(identity["kind"])
                allowed = (
                    slots is not None
                    and identity["payload_digest"]
                    == digest({"scope": self.scope, "kind": identity["kind"]})
                    and identity["target"] not in slots
                    and (
                        identity["kind"] != "drive"
                        or command_id == self.scoped_drive_command(request)["command_id"]
                    )
                    and any(
                        item["kind"] == "submit" and item["target"] == identity["target"]
                        for item in self.identities.values()
                    )
                )
                if not allowed:
                    raise ValidationError("Temporal scoped command registry capacity exhausted")
                protected = slots
            metadata = request.get("coding_composition")
            if metadata is not None:
                from .session_types import sha

                if (
                    type(metadata) is not dict
                    or set(metadata) != {"version", "manifest_digest", "request_digest"}
                    or type(metadata["version"]) is not int
                    or metadata["version"] != 1
                    or identity["kind"] != "submit"
                    or metadata["request_digest"] != identity["payload_digest"]
                ):
                    raise DefinitionMismatch("Invalid original Coding composition submission")
                sha(metadata["manifest_digest"])
                sha(metadata["request_digest"])
                self.composition_submissions[command_id] = {
                    "command_id": command_id,
                    "run_id": identity["target"],
                    "request_digest": metadata["request_digest"],
                    "manifest_digest": metadata["manifest_digest"],
                    "close_requested": False,
                    "execution_epoch": None,
                    "namespace": None,
                }
            self.identities[command_id] = identity
            if protected is not None:
                protected[identity["target"]] = command_id
        return {
            "command_id": command_id,
            "target": identity["target"],
            "record_state": "durably_recorded",
            "apply_state": "not_applied",
        }

    def composition_candidates(self, manifest_digest):
        self._require_scoped_mode()
        from .session_types import sha

        sha(manifest_digest)
        return detached(
            [
                item
                for item in self.composition_submissions.values()
                if item["manifest_digest"] == manifest_digest
            ]
        )

    def close_composition_submissions(self, manifest_digest):
        self._require_scoped_mode()
        from .session_types import sha

        sha(manifest_digest)
        for item in self.composition_submissions.values():
            if item["manifest_digest"] == manifest_digest:
                item["close_requested"] = True
        return {
            "manifest_digest": manifest_digest,
            "close_requested": True,
            "candidates": self.composition_candidates(manifest_digest),
        }

    def composition_admission(self, command_id, run_id, request_digest, manifest_digest):
        self._require_scoped_mode()
        item = self.composition_submissions.get(command_id)
        if (
            item is None
            or item["run_id"] != run_id
            or item["request_digest"] != request_digest
            or item["manifest_digest"] != manifest_digest
        ):
            raise DefinitionMismatch("Original Coding composition submission was not accepted")
        return {**detached(item), "admitted": not item["close_requested"]}

    def bind_composition_submission(
        self, command_id, run_id, request_digest, manifest_digest, execution_epoch, namespace
    ):
        self._require_scoped_mode()
        from .temporal_coding_composition_state import _namespace

        self.composition_admission(command_id, run_id, request_digest, manifest_digest)
        text(execution_epoch, "Original SDK execution epoch")
        if len(execution_epoch) > 1024:
            raise DefinitionMismatch("Original SDK execution epoch exceeds its allowance")
        namespace = _namespace(namespace)
        item = self.composition_submissions[command_id]
        if item["execution_epoch"] is not None and (
            item["execution_epoch"] != execution_epoch or item["namespace"] != namespace
        ):
            raise DefinitionMismatch("Original root SDK execution cannot be replaced")
        if item["execution_epoch"] is None:
            item.update(execution_epoch=execution_epoch, namespace=detached(namespace))
        return self.composition_admission(command_id, run_id, request_digest, manifest_digest)

    def _require_scoped_mode(self):
        if self.deployment is not None:
            raise DefinitionMismatch(
                "Deployment Registry does not accept Coding composition updates"
            )

    def bind_deployment_root(self, request):
        if self.deployment is None:
            raise DefinitionMismatch("Original deployment Registry admission is required")
        return self.deployment.bind_deployment_root(request)

    def deployment_configuration(self, request):
        from .temporal_deployment_admission import _exact

        if self.deployment is None:
            raise DefinitionMismatch("Original deployment Registry is required")
        _exact(request, {"kind", "scope", "admission_policy", "namespace"})
        if request["kind"] != "deployment_configuration":
            raise ValidationError("Invalid deployment configuration query")
        self.deployment._authority(request)
        return detached(
            {
                "version": self.admission_protocol,
                "registry_id": self.deployment.registry_id,
                "policy": self.deployment.policy,
                "namespace": self.deployment.namespace,
            }
        )

    def _public_deployment(self):
        if self.admission_protocol not in (2, 3, 4) or self.deployment is None:
            raise DefinitionMismatch("Original public deployment Registry is required")
        return self.deployment

    def _coding_deployment(self):
        if self.admission_protocol not in (3, 4) or self.deployment is None:
            raise DefinitionMismatch("Original Coding deployment Registry3 is required")
        return self.deployment

    def coding_candidates(self, request):
        return self._coding_deployment().coding_candidates(request)

    def coding_admission(self, request):
        return self._coding_deployment().coding_admission(request)

    def bind_coding_submission(self, request):
        return self._coding_deployment().bind_coding_submission(request)

    def close_coding_submissions(self, request):
        return self._coding_deployment().close_coding_submissions(request)

    def deployment_submission(self, request):
        return self._public_deployment().deployment_submission(request)

    def deployment_control(self, request):
        return self._public_deployment().deployment_control(request)

    def prepare_deployment_control(self, request):
        return self._public_deployment().prepare_deployment_control(request)

    def commit_deployment_control(self, request, verification):
        return self._public_deployment().commit_deployment_control(request, verification)

    def record_deployment_submission(self, request):
        return self._public_deployment().record_deployment_submission(request)

    def prepare_deployment_release(self, request):
        return self._public_deployment().prepare_deployment_release(request)

    def deployment_retirement(self, request):
        return self._public_deployment().deployment_retirement(request)

    def commit_deployment_release(self, request, verification):
        return self._public_deployment().commit_deployment_release(request, verification)

    def deployment_admission(self, request):
        if self.deployment is None:
            raise DefinitionMismatch("Original deployment Registry admission is required")
        return self.deployment.deployment_admission(request)


def temporal_capabilities():
    return {
        "native_agent": True,
        "sequence": True,
        "history_context": True,
        "durable_approvals": True,
        "history_replay": True,
        "scoped_command_identity": True,
        "queryable_effect_reconciliation": True,
        "graph": False,
        "team": False,
        "dag": False,
        "nesting": False,
        "shared_session": False,
        "remote_memory": False,
        "rag": False,
        "custom_harness": False,
        "custom_context_builder": True,
        "async_runtime_catalog": False,
    }
