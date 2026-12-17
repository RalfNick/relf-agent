"""Single-coordinator native Agents, sequences and durable serial static graphs."""

from __future__ import annotations

import asyncio
import copy
import inspect
import time
import uuid
from collections.abc import Callable
from dataclasses import asdict, replace
from typing import TYPE_CHECKING

from jsonschema import Draft202012Validator

from .approval_feedback import MODEL_FEEDBACK, rejection_message
from .context import ContextAssembler
from .decisions import final_output, validate_call_ids, validate_decision
from .errors import (
    AuthorizationDenied,
    CoordinatorBusy,
    DefinitionMismatch,
    NodeInputError,
    ProviderError,
    RalfError,
    ValidationError,
)
from .executors import DispatchEnvelope, EffectObservation, PythonToolExecutor, ToolExecutor
from .harness import DecisionProposal, Harness, ModelRequest, NativeHarness
from .memory import _validate_expires_at, memory_call
from .model_continuation import (
    assistant_message,
    decode_received_response,
    provider_continuation_identity,
    validate_continuation,
)
from .model_evidence import (
    ModelOutputSchemaMismatch,
    settlement_usage,
    snapshot_model_rejection,
    snapshot_model_response,
    validate_model_usage,
    validate_received_response,
)
from .ports import (
    ContextBuilder,
    CoordinatorLease,
    ExecutionStore,
    _complete_sync_none,
    _invoke_sync_none,
    is_sync_callable,
    validate_component_identity,
)
from .runtime_metrics import metrics_option
from .telemetry import invocation_span, tracing_option
from .tools import (
    ThreadExecutionTracker,
    ToolSpec,
    current_thread_group,
    current_thread_tracker,
)
from .types import (
    AgentSpec,
    InvocationContext,
    ModelResponse,
    RunDiagnostics,
    RunHandle,
    RunSnapshot,
    Scope,
    ToolCall,
    canonical,
    digest,
    runtime_profile_identity,
    submission_request,
    trusted_scope,
)
from .workflow import image_recipients, is_parallel_plan
from .workflow_fork import USE_SOURCE_INPUT
from .workflow_runtime import StaticWorkflowRuntime, agent_step, is_graph, workflow_details

TERMINAL = {"succeeded", "failed", "cancelled"}

if TYPE_CHECKING:
    from .recall import MemoryRecallPolicy, RecallPlanner
    from .retrieval import KnowledgeContextPort


class _ModelStreamInterrupted(ProviderError):
    code = "model_stream_interrupted"


class LocalEngine:
    def __init__(
        self,
        store: ExecutionStore,
        *,
        providers,
        tools,
        scope=None,
        session_store=None,
        memory_store=None,
        policy: Callable[[Scope, ToolSpec, dict], None] | None = None,
        coordinator: CoordinatorLease | None = None,
        context_assembler: ContextBuilder | None = None,
        harness: Harness | None = None,
        tool_executor: ToolExecutor | None = None,
        recall_policy: MemoryRecallPolicy | None = None,
        knowledge: KnowledgeContextPort | None = None,
        recall_planner: RecallPlanner | None = None,
        runtime_profile: dict | None = None,
        workflow_compiler=None,
        workflow_interpreter=None,
        workflow_transforms=None,
        workflow_scheduler=None,
        team_strategies=None,
        planners=None,
        plan_verifiers=None,
        parent_completion_policies=None,
        binding_catalog=None,
        verifier=None,
        limits=None,
        conversation_resource=None,
        stage_policy=None,
        model_continuation=False,
        model_history=None,
        user_input_policies=None,
        execution_policy=None,
        admission_policy=None,
        stream_updates=None,
        interrupt_model_streams=False,
        workflow_executors=None,
        telemetry=None,
        metrics=None,
    ):
        # Python 3.12's Protocol isinstance check ignores proxy __getattr__.
        # Validate the declared public operations so delegating adapters work too.
        if any(
            not is_sync_callable(getattr(store, name, None))
            for name in vars(ExecutionStore)
            if not name.startswith("_")
        ):
            raise ValidationError("Store must implement the version 1 ExecutionStore port")
        self.scope = trusted_scope(scope)
        self._validate_policy(policy)
        from .stream_updates import policy_identity

        policy_identity(stream_updates)
        self.stream_updates = stream_updates
        if type(interrupt_model_streams) is not bool:
            raise ValidationError("interrupt_model_streams must be boolean")
        self.interrupt_model_streams = interrupt_model_streams
        self._telemetry = tracing_option(telemetry)
        self._metrics = metrics_option(metrics)
        from .governance import LocalExecutionPolicy
        from .local_deadlines import registration as deadline_registration

        if execution_policy is not None and type(execution_policy) is not LocalExecutionPolicy:
            raise ValidationError("Local execution requires LocalExecutionPolicy")
        self.execution_policy = self._execution_policy_pin = execution_policy
        self._execution_policy_identity = (
            None if execution_policy is None else copy.deepcopy(execution_policy.identity)
        )
        self._deadline_store_pin = deadline_registration(store)
        if execution_policy is not None and self._deadline_store_pin is None:
            raise ValidationError(
                "Local execution policy requires the optional deadline Store port"
            )
        self._deadline_tasks, self._deadline_failures = {}, {}
        from .governance import DeploymentAdmissionPolicy
        from .local_admission import registration as admission_registration

        if admission_policy is not None and type(admission_policy) is not DeploymentAdmissionPolicy:
            raise ValidationError("Local admission requires DeploymentAdmissionPolicy")
        self.admission_policy = self._admission_policy_pin = admission_policy
        self._admission_policy_identity = (
            None if admission_policy is None else copy.deepcopy(admission_policy.identity)
        )
        self._admission_store_pin = admission_registration(store)
        if admission_policy is not None and self._admission_store_pin is None:
            raise ValidationError("Local admission requires the optional admission Store port")
        self._admission_failures = {}

        if type(model_continuation) is not bool:
            raise ValidationError("model_continuation must be boolean")
        self.model_continuation = model_continuation
        if model_history is not None and not model_continuation:
            raise ValidationError("Model history requires explicit model continuation")
        from .model_history import model_history_registration

        self.model_history = self._model_history_pin = model_history
        self._model_history_registration = (
            model_history_registration(model_history) if model_history is not None else None
        )
        from .task_controls import _binding

        self._model_history_bindings = (
            {
                name: _binding(getattr(model_history, name))
                for name in self._model_history_registration["implementation"]
            }
            if model_history is not None
            else {}
        )
        self.store = store
        from .local_delegated_coding import store_registration

        self._delegated_store_registration = store_registration(store)
        from .user_input import UserInputPolicy

        if user_input_policies is not None and (
            type(user_input_policies) is not dict
            or any(
                not isinstance(name, str) or not name.strip() or type(value) is not UserInputPolicy
                for name, value in user_input_policies.items()
            )
        ):
            raise ValidationError("User input policies require named original policies")
        self.user_input_policies = dict(user_input_policies or {})
        self._user_input_policy_pins = {
            name: policy.identity for name, policy in self.user_input_policies.items()
        }
        self.conversation_resource = conversation_resource
        self.providers = dict(providers)
        self.tools = tools
        from .local_workflow_nodes import configure as configure_nodes

        configure_nodes(self, workflow_executors)
        self.harness = NativeHarness() if harness is None else harness
        self.verifier = verifier
        self.limits = limits
        self.stage_policy = stage_policy
        if limits is not None:
            self._component_identity(limits, ("propose",), True, "Agent limits")
        if verifier is not None:
            self._component_identity(verifier, ("verify",), True, "Completion verifier")
        self.tool_executor = PythonToolExecutor(tools) if tool_executor is None else tool_executor
        self._component_identity(self.harness, ("prepare", "propose"), True, "Harness")
        self._component_identity(self.tool_executor, ("execute", "reconcile"), False, "Executor")
        if recall_policy is not None:
            from .recall import MemoryRecallPolicy

            if not isinstance(recall_policy, MemoryRecallPolicy):
                raise ValidationError("recall_policy must be a MemoryRecallPolicy")
        if knowledge is not None:
            from .recall import _integer

            _integer(getattr(knowledge, "limit", None), "Knowledge reference limit", 1)
            _integer(getattr(knowledge, "max_chars", None), "Knowledge character limit", 2)
        if recall_policy is not None and recall_planner is not None:
            raise ValidationError("Configure a recall policy or planner, not both")
        if recall_planner is not None:
            self._component_identity(recall_planner, ("plan",), True, "Recall planner")
        self.recall_policy = recall_policy
        self.recall_planner = recall_planner
        self.runtime_profile = (
            None if runtime_profile is None else runtime_profile_identity(runtime_profile)
        )
        self.knowledge = knowledge
        if recall_policy is not None:
            self._component_identity(recall_policy, (), True, "Recall policy")
        if knowledge is not None:
            self._component_identity(knowledge, ("references", "validate"), False, "Knowledge")
        self._workflow = StaticWorkflowRuntime(
            self, workflow_compiler, workflow_interpreter, workflow_transforms
        )
        from .workflow_scheduler import StaticWorkflowScheduler

        self.workflow_scheduler = (
            StaticWorkflowScheduler() if workflow_scheduler is None else workflow_scheduler
        )
        self._component_identity(self.workflow_scheduler, ("select",), True, "Workflow scheduler")
        from .orchestration import OrchestrationRuntime

        if parent_completion_policies is not None and not isinstance(
            parent_completion_policies, dict
        ):
            raise ValidationError("Parent completion policies require a named mapping")
        self.parent_completion_policies = (
            {} if parent_completion_policies is None else dict(parent_completion_policies)
        )
        if parent_completion_policies is not None:
            from .parent_completion_protocol import validate_policy

            for name, completion_policy in self.parent_completion_policies.items():
                if not isinstance(name, str) or not name.strip():
                    raise ValidationError("Parent completion policies require named registrations")
                validate_policy(completion_policy)

        self._orchestration = OrchestrationRuntime(
            self, team_strategies=team_strategies, planners=planners, plan_verifiers=plan_verifiers
        )
        from .binding_catalog import BindingCatalog
        from .binding_runtime import AgentBindingResolver

        if binding_catalog is not None and (
            not isinstance(binding_catalog, BindingCatalog) or binding_catalog.scope != self.scope
        ):
            raise ValidationError("BindingCatalog must match the trusted Engine Scope")
        self.binding_catalog = binding_catalog
        self._bindings = AgentBindingResolver(self)
        # Live method bindings supplement the provider's declared version
        # identity without changing durable release bytes. Only currently
        # configured providers are retained, not objects from historical Runs.
        # Declared versions still identify implementations across rebuilds.
        self._provider_method_pins = []
        self.policy = policy
        self.owner = uuid.uuid4().hex
        self._active = set()
        self._inflight = {}
        self._model_streams = {}
        self._parallel_tasks = {}
        self._quiescing_runs = set()
        self._locks = {}
        self._drive_users = {}
        self._threads = ThreadExecutionTracker()
        self._lifecycle = "open"
        self._coding_cleanup_token = None
        self._coding_cleanup_finished = False
        if coordinator is None:
            factory = getattr(store, "create_coordinator", None)
            if factory is None:
                raise ValidationError(
                    "Custom execution stores require an explicit coordinator lease"
                )
            coordinator = factory()
        acquire = getattr(coordinator, "acquire", None)
        if not is_sync_callable(acquire) or not is_sync_callable(
            getattr(coordinator, "release", None)
        ):
            raise ValidationError("Coordinator must implement synchronous acquire and release")
        self.coordinator = coordinator
        # A failed acquire may be a reused lease's existing owner. Its adapter
        # owns partial-failure cleanup; this constructor must never release it.
        acquired = acquire()
        try:
            _complete_sync_none(acquired, "Coordinator.acquire")
            self._default_memory = None
            if session_store is None or memory_store is None:
                factory = getattr(store, "create_memory", None)
                if factory is None:
                    raise ValidationError(
                        "Custom stores require explicit session_store and memory_store"
                    )
                self._default_memory = factory()
            self.sessions = self._default_memory if session_store is None else session_store
            self.memory = self._default_memory if memory_store is None else memory_store
            from .binding_data import FactsView, KnowledgeView
            from .binding_sessions import SessionView

            if isinstance(self.sessions, SessionView):
                raise ValidationError(
                    "Host Session defaults require an original backend, not a view"
                )
            if conversation_resource is not None:
                from .session_conversations import select_conversation

                select_conversation(self)
            if isinstance(self.memory, FactsView) or isinstance(self.knowledge, KnowledgeView):
                raise ValidationError(
                    "Host data defaults require original components, not scoped views"
                )
            for backend, methods in (
                (self.sessions, ("read", "append")),
                (self.memory, ("facts",)),
            ):
                if (
                    not isinstance(getattr(backend, "backend_id", None), str)
                    or not backend.backend_id
                ):
                    raise ValidationError("Memory backends require a non-empty stable backend_id")
                if any(not callable(getattr(backend, name, None)) for name in methods):
                    raise ValidationError("Memory backend does not implement its configured port")
            self.context = ContextAssembler() if context_assembler is None else context_assembler
            validate_component_identity(
                self.context, ("assemble",), synchronous=True, label="Context"
            )
            self._bindings._pin_artifact_ports(self.context)
            from .local_admission import initialize, refresh

            initialize(self)
            refresh(self)

        except BaseException:
            _invoke_sync_none(self.coordinator.release, "Coordinator.release")
            raise

    def __enter__(self):
        self._ensure_open()
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        if self._lifecycle == "closed":
            return
        if self._coding_cleanup_token is not None and not self._coding_cleanup_finished:
            raise ValidationError("Owned Coding cleanup must finish before closing its Engine")
        if self._lifecycle != "store_closed":
            from .local_delegated_coding import delegated_pending

            if self._delegated_store_registration is not None and delegated_pending(self):
                raise ValidationError(
                    "Stop pending delegated native work before closing its coordinator"
                )
            from .delegated_coding import registered_coding_tool

            for name in getattr(self.tools, "_tools", {}):
                handler = registered_coding_tool(self.tools.get(name))
                if handler is not None and handler.runner.active_operations:
                    raise ValidationError(
                        "Finish active delegated resource ownership before closing"
                    )
        if self._lifecycle == "closing":
            raise ValidationError("Engine is already closing")
        if (
            self._drive_users
            or any(not task.done() for task in self._inflight.values())
            or any(not task.done() for tasks in self._parallel_tasks.values() for task in tasks)
            or self._threads.has_active
        ):
            raise ValidationError(
                "Finish active drive tasks and synchronous calls before closing the coordinator"
            )
        if self._lifecycle != "store_closed":
            if self._lifecycle == "open":
                for run_id in tuple(self._quiescing_runs):
                    self._mark_workflow_quiescent(run_id)
            if self._lifecycle == "open":
                from .local_admission import refresh

                refresh(self)
            self._lifecycle = "closing"
            from .local_deadlines import close_watches

            close_watches(self)
            try:
                _invoke_sync_none(self.store.close, "ExecutionStore.close")
            except BaseException:
                self._lifecycle = "close_failed"
                raise
            self._lifecycle = "store_closed"
        # A failed close keeps ownership and permits only a close retry. Once
        # storage is closed, a failed lease release must not reopen the Engine.
        _invoke_sync_none(self.coordinator.release, "Coordinator.release")
        self._lifecycle = "closed"

    async def wait_for_threads(self):
        """Wait for owned synchronous calls; this does not cancel drive tasks."""
        await self._threads.drain()
        for run_id in tuple(self._quiescing_runs):
            self._mark_workflow_quiescent(run_id)
        from .local_admission import refresh

        refresh(self)

    def _begin_coding_cleanup(self):
        if self._lifecycle != "open":
            raise ValidationError("Engine is not open for Coding cleanup")
        if self._coding_cleanup_token is None:
            self._coding_cleanup_token = object()
        return self._coding_cleanup_token

    def _finish_coding_cleanup(self, token):
        if token is None or token is not self._coding_cleanup_token:
            raise ValidationError("Original Coding cleanup ownership changed")
        self._coding_cleanup_finished = True

    async def preclose_delegated(self, *, _cleanup_token=None):
        """Fence original pending work while its Store and coordinator remain open."""
        if _cleanup_token is None:
            self._ensure_open()
        elif self._lifecycle != "open" or _cleanup_token is not self._coding_cleanup_token:
            raise ValidationError("Original Coding cleanup ownership changed")
        from .local_delegated_coding import delegated_pending, stop_work

        if self._delegated_store_registration is not None:
            for run_id in delegated_pending(self):
                self._check_release(self._authorized(run_id, _cleanup_token=_cleanup_token))
                if not await stop_work(self, run_id):
                    raise ValidationError("Original delegated Coding stop remains incomplete")
            if delegated_pending(self):
                raise ValidationError("Original delegated Coding stop remains incomplete")
        from .delegated_coding import registered_coding_tool

        for name in getattr(self.tools, "_tools", {}):
            handler = registered_coding_tool(self.tools.get(name))
            if handler is not None and handler.runner.active_operations:
                raise ValidationError("Original Coding worker remains active during cleanup")
        if (
            self._drive_users
            or any(not task.done() for task in self._inflight.values())
            or any(not task.done() for tasks in self._parallel_tasks.values() for task in tasks)
            or self._threads.has_active
        ):
            raise ValidationError("Finish active drive tasks before delegated cleanup")

    def _mark_workflow_quiescent(self, run_id, *, supervisor=False):
        if (
            self._threads.has_active_for(run_id)
            or any(not t.done() for t in self._parallel_tasks.get(run_id, ()))
            or (not supervisor and self._operation_active(run_id))
        ):
            return
        from .local_delegated_coding import _original_run, delegated_stop_settled

        if not delegated_stop_settled(_original_run(self, run_id)):
            return
        with self.store.transaction():
            run = _original_run(self, run_id)
            if is_parallel_plan(run.get("plan")) and run["workflow"].get("quiescent") is False:
                run["workflow"]["quiescent"] = True
                self._commit(run, "workflow_quiesced")
        self._quiescing_runs.discard(run_id)

    def _ensure_open(self):
        if self._lifecycle != "open" or self._coding_cleanup_token is not None:
            raise ValidationError("Engine is not open; only close may be retried")

    def _operation_active(self, run_id):
        task = self._inflight.get(run_id)
        return (
            (task is not None and not task.done())
            or any(not t.done() for t in self._parallel_tasks.get(run_id, ()))
            or self._threads.has_active_for(run_id)
        )

    def _authorized(self, run_id, *, _cleanup_token=None):
        if not (
            _cleanup_token is not None
            and _cleanup_token is self._coding_cleanup_token
            and self._lifecycle == "open"
        ):
            self._ensure_open()
        run = self.store.run(run_id)
        if run["scope"] != asdict(self.scope):
            raise AuthorizationDenied("Run belongs to another workspace or principal")
        return run

    @staticmethod
    def _validate_policy(policy):
        # Inspect async callable instances as well as ordinary async functions.
        method = getattr(policy, "__call__", None)  # noqa: B004
        if policy is not None and (
            not callable(policy)
            or any(
                inspect.iscoroutinefunction(candidate)
                or inspect.isasyncgenfunction(candidate)
                or inspect.isgeneratorfunction(candidate)
                for candidate in (policy, method)
            )
        ):
            raise ValidationError("Authorization policy must execute synchronously")

    def status(self, run_id):
        return RunSnapshot.from_record(self._authorized(run_id))

    def task_session_open(self, definition, session_id, *, command_id):
        from .task_sessions import local_authority

        return local_authority(self).open(definition, session_id, command_id=command_id)

    def task_session_submit(self, ref, input, *, command_id, budget):
        from .task_sessions import local_authority

        return local_authority(self).submit(ref, input, command_id=command_id, budget=budget)

    def task_session_turn(self, run_id):
        from .task_sessions import turn_projection

        run = self._authorized(run_id)
        turn = run.get("session_turn")
        return (
            None
            if turn is None
            else turn_projection(turn["session"], turn["turn_seq"], run["input"])
        )

    def _task_command_receipt(self, kind, command_id, request):
        self._ensure_open()
        read = getattr(self.store, "command_receipt", None)
        if read is None:
            return None
        if not is_sync_callable(read):
            raise ValidationError("Local command receipt lookup must finish synchronously")
        return read(self.scope, command_id, kind, request)

    def task_submission_receipt(self, definition, input, *, command_id, budget):
        return self._task_command_receipt(
            "submit", command_id, submission_request(definition, input, budget=budget)
        )

    def _task_submission_evidence_ports(self):
        self._ensure_open()
        authority = getattr(self.store, "command_receipt_authority", None)
        read = getattr(self.store, "command_receipt_by_digest", None)
        if authority is None or read is None:
            return None, None
        if not is_sync_callable(authority) or not is_sync_callable(read):
            raise ValidationError("Local submission evidence must finish synchronously")
        return authority, read

    def task_submission_binding(self, definition, input, *, budget):
        authority, _ = self._task_submission_evidence_ports()
        if authority is None:
            return None
        request = submission_request(definition, input, budget=budget)
        return {
            "authority": authority(self.scope),
            "fingerprint": digest({"kind": "submit", "payload": request}),
        }

    def task_submission_receipt_by_binding(self, command_id, binding):
        from .submission_evidence import submission_binding

        binding = submission_binding(binding)
        authority, read = self._task_submission_evidence_ports()
        if authority is None or authority(self.scope) != binding["authority"]:
            return None
        return read(self.scope, command_id, binding["fingerprint"])

    def task_session_open_receipt(self, definition, session_id, *, command_id):
        request = submission_request(definition, None)["definition"]
        return self._task_command_receipt(
            "session_open", command_id, {"definition": request, "session_id": session_id}
        )

    def task_session_submit_receipt(self, ref, input, *, command_id, budget):
        from .vision import turn_input_fields

        payload = {"session_ref": ref.to_dict(), **turn_input_fields(input), "budget": budget}
        return self._task_command_receipt("session_submit", command_id, payload)

    def task_messages(self, run_id, *, limit, max_bytes):
        from .local_user_input import validate_journal
        from .task_message_history import NO_RESULT, original_message, project

        run = self._authorized(run_id)
        wire = original_message(run["input"])
        if wire is None:
            return []
        validate_journal(self, run)
        records = sorted(
            run.get("input_requests", {}).values(),
            key=lambda record: record["request"]["ordinal"],
        )
        return project(
            run_id,
            wire,
            records,
            limit=limit,
            max_bytes=max_bytes,
            result=run["result"] if run["state"] == "succeeded" else NO_RESULT,
        )

    def page_root_runs(self, query):
        from .run_listing import RootRunListingUnsupported

        self._ensure_open()
        reader = getattr(self.store, "page_root_runs", None)
        if reader is None:
            raise RootRunListingUnsupported("Original store has no scoped Run listing")
        if not is_sync_callable(reader):
            raise ValidationError("Local Run listing must finish synchronously")
        return reader(self.scope, query)

    def timing(self, run_id):
        from .run_timing import TIMING_KEY, timing_view

        run = self._authorized(run_id)
        return timing_view(run_id, run["state"], run.get(TIMING_KEY))

    def root_capacity(self):
        from .local_admission import _holders, policy_identity
        from .run_timing import capacity_view

        self._ensure_open()
        policy = policy_identity(self)
        return None if policy is None else capacity_view(len(_holders(self)), policy)

    @staticmethod
    def _component_identity(component, methods, synchronous, label):
        return validate_component_identity(component, methods, synchronous=synchronous, label=label)

    @staticmethod
    def _component_result(value, expected, label):
        if not isinstance(value, expected):
            if inspect.iscoroutine(value) or inspect.isgenerator(value):
                value.close()
            raise ValidationError(f"{label} returned an unsupported value")
        return value

    def events(self, run_id, *, after=0, limit=1000):
        self._authorized(run_id)
        return self.store.events(run_id, after, limit)

    def diagnostics(self, run_id):
        with self.store.transaction():
            run = self._authorized(run_id)
            workflow = workflow_details(run, self.store)
            if run["state"] in {"failed", "cancelled"}:
                from .local_admission import run_tree, tree_quiescent

                members = run_tree(self, run_id)
                workflow = {
                    **(workflow or {}),
                    "quiescent": (
                        tree_quiescent(self, members)
                        and not any(self.store.budget(key)["held"] for key in members)
                    ),
                }
            if "local_deadlines" in run:
                workflow = {
                    **(workflow or {}),
                    "local_deadlines": {
                        **copy.deepcopy(run["local_deadlines"]),
                        "host_failure": self._deadline_failures.get(run_id),
                    },
                }
            if self._admission_policy_identity is not None:
                from .local_admission import diagnostic

                workflow = {**(workflow or {}), "local_admission": diagnostic(self, run)}
            return RunDiagnostics(
                RunSnapshot.from_record(run),
                run["manifest"],
                run["release_digest"],
                self.store.budget(run_id),
                workflow,
            )

    def workflow_progress(self, run_id, *, release_digest=None):
        """Read current graph metadata from the original transaction."""
        from .workflow_progress import workflow_progress

        with self.store.transaction():
            run = self._authorized(run_id)
            if release_digest is not None and run["release_digest"] != release_digest:
                raise DefinitionMismatch("RunRef differs from the original Local release")
            flow = (
                {**run["workflow"], "plan": run["plan"]}
                if is_graph(run)
                else run.get("orchestration", {})
            )

            def read_child(call):
                child = self._authorized(call["run_id"])
                if child.get("parent_id") != run_id or child.get("call_id") != call["id"]:
                    raise DefinitionMismatch("Graph node lacks its original child ownership")
                return {
                    "run_id": child["id"],
                    "state": child["state"],
                    "pending": RunSnapshot.from_record(child).pending
                    if child["state"] == "running"
                    else (),
                }

            return workflow_progress(
                run_id, run["state"], run["revision"], flow or {}, read_child=read_child
            )

    def plan_revision(self, run_id, revision=None, *, release_digest=None):
        """Observe a retained, adopted DAG revision from the original Run."""
        from .workflow_plan_revision import local_revision, validate_revision

        validate_revision(revision)
        with self.store.transaction():
            run = self._authorized(run_id)
            if release_digest is not None and run["release_digest"] != release_digest:
                raise DefinitionMismatch("RunRef differs from the original Local release")
            return local_revision(run, revision)

    def plan_checkpoint(self, run_id, revision=None, *, release_digest=None):
        """Read original DAG state and result identities for one revision."""
        from .workflow_checkpoint import inspect_checkpoint
        from .workflow_plan_revision import validate_revision

        validate_revision(revision)
        with self.store.transaction():
            run = self._authorized(run_id)
            if release_digest is not None and run["release_digest"] != release_digest:
                raise DefinitionMismatch("RunRef differs from the original Local release")
            return inspect_checkpoint(
                run_id,
                run["state"],
                run["revision"],
                run.get("orchestration", {}),
                run.get("plan_checkpoints", {}),
                revision,
            )

    def node_checkpoint(self, run_id, node_id, *, plan_revision=None, release_digest=None):
        """Observe the retained commit that adopted the requested graph node."""
        from .workflow_node_checkpoint import read_local_node_checkpoint, validate_location

        validate_location(node_id, plan_revision)
        with self.store.transaction():
            run = self._authorized(run_id)
            if release_digest is not None and run["release_digest"] != release_digest:
                raise DefinitionMismatch("RunRef differs from the original Local release")
            return read_local_node_checkpoint(run_id, run, node_id, plan_revision)

    def parent_run_id(self, run_id):
        """Read the durable managed-call owner without resolving a new release."""
        with self.store.transaction():
            run = self._authorized(run_id)
            parent_id = run.get("parent_id")
            if parent_id is None:
                return None
            parent = self._authorized(parent_id)
            if not any(
                call["run_id"] == run_id and call["id"] == run.get("call_id")
                for call in parent.get("orchestration", {}).get("children", [])
            ):
                raise DefinitionMismatch("Managed child has no original parent ownership")
            return parent_id

    def parent_completion(self, run_id):
        """Inspect original parent verification metadata without driving the Run."""
        from .parent_completion_inspection import inspect_parent_completion

        run = self._authorized(run_id)
        return inspect_parent_completion(
            run_id, run["revision"], run["definition"], run.get("parent_completion_stages", {})
        )

    def memory_stages(self, run_id):
        """Scope-authorized immutable copy of auxiliary memory evidence, no I/O."""
        run = self._authorized(run_id)
        from .composite_context import query
        from .managed_memory_stage import validate_journal

        return query(self, run, "memory_stages", validate_journal)

    def context_stages(self, run_id):
        """Scope-authorized context preparation receipts, without model I/O."""
        from .context_preparation import validate_journal

        run = self._authorized(run_id)
        from .composite_context import query

        return query(self, run, "context_preparations", validate_journal)

    def context_artifacts(self, run_id):
        """Query original artifact evidence without touching live data storage."""
        from .context_artifacts import validate_journal

        run = self._authorized(run_id)
        from .composite_context import query

        return query(self, run, "context_artifacts", validate_journal)

    def patch_plan(self, run_id, proposal, *, expected_plan_revision, command_id):
        self._ensure_open()
        return self._orchestration._dag.patch(run_id, proposal, expected_plan_revision, command_id)

    @property
    def binding_capabilities(self):
        from .binding_runtime import binding_capabilities

        capabilities = binding_capabilities()
        available = is_sync_callable(getattr(self.store, "session_resource_owner", None))
        capabilities["session_resource_admission"] = available
        if not available:
            capabilities["supported_binding_roles"].remove("session")
            capabilities["session_modes"] = ["inherit", "disabled"]
            capabilities["resource_selector_roles"].pop("session")
        return capabilities

    def _components(self, run, index=None):
        return self._bindings.components(run, index)

    def _agent_step(self, run, index=None):
        return self._bindings.effective_step(run, index)

    @staticmethod
    def _current_task(run):
        from .local_session_model_history import current_native_task

        task = current_native_task(run)
        if task is not None:
            return task
        return run["messages"][1]["content"]

    @staticmethod
    def _step_manifest(run, index=None):
        from .binding_manifests import step_manifest

        return step_manifest(run["manifest"], run["node"] if index is None else index)

    def _manifest(self, steps, *, components=None):
        history_registration = self._history_registration(components)
        sessions = self.sessions if components is None else components.sessions
        memory = self.memory if components is None else components.memory
        context = self.context if components is None else components.context
        harness = self.harness if components is None else components.harness
        knowledge = self.knowledge if components is None else components.knowledge
        verifier = self.verifier if components is None else components.verifier
        names = sorted({name for step in steps for name in step["tools"]})
        from .workflow_executors import is_alias

        if any(is_alias(name) for name in names):
            raise DefinitionMismatch("Workflow node executors cannot be used as Agent tools")
        providers = {}
        continuations = {}
        for step in steps:
            provider = (
                self.providers.get(step["provider"]) if components is None else components.provider
            )
            if provider is None:
                raise DefinitionMismatch(f"Model provider not configured: {step['provider']}")
            provider_identity = validate_component_identity(
                provider, ("complete",), label="ModelProvider"
            )
            self._check_provider_method(provider)
            providers[step["provider"]] = provider_identity
            continuation = provider_continuation_identity(provider)
            if continuation is not None and not self.model_continuation:
                raise ValidationError("This Provider requires explicit model continuation")
            continuations[step["provider"]] = continuation
            if step["output_schema"] is not None:
                Draft202012Validator.check_schema(step["output_schema"])
        manifest = {
            "kernel": "local-7"
            if history_registration is not None
            and history_registration["identity"].get("scope") == "session"
            else "local-6"
            if history_registration is not None
            else "local-5"
            if self.model_continuation
            else "local-4",
            "tools": self.tools.manifests(names),
            "providers": providers,
            "session_backend": sessions.backend_id if sessions is not None else None,
            "memory_backend": memory.backend_id if memory is not None else None,
            "context_builder": validate_component_identity(
                context, ("assemble",), synchronous=True, label="Context"
            ),
            "harness": self._component_identity(harness, ("prepare", "propose"), True, "Harness"),
            "tool_executor": self._component_identity(
                self.tool_executor, ("execute", "reconcile"), False, "Executor"
            ),
        }
        from .specialist_approval import validate_specialist_review

        for step in steps:
            validate_specialist_review(
                step["name"], step["tools"], providers[step["provider"]], manifest["tools"]
            )
        if self.stream_updates is not None:
            from .stream_updates import policy_identity

            manifest["stream_updates"] = policy_identity(self.stream_updates)
        if self.model_continuation:
            manifest["model_continuation_protocol"] = 1
            manifest["provider_continuations"] = continuations
        if history_registration is not None:
            manifest["model_history_protocol"] = (
                2 if history_registration["identity"].get("scope") == "session" else 1
            )
            manifest["model_history"] = history_registration
            if manifest["model_history_protocol"] == 2 and sessions is None:
                raise ValidationError("Session model history requires a Session source")
            if manifest["model_history_protocol"] == 2:
                from .local_session_model_history import native_source_identity

                manifest["native_session_source"] = native_source_identity(self, sessions)
        if self.recall_policy is not None:
            manifest["memory_recall"] = self._component_identity(
                self.recall_policy, (), True, "Recall policy"
            )
        if knowledge is not None:
            manifest["knowledge"] = self._component_identity(
                knowledge, ("references", "validate"), False, "Knowledge"
            )
        if self.recall_planner is not None:
            manifest["recall_planner"] = self._component_identity(
                self.recall_planner, ("plan",), True, "Recall planner"
            )
        if verifier is not None:
            manifest["completion_verifier"] = self._component_identity(
                verifier, ("verify",), True, "Completion verifier"
            )
        stage = self.stage_policy if components is None else components.stage_policy
        if stage is not None:
            from .managed_memory import stage_identity

            manifest["managed_memory"] = stage_identity(stage, self.scope, engine=self)
        from .agent_limits import limit_manifest

        caps = limit_manifest(self, steps, None if components is None else components.limits)
        if caps is not None:
            manifest["agent_limits"] = caps
        if self.runtime_profile is not None:
            manifest["runtime_profile"] = runtime_profile_identity(self.runtime_profile)
        from .managed_context import context_stage_manifest

        context_stage = context_stage_manifest(self, context)
        if context_stage is not None:
            manifest["managed_context"] = context_stage
        from .local_user_input import manifest_tools

        input_tools = manifest_tools(self, names)
        if input_tools:
            manifest.update(kernel="local-9", user_input_protocol=1, user_input_tools=input_tools)
        from .local_delegated_coding import manifest_tools

        coding = manifest_tools(self, names)
        if coding:
            manifest.update(
                kernel="local-10", delegated_execution_protocol=1, delegated_coding_tools=coding
            )
        from .local_deadlines import publish

        return publish(self, manifest)

    def _history_registration(self, components=None):
        from .model_history import model_history_registration

        if components is not None:
            policy = components.model_history
            return None if policy is None else model_history_registration(policy)
        if self.model_history is not self._model_history_pin:
            raise DefinitionMismatch("The executing model history policy changed")
        if self.model_history is None:
            return None
        from .task_controls import _binding

        registration = model_history_registration(self.model_history)
        if (
            registration != self._model_history_registration
            or not self.model_continuation
            or any(
                _binding(getattr(self.model_history, name)) != binding
                for name, binding in self._model_history_bindings.items()
            )
        ):
            raise DefinitionMismatch("The model history policy differs from its fixed identity")
        return registration

    def _validate_model_history(self, history, messages, *, components=None, frame=None):
        from .model_history import validate_model_history

        registration = self._history_registration(components)
        if registration is None:
            return
        policy = self.model_history if components is None else components.model_history
        if registration["identity"].get("scope") == "session" and frame is not None:
            from .session_model_history import validate_model_history_frame

            validate_model_history_frame(
                frame,
                messages,
                allow_tool_result_projection=registration["identity"].get(
                    "allow_tool_result_projection", False
                ),
            )
            self._component_result(
                policy.validate_frame(copy.deepcopy(frame), copy.deepcopy(messages)),
                type(None),
                "ModelHistoryPolicy.validate_frame",
            )
            self._history_registration(components)
            return
        validate_model_history(
            history,
            messages,
            allow_tool_result_projection=registration["identity"].get(
                "allow_tool_result_projection", False
            ),
        )
        self._component_result(
            policy.validate(copy.deepcopy(history), copy.deepcopy(messages)),
            type(None),
            "ModelHistoryPolicy.validate",
        )
        self._history_registration(components)

    def _assemble_context(
        self, history, references, max_chars, *, context=None, components=None, frame=None
    ):
        context = self.context if context is None else context
        registration = self._history_registration(components)
        policy = self.model_history if components is None else components.model_history
        try:
            if registration is None:
                value = context.assemble(history, references, max_chars)
            else:
                from .data_context import ManagedDataContext
                from .model_history import validate_reference_evidence
                from .session_model_history import validate_native_reference_evidence

                validate_reference_evidence(references)
                validate_native_reference_evidence(references)
                projected, refs = copy.deepcopy(history), copy.deepcopy(references)
                artifacts, coverage = [], []
                if isinstance(context, ManagedDataContext):
                    if registration["identity"].get("allow_tool_result_projection", False):
                        projected, artifacts = context.project_history(projected)
                    refs, coverage = context.project_references(refs)
                if registration["identity"].get("scope") == "session" and frame is not None:
                    projected_frame = {**copy.deepcopy(frame), "history": projected}
                    value = policy.assemble_frame(projected_frame, refs, max_chars, context=context)
                else:
                    value = policy.assemble(projected, refs, max_chars, context=context)
            value = self._component_result(value, (tuple, list), "Context assembly")
            if len(value) != 2:
                raise ValidationError("Context assembler must return a messages/manifest pair")
            messages, manifest = value
            if registration is not None:
                self._validate_model_history(history, messages, components=components, frame=frame)
                manifest = {
                    **manifest,
                    "model_history": copy.deepcopy(registration),
                    "model_history_protocol": (
                        2 if registration["identity"].get("scope") == "session" else 1
                    ),
                }
                if isinstance(context, ManagedDataContext):
                    manifest.update(artifact_projection=artifacts, reference_compression=coverage)
        except RalfError:
            raise
        except Exception as exc:
            raise ValidationError("Context assembler failed to build a valid snapshot") from exc
        if not isinstance(messages, list) or not isinstance(manifest, dict):
            raise ValidationError("Context assembler must return messages and a JSON manifest")
        size = len(canonical(messages))
        if size > max_chars:
            raise ValidationError("Context assembler exceeded the configured character limit")
        manifest = {**manifest, "digest": digest(messages), "chars": size}
        canonical(manifest)
        return messages, manifest

    def submit(
        self,
        spec,
        input,
        *,
        command_id,
        budget=32,
        session_id=None,
        deadline_at=None,
        _parent_call=None,
        _expected_release_digest=None,
    ):
        self._ensure_open()
        payload = submission_request(spec, input, budget=budget, session_id=session_id)
        if deadline_at is not None:
            from .local_deadlines import epoch

            payload["deadline_at"] = epoch(deadline_at)
        definition = payload["definition"]
        if definition["kind"] in {"bound_agent", "bound_definition"}:
            from .binding_runtime import unwrap_definition

            definition = unwrap_definition(definition)
        if _expected_release_digest is not None:
            if (
                definition["kind"] != "dynamic"
                or session_id is not None
                or _parent_call is not None
            ):
                raise ValidationError("Release-pinned submission requires a stateless root DAG")
            payload["expected_release_digest"] = _expected_release_digest
        return self._submit_payload(payload, command_id, _parent_call)

    def _submit_payload(self, payload, command_id, _parent_call):
        self._ensure_open()
        if _parent_call is not None:
            if not isinstance(_parent_call, dict) or set(_parent_call) not in (
                {"parent_id", "call_id", "reservation"},
                {"parent_id", "call_id", "reservation", "limits_member"},
            ):
                raise ValidationError("Invalid managed parent call binding")
            for value in _parent_call.values():
                if not isinstance(value, str) or not value.strip():
                    raise ValidationError(
                        "Managed parent call identities must be non-empty strings"
                    )
            payload["parent_call"] = copy.deepcopy(_parent_call)
        run_id = uuid.uuid4().hex
        # Request identity contains only caller-controlled data. Configuration
        # aliases are resolved inside first acceptance, after receipt lookup.
        canonical(payload)

        def apply():
            if self._telemetry is not None and self._telemetry.propagate_runs:
                with self._telemetry._attempt("local", "submit", run_id=run_id):
                    return self._accept_submission(run_id, payload, _parent_call)
            return self._accept_submission(run_id, payload, _parent_call)

        receipt = self.store.command(self.scope, command_id, "submit", payload, run_id, apply)
        return RunHandle(receipt.run_id, receipt)

    def fork_from_checkpoint(
        self,
        source_run_id,
        node_id,
        *,
        command_id,
        input=USE_SOURCE_INPUT,
        budget=32,
        release_digest=None,
        plan_revision=None,
        session_id=None,
    ):
        from .workflow_fork import fork_request, prepare

        self._ensure_open()
        request = fork_request(
            source_run_id,
            node_id,
            input=input,
            budget=budget,
            release_digest=release_digest,
            plan_revision=plan_revision,
            session_id=session_id,
        )
        run_id = uuid.uuid4().hex

        def apply():
            source = self._authorized(source_run_id)
            if ("session_turn" in source) != (session_id is not None):
                raise ValidationError("Supply a fresh Session ID only when forking a Session Turn")
            if source["definition"]["kind"] == "dynamic":
                from .local_dag_fork import prepare as prepare_dag

                fork = prepare_dag(self, source, node_id, release_digest, plan_revision)
            else:
                if plan_revision is not None:
                    raise ValidationError("Static graph forks do not take a plan revision")
                fork = prepare(self, source, node_id, release_digest)
            payload = {
                "definition": {
                    key: value for key, value in source["definition"].items() if key != "steps"
                },
                "input": request["input"] if "input" in request else source["input"],
                "budget": budget,
                "session_id": None,
            }
            if session_id is not None:
                from .local_session_checkpoint_fork import accept

                return accept(self, source, fork, session_id, payload, run_id, command_id)
            return self._accept_submission(run_id, payload, graph_fork=fork)

        receipt = self.store.command(self.scope, command_id, "fork_graph", request, run_id, apply)
        return RunHandle(receipt.run_id, receipt)

    def _accept_submission(self, run_id, payload, _parent_call=None, *, graph_fork=None):
        definition = payload["definition"]
        if definition["kind"] in {"bound_agent", "bound_definition"}:
            from .binding_runtime import unwrap_definition

            definition = unwrap_definition(definition)
        from .schema_validation import validate_workflow_input

        validate_workflow_input(definition, payload["input"])
        from .local_delegated_coding import validate_definition

        validate_definition(self, definition, _parent_call)
        budget, session_id = payload["budget"], payload["session_id"]
        if definition["kind"] in {"team", "dynamic"}:
            if _parent_call is None:
                from .team_handoff import validate_local_handoff_tree

                validate_local_handoff_tree(definition, self._orchestration.teams)
            return self._orchestration.accept(
                run_id,
                definition,
                payload["input"],
                budget,
                session_id,
                _parent_call,
                deadline_at=payload.get("deadline_at"),
                expected_release_digest=payload.get("expected_release_digest"),
                vision_images=payload.get("vision_images"),
                graph_fork=graph_fork,
            )
        bound = "binding_definition" in definition
        graph = definition["kind"] == "graph"
        plan = graph_fork.plan if graph_fork is not None else None
        if graph and plan is None:
            plan = self._workflow.compile(definition)
        manifest = (
            self._bindings.manifest(definition, plan=plan)
            if bound
            else self._workflow.manifest(plan)
            if graph
            else self._manifest(definition["steps"])
        )
        if graph and "node_executors" in manifest["workflow"]:
            from .workflow_state_reducer import validate_reducer_nodes

            validate_reducer_nodes(plan, manifest["tools"])
        if "vision_images" in payload:
            if definition["kind"] == "sequence":
                manifest["workflow_vision_protocol"] = 1
            elif graph:
                declared = definition.get("binding_definition", {}).get("definition", definition)
                recipients = image_recipients(declared)
                if _parent_call is not None or not recipients:
                    raise ValidationError("Image Graph Workflow requires a root Run and recipients")
                if image_recipients(plan) != recipients:
                    raise ValidationError("The Workflow compiler modified the image recipients")
                manifest["graph_vision_protocol"] = 1
        parent = None
        if _parent_call is not None:
            parent = self._authorized(_parent_call["parent_id"])
            if (
                parent.get("orchestration") is None
                or parent["state"] in TERMINAL
                or parent["state"] == "cancelling"
            ):
                raise ValidationError("A managed child requires an active orchestration parent")
            self._check_parent_limits(parent, _parent_call, manifest)
            manifest["parent_call"] = copy.deepcopy(_parent_call)
        if definition["kind"] == "sequence":
            from .local_parallel_reads import SEQUENCE_PROTOCOL, publish_sequence

            publish_sequence(
                self,
                manifest,
                definition,
                selected=parent is None or SEQUENCE_PROTOCOL in parent["manifest"],
            )
        messages = [] if graph else self._initial_messages(definition["steps"][0], payload["input"])
        if (
            bound
            and session_id is not None
            and any(
                entry["manifest"]["session_backend"] is None
                for entry in manifest["agent_bindings"]["steps"].values()
            )
        ):
            raise ValidationError("Explicit Session requires a Session binding")
        if not graph:
            from .agent_limits import apply_pinned_limits
            from .binding_manifests import step_manifest

            if bound:
                from .binding_runtime import descriptor_for

                components = self._bindings.resolve(
                    definition["steps"][0], descriptor_for(definition, 0)
                )[0]
                self._assemble_context(
                    messages,
                    [],
                    apply_pinned_limits(
                        {**definition["steps"][0], "tools": list(components.tools)},
                        step_manifest(manifest, 0),
                    )["max_context_chars"],
                    context=components.context,
                    components=components,
                )
            else:
                self._assemble_context(
                    messages,
                    [],
                    apply_pinned_limits(definition["steps"][0], manifest)["max_context_chars"],
                )
        execution_definition = definition
        if graph:
            # Old native kernels can read this shape and reject the new
            # workflow Manifest before scheduling. It is not a second plan
            # and never mutates the caller's idempotency payload.
            execution_definition = {
                **definition,
                "steps": [node["agent"] for node in plan["nodes"] if node["agent"] is not None],
            }
        session_ids = [session_id or run_id]
        parallel = graph and is_parallel_plan(plan)
        if parallel:
            session_ids += [f"{session_ids[0]}:node:{n['id']}" for n in plan["nodes"]]
        from .session_resources import admit_sessions

        session_claim_data = admit_sessions(self, manifest, session_ids, plan)
        from .managed_memory import admit_stages

        admit_stages(self, manifest, definition["kind"], _parent_call)
        from .managed_context import admit_context

        admit_context(self, manifest, definition["kind"], _parent_call)
        from .local_session_model_history import activate_native_history

        activate_native_history(self, manifest)
        from .local_delegated_coding import activate as activate_coding

        activate_coding(self, manifest, definition, _parent_call)
        data = {
            "id": run_id,
            "revision": 0,
            "scope": asdict(self.scope),
            "state": "queued",
            "definition": execution_definition,
            "manifest": manifest,
            "release_digest": digest({"definition": execution_definition, "manifest": manifest}),
            "input": payload["input"],
            **({"vision_images": payload["vision_images"]} if "vision_images" in payload else {}),
            "result": None,
            "error": None,
            "node": None if graph else 0,
            "decisions": 0,
            "actions": [],
            "messages": messages,
            "session_id": session_id or run_id,
            **({"session_ids": session_ids} if parallel else {}),
            **session_claim_data,
            **(
                {
                    "parent_call": copy.deepcopy(_parent_call),
                    "parent_id": _parent_call["parent_id"],
                    "call_id": _parent_call["call_id"],
                }
                if _parent_call is not None
                else {}
            ),
        }
        if graph:
            data["plan"] = plan
            data["workflow"] = {
                "current": None,
                "nodes": {node["id"]: {"state": "pending"} for node in plan["nodes"]},
            }
        from .local_deadlines import accept as accept_deadlines

        accept_deadlines(self, data, payload.get("deadline_at"))
        from .local_admission import accept as accept_admission

        accept_admission(self, data)
        if graph_fork is not None:
            from .workflow_fork import adopt

            adopt(data, graph_fork)
        self._insert_run(data)
        self.store.create_budget(run_id, budget)
        self.store.emit(run_id, "run_submitted", {"release_digest": data["release_digest"]})
        if graph_fork is not None:
            self.store.emit(run_id, "graph_fork_adopted", data["workflow"]["fork"])
        return {"state_revision": 0}

    def _insert_run(self, data):
        if self._telemetry is not None and self._telemetry.propagate_runs:
            traceparent = self._telemetry._traceparent()
            if traceparent is not None:
                data["trace_parent"] = traceparent
        self.store.insert_run(data)

    @staticmethod
    def _initial_messages(step, input):
        return [
            {"role": "system", "content": step["instructions"]},
            {"role": "user", "content": input if isinstance(input, str) else canonical(input)},
        ]

    def approve(self, run_id, action_id, target_digest, *, command_id, approved=True):
        self._authorized(run_id)
        if type(approved) is not bool:
            raise ValidationError("Approval requires a boolean")

        def apply():
            if "local_deadlines" in self._authorized(run_id):
                self._check_release(self._authorized(run_id))
            self._checkpoint_deadline(run_id)
            run = self._authorized(run_id)
            if run["state"] in TERMINAL or run["state"] == "cancelling":
                return {"rejected": True, "reason": "target_closed"}
            action = next((a for a in run["actions"] if a["id"] == action_id), None)
            if action is not None and "file_approval" in action.get("delegated_execution", {}):
                from .local_coding_approval import decide

                outcome = decide(self, run, action, target_digest, approved)
                if outcome is not None:
                    return outcome
            if (
                action is None
                or action["status"] != "waiting_approval"
                or action["digest"] != target_digest
            ):
                raise ValidationError("Approval does not match the pending operation")
            feedback = (
                not approved
                and self._step_manifest(run, action["node"])
                .get("tools", {})
                .get(action["tool"], {})
                .get("approval_rejection")
                == MODEL_FEEDBACK
                and (not is_graph(run) or run["plan"]["nodes"][action["node"]]["agent"] is not None)
            )
            if feedback:
                messages = run["messages"]
                if is_parallel_plan(run.get("plan")):
                    node_id = run["plan"]["nodes"][action["node"]]["id"]
                    messages = run["workflow"]["nodes"][node_id]["execution"]["messages"]
                messages.append(rejection_message(action))
                from .local_session_model_history import record_native_message

                record_native_message(self, run, action, messages=messages)
                run["state"], run["error"] = "running", None
            else:
                action["approved"] = approved
                action["status"] = "ready" if approved else "failed"
                run["state"] = "running" if approved else "failed"
            if not approved and not feedback:
                run["error"] = {"code": "approval_rejected"}
                if is_parallel_plan(run.get("plan")):
                    from .local_user_input import retire
                    from .workflow_parallel import close_nodes

                    retire(self, run)
                    close_nodes(run, action["node"])
                    self.store.emit(run_id, "run_failed", {"code": "approval_rejected"})
            self.store.save_run(run)
            self.store.emit(
                run_id,
                "approval_applied",
                {"action_id": action_id, "digest": target_digest, "approved": approved},
            )
            from .local_admission import try_release

            try_release(self, run_id)
            return {"state_revision": run["revision"]}

        return self.store.command(
            self.scope,
            command_id,
            "approve",
            {
                "run_id": run_id,
                "action_id": action_id,
                "digest": target_digest,
                "approved": approved,
            },
            run_id,
            apply,
        )

    def compact_messages(self, run_id, *, command_id):
        """Compact one settled default Agent's redundant message projection."""
        from .local_retention import compact_messages

        return compact_messages(self, run_id, command_id=command_id)

    def cancel(self, run_id, *, command_id):
        self._authorized(run_id)

        def apply():
            run = self._authorized(run_id)
            from .local_delegated_coding import request_cancel, stops_settled

            active = (
                run_id in self._active
                or self._operation_active(run_id)
                or not stops_settled(self, run)
            )
            request_cancel(
                run,
                {
                    "command": "cancel",
                    "command_id": command_id,
                    "run_id": run_id,
                    "applied_after_revision": run["revision"],
                },
            )
            if not active and self._normalize_abandoned(run):
                self._commit(run, "abandoned_attempts_unknown")
            if run["state"] in {"succeeded", "failed"}:
                return {"rejected": True, "reason": "too_late"}
            if run["state"] in {"cancelled", "cancelling"}:
                return {
                    "reason": "already_terminal" if run["state"] == "cancelled" else "applied_noop"
                }
            run["state"] = "cancelling" if active else "cancelled"
            from .local_user_input import retire

            retire(self, run)
            if run.get("orchestration") is not None:
                self._orchestration.cancel_children(run)
            if is_graph(run):
                for node in run["workflow"]["nodes"].values():
                    if node["state"] not in {"completed", "skipped", "failed", "cancelled"}:
                        node["state"] = "cancelled"
                if is_parallel_plan(run.get("plan")):
                    from .workflow_parallel import close_nodes

                    close_nodes(run)
            self.store.save_run(run)
            self.store.emit(run_id, "cancel_applied", {"state": run["state"]})
            from .local_admission import try_release

            try_release(self, run_id)
            return {"state_revision": run["revision"]}

        receipt = self.store.command(
            self.scope, command_id, "cancel", {"run_id": run_id}, run_id, apply
        )
        if receipt.apply_state == "applied" and self._model_streams.get(run_id):
            # A synchronous outer transaction may still roll back this command.
            asyncio.get_running_loop().call_soon(self._interrupt_model_stream, run_id)
        return receipt

    def _interrupt_model_stream(self, run_id):
        streams = self._model_streams.get(run_id)
        if streams and self._authorized(run_id)["state"] == "cancelling":
            for task in streams:
                if not task.done() and not task.cancelling():
                    task.cancel()

    def send_input(
        self, run_id, pending_id, target_digest, value, *, command_id, expected_state_revision=None
    ):
        from .local_user_input import send_input

        return send_input(
            self, run_id, pending_id, target_digest, value, command_id, expected_state_revision
        )

    def reconcile(self, run_id, action_id, result, *, command_id):
        """Local owner's explicit confirmation of an already-completed external effect."""
        run = self._authorized(run_id)
        if is_parallel_plan(run.get("plan")):
            from .workflow_parallel import ParallelWorkflowRuntime

            return ParallelWorkflowRuntime(self).reconcile(run_id, action_id, result, command_id)
        canonical(result)

        def apply():
            run = self._authorized(run_id)
            action = next((a for a in run["actions"] if a["id"] == action_id), None)
            if action is None or action["kind"] != "tool" or action["status"] != "outcome_unknown":
                raise ValidationError("No unknown tool effect to reconcile")
            from .local_parallel_reads import parallelism, pending_tools

            if parallelism(run) > 1:
                if self._operation_active(run_id):
                    raise CoordinatorBusy("Wait for active tool calls before confirming an effect")
                first = next(pending_tools(run), None)
                if first is None or first["id"] != action_id:
                    raise ValidationError(
                        "Resolve the earlier tool call before confirming this effect"
                    )
            if "delegated_execution" in action:
                self._check_release(run)
            if "delegated_execution" in action and (
                run["state"] in {"cancelling", "cancelled", "failed"}
                or "cancel" in action["delegated_execution"]
            ):
                from .local_delegated_coding import delegated_stop_settled

                if not delegated_stop_settled(run):
                    raise ValidationError(
                        "Effect confirmation requires original delegated stop and fencing"
                    )
                state = action["delegated_execution"]
                state["effect_case"] = "confirmed"
                state["effect_confirmation"] = {
                    "result": copy.deepcopy(result),
                    "source": "local-owner",
                    "command_id": command_id,
                }
                self.store.settle(
                    action["attempts"][0]["id"],
                    self.tools.get(action["tool"]).spec.cost,
                    {"effect": "confirmed"},
                )
                self._commit(
                    run, "effect_reconciled", {"action_id": action_id, "source": "local-owner"}
                )
                return {"state_revision": run["revision"]}
            self._tool_result(
                run, action, result, {"source": "local-owner", "command_id": command_id}
            )
            if run["state"] not in TERMINAL and run["state"] != "cancelling":
                run["state"] = "running"
            self.store.save_run(run)
            self.store.emit(
                run_id, "effect_reconciled", {"action_id": action_id, "source": "local-owner"}
            )
            from .local_admission import try_release

            try_release(self, run_id)
            return {"state_revision": run["revision"]}

        return self.store.command(
            self.scope,
            command_id,
            "reconcile",
            {"run_id": run_id, "action_id": action_id, "result": result},
            run_id,
            apply,
        )

    def _check_release(self, run):
        from .local_deadlines import validate as validate_deadlines

        validate_deadlines(self, run)
        from .local_admission import validate as validate_admission

        validate_admission(self, run)
        from .local_delegated_coding import validate_journal as validate_coding_journal

        validate_coding_journal(self, run)
        from .local_user_input import validate_journal as validate_input_journal

        validate_input_journal(self, run)
        if "parent_completion_stages" in run:
            from .local_parent_completion import validate_journal

            validate_journal(self, run)
        from .context_preparation import validate_journal

        parallel = is_parallel_plan(run.get("plan"))
        journal_run = {**run, "actions": []} if parallel else run
        validate_journal(self, journal_run)
        from .context_artifacts import validate_journal as validate_artifacts

        validate_artifacts(self, journal_run)
        if parallel:
            from .composite_context import validate_frames

            validate_frames(self, run)
        from .remote_session_saves import check_remote_session_run

        check_remote_session_run(self, run)
        if "session_turn" in run:
            from .session_conversations import check_conversation_run

            check_conversation_run(self, run)
        manifest = (
            self._bindings.manifest(run["definition"], plan=run.get("plan"))
            if "binding_definition" in run["definition"]
            else self._orchestration.manifest(run["definition"])
            if run.get("orchestration") is not None
            else self._workflow.manifest(run["plan"])
            if is_graph(run)
            else self._manifest(run["definition"]["steps"])
        )
        if "vision_images" in run:
            from .vision import MEMBER_VISION_PROTOCOLS

            kind = run["definition"]["kind"]
            if kind == "sequence":
                manifest["workflow_vision_protocol"] = 1
            elif is_graph(run):
                manifest["graph_vision_protocol"] = 1
            elif kind in MEMBER_VISION_PROTOCOLS:
                manifest[MEMBER_VISION_PROTOCOLS[kind]] = 1
        parent = None
        if run.get("parent_call") is not None:
            binding = run["parent_call"]
            parent = self._authorized(
                binding["parent_id"], _cleanup_token=self._coding_cleanup_token
            )
            self._check_release(parent)
            if not any(
                call["id"] == binding["call_id"]
                and call["run_id"] == run["id"]
                and call["reservation"] == binding["reservation"]
                and ("limits_member" not in binding or call["member"] == binding["limits_member"])
                for call in parent["orchestration"]["children"]
            ):
                raise DefinitionMismatch("The child's pinned parent release or ownership changed")
            self._check_parent_limits(parent, binding, manifest)
            manifest["parent_call"] = copy.deepcopy(binding)
        from .local_coding_composition import mark_composition

        mark_composition(self, manifest, run["definition"], run.get("parent_call"))
        from .local_deadlines import publish

        publish(self, manifest, run)
        from .local_parallel_reads import SEQUENCE_PROTOCOL, publish_sequence

        publish_sequence(
            self,
            manifest,
            run["definition"],
            selected=SEQUENCE_PROTOCOL in (run if parent is None else parent)["manifest"],
        )
        from .local_admission import publish as publish_admission

        publish_admission(self, manifest, run)
        from .workflow_fork import publish as publish_fork

        publish_fork(run, manifest)
        if run.get("orchestration") is not None:
            from .local_dag_fork import publish as publish_dag_fork

            publish_dag_fork(run, manifest)
        if digest(manifest) != digest(run["manifest"]):
            raise DefinitionMismatch(
                "Pinned tool, provider or memory backend differs from this Run"
            )

    def _check_parent_limits(self, parent, binding, manifest):
        from .agent_limits import has_agent_limits, validate_inherited_limits

        if not has_agent_limits(parent["manifest"]) and not has_agent_limits(manifest):
            return
        member = binding.get("limits_member")
        verification = parent["manifest"]["orchestration"].get("parent_completion", {})
        if (
            member not in parent["definition"]["members"]
            and not (
                member == "@planner"
                and parent["manifest"]["orchestration"].get("planning_agent") is not None
            )
            and not (
                member == "@verifier"
                and parent["manifest"].get("parent_completion_protocol") == 1
                and verification.get("stage_registration") is not None
            )
        ):
            raise DefinitionMismatch("Child limits require the original declared member")
        source = (
            parent["manifest"]["orchestration"].get("members", {}).get(member, parent["manifest"])
        )
        if member == "@verifier" and verification.get("effective_agent_release") is not None:
            source = verification["effective_agent_release"]["manifest"]
        validate_inherited_limits(manifest, source)

    def _capture_graph_checkpoint(self, run, rows):
        from .workflow_node_checkpoint import capture_static_local

        capture_static_local(run, rows)

    def _commit(self, run, kind, data=None):
        if kind == "run_succeeded" and self._checkpoint_deadline(run["id"]):
            return
        if (
            "local_deadlines" in run
            and run["state"] == "cancelled"
            and (run.get("error") or {}).get("code") == "approval_expired"
        ):
            run["state"] = "failed"
        from .local_delegated_coding import stops_settled

        if run["state"] in TERMINAL and not stops_settled(self, run):
            raise ValidationError("Terminal Run requires stopped and fenced delegated work")
        if kind == "run_succeeded":
            from .local_session_model_history import publish_native_history

            publish_native_history(self, run)
        if kind == "plan_replanning":
            from .workflow_checkpoint import archive_local

            archive_local(run, "replan")
        if kind in {"dag_nodes_completed", "dag_nodes_skipped"}:
            from .workflow_node_checkpoint import capture_local

            capture_local(run, data)
        if kind == "workflow_node_completed" and data and "node_id" in data and is_graph(run):
            from .workflow_events import node_transition

            self._capture_graph_checkpoint(run, [node_transition(data["node_id"], "completed")])
        self.store.save_run(run)
        self.store.emit(run["id"], kind, data)
        from .local_admission import try_release

        try_release(self, run["id"])

    def _normalize_abandoned(self, run):
        changed = False
        for action in run["actions"]:
            if action["status"] == "executing":
                if "delegated_execution" in action:
                    action["delegated_execution"]["native_unknown"] = True
                    action["delegated_execution"]["effect_case"] = "unknown"
                action["status"] = "outcome_unknown"
                action["attempts"][-1]["status"] = "unknown"
                self.store.mark_unknown(action["attempts"][-1]["id"])
                changed = True
        return changed

    def _fail(self, run_id, code, *, node_input=None):
        self._checkpoint_deadline(run_id)
        with self.store.transaction():
            run = self._authorized(run_id)
            if run["state"] not in TERMINAL:
                cause = (run.get("error") or {}).get("code")
                if "local_deadlines" in run and cause in {"deadline_exceeded", "approval_expired"}:
                    if code != cause:
                        self.store.emit(run_id, "late_execution_error", {"code": code})
                    code = cause
                    node_input = None
                from .local_delegated_coding import request_cancel, stops_settled

                if not stops_settled(self, run):
                    run["delegated_failure"] = {
                        "code": code,
                        "terminal": "cancelled" if run["state"] == "cancelling" else "failed",
                    }
                    request_cancel(run, {"command": "failure", "code": code})
                    run["state"] = "cancelling"
                else:
                    run["state"] = "cancelled" if run["state"] == "cancelling" else "failed"
                from .local_user_input import retire

                retire(self, run)
                run["error"] = {
                    "code": code,
                    **({"node_input": node_input} if node_input is not None else {}),
                }
                if run.get("orchestration") is not None:
                    self._orchestration.cancel_children(run)
                if is_parallel_plan(run.get("plan")):
                    from .workflow_parallel import close_nodes

                    close_nodes(run)
                if is_graph(run) and run["workflow"]["current"] is not None:
                    run["workflow"]["nodes"][run["workflow"]["current"]]["state"] = (
                        "failed" if run["state"] == "failed" else "cancelled"
                    )
                self._commit(run, "run_failed", run["error"])

    async def drive(self, run_id):
        self._ensure_open()
        if self._operation_active(run_id):
            raise CoordinatorBusy("The previous Action is still running; wait for its result")
        lock = self._locks.setdefault(run_id, asyncio.Lock())
        self._drive_users[run_id] = self._drive_users.get(run_id, 0) + 1
        try:
            async with lock:
                if self._telemetry is not None and self._telemetry.propagate_runs:
                    run = self._authorized(run_id)
                    parent = self._telemetry._extract_parent(run.get("trace_parent"))
                    with self._telemetry._attempt("local", "drive", run_id=run_id, parent=parent):
                        return await self._drive_locked(run_id)
                return await self._drive_locked(run_id)
        finally:
            users = self._drive_users[run_id] - 1
            if users:
                self._drive_users[run_id] = users
            else:
                self._drive_users.pop(run_id)
            self._cleanup_execution(run_id)

    def _cleanup_execution(self, run_id):
        task = self._inflight.get(run_id)
        if task is not None and task.done():
            self._inflight.pop(run_id)
        # Count owners and queued callers, including cancelled waiters. Removing
        # a lock with waiters would let a new caller create a second Run owner.
        if (
            run_id not in self._drive_users
            and run_id not in self._inflight
            and not any(not t.done() for t in self._parallel_tasks.get(run_id, ()))
        ):
            self._locks.pop(run_id, None)
        if run_id in self._quiescing_runs and self._lifecycle == "open":
            self._mark_workflow_quiescent(run_id)
        from .local_admission import try_release

        try_release(self, run_id)

    async def _drive_locked(self, run_id):
        # A queued caller may have passed the check between two Actions while
        # another drive still owned this lock. Recheck before recovery mutates
        # any attempt: a shielded executor may still be alive after caller cancellation.
        if self._operation_active(run_id):
            raise CoordinatorBusy("The previous Action is still running; wait for its result")
        run = self._authorized(run_id)
        if "local_deadlines" in run:
            self._check_release(run)
            self._checkpoint_deadline(run_id)
            from .local_deadlines import start_watch

            start_watch(self, run_id)
            run = self._authorized(run_id)
        from .local_delegated_coding import stops_settled

        if run["state"] in TERMINAL and not stops_settled(self, run):
            raise DefinitionMismatch("Terminal Run retains unsettled delegated work")
        if run["state"] in TERMINAL:
            if "native_model_history" in run or run.get("workflow") or run.get("orchestration"):
                from .local_session_model_history import recover_native_tree

                await self._guarded(run_id, recover_native_tree(self, run_id))
                run = self._authorized(run_id)
            if "context_preparations" in run or "context_preparation_markers" in run:
                from .context_preparation import recover_terminal_context

                await self._guarded(run_id, recover_terminal_context(self, run_id))
                run = self._authorized(run_id)
            if not is_parallel_plan(run.get("plan")) and (
                "memory_stages" in run or any("memory_stage" in a for a in run["actions"])
            ):
                from .managed_memory_stage import recover_terminal_memory

                await self._guarded(run_id, recover_terminal_memory(self, run_id))
                run = self._authorized(run_id)
            if "remote_session_binding" in run or "remote_session_saves" in run:
                from .remote_session_saves import reconcile_terminal_saves

                await self._guarded(run_id, reconcile_terminal_saves(self, run_id))
            if run.get("orchestration") is not None:
                from .composite_memory import recover_terminal_children

                await self._guarded(run_id, recover_terminal_children(self, run_id))
                from .local_parent_completion import recover_terminal_completion

                recover_terminal_completion(self, run_id)
                self._orchestration.terminal(run_id)
                return self.status(run_id)
            with self.store.transaction():
                if self._normalize_abandoned(run):
                    self._commit(run, "abandoned_attempts_unknown")
            self._adopt_received_evidence(run_id)
            if is_parallel_plan(run.get("plan")):
                from .composite_context import recover_terminal_frames

                await recover_terminal_frames(self, run_id)
                self._mark_workflow_quiescent(run_id)
            return self.status(run_id)
        self._check_release(run)
        from .local_user_input import own_pending

        if own_pending(self, run):
            return self.status(run_id)
        self._active.add(run_id)
        try:
            with self.store.transaction():
                run = self._authorized(run_id)
                self._normalize_abandoned(run)
                if run["state"] != "cancelling":
                    run["state"] = "running"
                if is_parallel_plan(run.get("plan")):
                    run["workflow"]["quiescent"] = False
                    self._quiescing_runs.add(run_id)
                self._commit(run, "run_resumed")
            if run["definition"]["kind"] in {"graph", "team", "dynamic"} and "turn" in run.get(
                "remote_session_saves", {}
            ):
                from .remote_composite_saves import resume_result

                await self._guarded(run_id, resume_result(self, run_id))
                return self.status(run_id)
            if run.get("orchestration") is not None:
                await self._guarded(run_id, self._orchestration.drive(run_id))
                await self._settle_deadline_completion(run_id)
                return self.status(run_id)
            if is_parallel_plan(run.get("plan")):
                from .workflow_parallel import ParallelWorkflowRuntime

                await self._guarded(run_id, ParallelWorkflowRuntime(self).drive(run_id))
                await self._settle_deadline_completion(run_id)
                return self.status(run_id)
            from .local_parallel_reads import dispatch, pending_tools

            while True:
                self._checkpoint_deadline(run_id)
                run = self._authorized(run_id)
                if run["state"] in TERMINAL:
                    self._adopt_received_evidence(run_id)
                    break
                if run["state"] == "cancelling":
                    from .local_delegated_coding import stop_work

                    if not await self._guarded(run_id, stop_work(self, run_id)):
                        break
                    with self.store.transaction():
                        run = self._authorized(run_id)
                        run["state"] = run.get("delegated_failure", {}).get("terminal", "cancelled")
                        self._commit(run, "run_cancelled")
                    from .local_session_model_history import (
                        _uses_session_history,
                        recover_native_tree,
                    )

                    if _uses_session_history(run["manifest"]):
                        await self._guarded(run_id, recover_native_tree(self, run_id))
                    break
                if is_graph(run):
                    if not await self._guarded(run_id, self._workflow.prepare(run_id)):
                        if self._authorized(run_id)["state"] == "waiting_reconciliation":
                            break
                        continue
                    run = self._authorized(run_id)
                    if run["plan"]["nodes"][run["node"]]["transform"] is not None:
                        await self._guarded(run_id, self._workflow.transform(run_id))
                        continue
                    if run["plan"]["nodes"][run["node"]].get("tool") is not None:
                        if not await self._guarded(run_id, self._workflow.tool(run_id)):
                            if self._authorized(run_id)["state"] == "cancelling":
                                continue
                            break
                        continue
                pending = next(pending_tools(run), None)
                if pending:
                    if not await self._guarded(run_id, dispatch(self, run, pending)):
                        if self._authorized(run_id)["state"] == "cancelling":
                            continue
                        break
                else:
                    adopted = next(
                        (
                            a
                            for a in reversed(run["actions"])
                            if a["node"] == run["node"]
                            and a["kind"] == "model"
                            and (a["status"] == "completed" or "argument_feedback" in a)
                        ),
                        None,
                    )
                    if (
                        adopted
                        and adopted["status"] == "completed"
                        and not adopted["response"]["tool_calls"]
                        and adopted.get("completion_verification", {})
                        .get("verdict", {})
                        .get("status")
                        != "retry"
                    ):
                        finished = await self._guarded(
                            run_id, self._finish_node(run_id, adopted["response"]["output"])
                        )
                        if finished is False:
                            if self._authorized(run_id)["state"] == "cancelling":
                                continue
                            break
                    else:
                        if not await self._guarded(run_id, self._model(run_id)):
                            if self._authorized(run_id)["state"] == "cancelling":
                                continue
                            break
            return self.status(run_id)
        except RalfError as exc:
            self._fail(
                run_id,
                exc.code,
                node_input=exc.evidence if isinstance(exc, NodeInputError) else None,
            )
            return self.status(run_id)
        finally:
            self._active.discard(run_id)

    async def _guarded(self, run_id, operation):
        # Caller cancellation must not discard an in-flight effect or free its coordinator.
        tracker_token = current_thread_tracker.set(self._threads)
        group_token = current_thread_group.set(run_id)
        try:
            task = asyncio.create_task(operation)
        finally:
            current_thread_group.reset(group_token)
            current_thread_tracker.reset(tracker_token)
        self._inflight[run_id] = task

        def completed(finished):
            if not finished.cancelled():
                finished.exception()
            if self._inflight.get(run_id) is finished:
                self._inflight.pop(run_id)
            self._cleanup_execution(run_id)

        task.add_done_callback(completed)
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            self.cancel(run_id, command_id=f"drive-cancel:{uuid.uuid4().hex}")
            raise

    def _checkpoint_deadline(self, run_id):
        from .local_deadlines import checkpoint

        return checkpoint(self, run_id)

    async def _settle_deadline_completion(self, run_id):
        run = self._authorized(run_id)
        if (
            "local_deadlines" not in run
            or run["state"] != "cancelling"
            or self._operation_active(run_id)
        ):
            return
        from .local_delegated_coding import stop_work

        if not await self._guarded(run_id, stop_work(self, run_id)):
            return
        with self.store.transaction():
            run = self._authorized(run_id)
            if run["state"] == "cancelling":
                run["state"] = run.get("delegated_failure", {}).get("terminal", "cancelled")
                self._commit(run, "run_cancelled")
        if run.get("orchestration") is not None:
            self._orchestration.terminal(run_id)

    async def _finish_node(self, run_id, result):
        self._checkpoint_deadline(run_id)
        from .local_delegated_coding import delegated_stop_settled

        if not delegated_stop_settled(self._authorized(run_id)):
            raise ValidationError("Finish node requires stopped and fenced delegated work")
        from .session_store_values import session_append_revision, session_read_value

        run = self._authorized(run_id)
        if run["state"] in TERMINAL or run["state"] == "cancelling":
            return
        step = self._agent_step(run)
        result = final_output(result, step["output_schema"])
        if is_graph(run):
            from .workflow import validate_output

            result = validate_output(result, run["plan"]["nodes"][run["node"]]["output_schema"])
        from .completion_runtime import verify_completion

        if not verify_completion(self, run_id, result):
            return
        from .local_session_model_history import freeze_native_history

        freeze_native_history(self, run_id)
        from .local_native_history_save import ensure_native_history_saved

        if not await ensure_native_history_saved(self, run_id):
            return False
        sessions = self._components(run).sessions
        from .remote_session_saves import save_remote_result

        saved = await save_remote_result(self, run_id, result)
        if saved is False:
            return False
        revision, _ = (
            session_read_value(await memory_call(sessions.read, self.scope, run["session_id"]))
            if saved is None and sessions is not None
            else (0, [])
        )

        self._checkpoint_deadline(run_id)
        current = self._authorized(run_id)
        if current["state"] in TERMINAL or current["state"] == "cancelling":
            return
        self._check_release(current)
        if (sessions.backend_id if sessions is not None else None) != self._step_manifest(current)[
            "session_backend"
        ]:
            raise DefinitionMismatch("The executing session backend differs from this Run")
        if saved is None and sessions is not None:
            appended = await memory_call(
                sessions.append,
                self.scope,
                run["session_id"],
                {
                    "role": "assistant",
                    "content": result,
                    "agent": step["name"],
                    "task": run["workflow"]["nodes"][run["workflow"]["current"]]["input"]
                    if is_graph(run)
                    else run["input"],
                },
                expected_revision=revision,
                message_id=f"{run_id}:{run['node']}:result",
            )
            session_append_revision(appended, revision)
        from .managed_memory_stage import finish_memory_stage

        await finish_memory_stage(self, run_id, result)
        self._checkpoint_deadline(run_id)
        with self.store.transaction():
            run = self._authorized(run_id)
            if run["state"] in TERMINAL or run["state"] == "cancelling":
                return
            # An append may already have committed externally. A changed backend
            # cannot be silently confirmed as completing the pinned Release.
            self._check_release(run)
            if (sessions.backend_id if sessions is not None else None) != self._step_manifest(run)[
                "session_backend"
            ]:
                raise DefinitionMismatch("The executing session backend differs from this Run")
            if is_graph(run):
                self._workflow.complete(run, result)
                return
            if run["node"] + 1 < len(run["definition"]["steps"]):
                from .schema_validation import validate_agent_input

                validate_agent_input(run["definition"]["steps"][run["node"] + 1], result)
            run["node"] += 1
            if run["node"] == len(run["definition"]["steps"]):
                run["state"] = "succeeded"
                run["result"] = result
                self._commit(run, "run_succeeded")
            else:
                run["decisions"] = 0
                run["messages"] = self._initial_messages(self._agent_step(run), result)
                self._commit(run, "workflow_node_completed", {"node": run["node"] - 1})

    def _prepare_model_request(self, run, step, messages, context_manifest):
        from .tool_selection import prepare_with_task, recent_committed_tool, uses_followups

        components = self._components(run)
        harness = components.harness
        spec = AgentSpec(**copy.deepcopy(step))
        descriptions = self.tools.descriptions(step["tools"])
        recent_tool = None
        if uses_followups(self._step_manifest(run)["harness"]):
            recent_tool = recent_committed_tool(run["actions"], run["messages"], run["node"])
        try:
            prepared = self._component_result(
                prepare_with_task(
                    harness,
                    spec,
                    copy.deepcopy(messages),
                    copy.deepcopy(descriptions),
                    history=run["messages"],
                    recent_tool=recent_tool,
                ),
                ModelRequest,
                "Harness.prepare",
            )
            # A custom policy may retain its DTO. Freeze the actual request now.
            request = ModelRequest(prepared.messages, prepared.tools)
        except RalfError:
            raise
        except Exception as exc:
            raise ValidationError("Harness failed to prepare a model request") from exc
        self._check_release(self._authorized(run["id"]))
        from .local_session_model_history import native_history_frame

        self._validate_model_history(
            run["messages"],
            request.messages,
            components=components,
            frame=native_history_frame(self, run),
        )
        if digest(
            self._component_identity(harness, ("prepare", "propose"), True, "Harness")
        ) != digest(self._step_manifest(run)["harness"]):
            raise DefinitionMismatch("The preparing Harness differs from this Run")
        if not request.messages or len(canonical(request.messages)) > step["max_context_chars"]:
            raise ValidationError("Harness request exceeded the context limit or has no messages")
        request_measurement = None
        validate_request = getattr(components.context, "validate_request", None)
        if validate_request is not None:
            from .context_budget import ContextMeasure

            if not is_sync_callable(validate_request):
                raise ValidationError("Context request validation must be synchronous")
            measurement = self._component_result(
                validate_request(copy.deepcopy(request.messages), step["max_context_chars"]),
                ContextMeasure,
                "Context request validation",
            )
            request_measurement = asdict(
                ContextMeasure(measurement.units, measurement.unit, measurement.estimated)
            )
            self._check_release(self._authorized(run["id"]))
            if not request.messages or len(canonical(request.messages)) > step["max_context_chars"]:
                raise ValidationError("Prepared request exceeded the final context limit")
        allowed = {item["function"]["name"]: item for item in descriptions}
        offered = set()
        for description in request.tools:
            function = description.get("function")
            name = function.get("name") if isinstance(function, dict) else None
            if name not in allowed:
                raise AuthorizationDenied("Harness offered a tool outside AgentSpec")
            if name in offered or digest(description) != digest(allowed[name]):
                raise ValidationError("Harness changed or duplicated a registered tool descriptor")
            offered.add(name)
        changed = digest(request.messages) != digest(messages)
        manifest = {
            **context_manifest,
            "digest": digest(request.messages),
            "chars": len(canonical(request.messages)),
            "assembly": copy.deepcopy(context_manifest),
            "harness_transformed": changed,
        }
        if request_measurement is not None:
            manifest["measurement"] = request_measurement
        if changed:
            # Preserve assembly provenance without claiming the transformed
            # request still contains each selected reference.
            manifest["reference_versions"] = []
        return request, manifest

    def _record_model_response(self, run_id, action_id, attempt_id, encoded):
        from .stream_reporting import current_end

        with self.store.transaction():
            run = self._authorized(run_id)
            action = next(item for item in run["actions"] if item["id"] == action_id)
            if action.get("received_response") is not None:
                if digest(action["received_response"]) != digest(encoded):
                    raise ValidationError("Model response identity conflict")
                return
            action["received_response"] = copy.deepcopy(encoded)
            action["status"] = "response_received"
            action["attempts"][-1]["status"] = "completed"
            # Receiving evidence must not resolve live bindings: drift or removal
            # is checked only after the completed response is durable.
            step = agent_step(run, action["node"])
            self.store.settle(
                attempt_id, step["model_credits"], settlement_usage(encoded.get("usage"))
            )
            self._commit(
                run,
                "model_response_recorded",
                {
                    "action_id": action_id,
                    "attempt_id": attempt_id,
                    "response_digest": digest(encoded),
                    **current_end("model", action_id, attempt_id),
                },
            )

    def _record_tool_argument_feedback(self, run_id, action_id, invalid):
        from .local_session_model_history import record_native_message
        from .tool_argument_feedback import feedback_message

        self._checkpoint_deadline(run_id)
        with self.store.transaction():
            run = self._authorized(run_id)
            action = next(item for item in run["actions"] if item["id"] == action_id)
            if action["status"] != "response_received":
                return
            if run["state"] in TERMINAL or run["state"] == "cancelling":
                action.update(
                    status="completed",
                    response=copy.deepcopy(action["received_response"]),
                    decision_skipped=True,
                )
                self._commit(
                    run,
                    "decision_adopted",
                    {"action_id": action_id, "proposed_actions": [], "decision_skipped": True},
                )
                return
            self._check_release(run)
            node = action["node"]
            spec = AgentSpec(**self._agent_step(run, node))
            message = feedback_message(run["actions"], node, run["decisions"], spec, invalid)
            action.update(
                status="rejected",
                decision_error={"code": "validation_error"},
                argument_feedback=invalid,
            )
            run["messages"].append(message)
            record_native_message(self, run, action)
            self._commit(run, "tool_argument_feedback", {"action_id": action_id, "tools": invalid})

    def _adopt_model_response(self, run_id, action_id):
        self._checkpoint_deadline(run_id)
        run = self._authorized(run_id)
        action = next(item for item in run["actions"] if item["id"] == action_id)
        if action["status"] != "response_received":
            return True
        received = copy.deepcopy(action["received_response"])
        encoded = copy.deepcopy(received)
        continuation = None
        closed = run["state"] in TERMINAL or run["state"] == "cancelling"
        proposals = []
        history_proposals = None
        if not closed:
            self._check_release(run)
            step = self._agent_step(run, action["node"])
            harness = self._components(run, action["node"]).harness
            try:
                validate_received_response(encoded)
                if encoded.get("rejection") == ModelOutputSchemaMismatch.reason:
                    raise ModelOutputSchemaMismatch(encoded["usage"])
                response = decode_received_response(encoded)
                proposed = self._component_result(
                    harness.propose(AgentSpec(**copy.deepcopy(step)), response),
                    DecisionProposal,
                    "Harness.propose",
                )
                from .specialist_approval import validate_specialist_proposal

                validate_specialist_proposal(step["name"], run["messages"], proposed)
                continuation = validate_continuation(
                    received,
                    proposed,
                    self._step_manifest(run)
                    .get("provider_continuations", {})
                    .get(step["provider"]),
                    enabled=self.model_continuation,
                )
                validate_model_usage(encoded["usage"])
                from .tool_selection import tool_calls_were_offered

                if not tool_calls_were_offered(
                    self._step_manifest(run)["harness"],
                    action.get("request", {}).get("tools"),
                    (call.name for call in proposed.tool_calls),
                ):
                    raise AuthorizationDenied("Tool was not offered to the original model request")
                from .tool_argument_feedback import invalid_tool_arguments

                if step.get("max_argument_corrections"):
                    invalid = invalid_tool_arguments(
                        AgentSpec(**step),
                        proposed,
                        self._step_manifest(run)["tools"],
                        action["request"]["tools"],
                    )
                    if invalid:
                        self._record_tool_argument_feedback(run_id, action_id, invalid)
                        return True
                effective_calls = []
                for call in proposed.tool_calls:
                    if call.name not in step["tools"]:
                        raise AuthorizationDenied("Harness requested a tool outside AgentSpec")
                    effective_calls.append(
                        ToolCall(
                            call.name,
                            self.tools.get(call.name).resolve_arguments(call.arguments),
                            call.call_id,
                        )
                    )
                from .user_input import input_tool_policy

                if len(effective_calls) != 1 and any(
                    input_tool_policy(self.tools.get(call.name)) is not None
                    for call in effective_calls
                ):
                    raise ValidationError("User input must be the sole tool call in its decision")
                proposal = validate_decision(
                    AgentSpec(**copy.deepcopy(step)),
                    DecisionProposal(proposed.output, tuple(effective_calls)),
                    self.tools.manifests(step["tools"]),
                )
                self._checkpoint_deadline(run_id)
                current = self._authorized(run_id)
                self._check_release(current)
                if digest(
                    self._component_identity(harness, ("prepare", "propose"), True, "Harness")
                ) != digest(self._step_manifest(run)["harness"]):
                    raise DefinitionMismatch("The proposing Harness differs from this Run")
                closed = current["state"] in TERMINAL or current["state"] == "cancelling"
                if not closed:
                    from .errors import AgentLimitExceeded

                    maximum = self._bindings.tool_action_limit(current, action["node"])
                    used = sum(
                        a["kind"] == "tool" and a["node"] == action["node"]
                        for a in current["actions"]
                    )
                    if maximum is not None and used + len(proposal.tool_calls) > maximum:
                        raise AgentLimitExceeded("Agent tool Action limit reached")
                    proposals = [
                        self._tool_proposal(
                            run_id, action["node"], call.name, call.arguments, call.call_id
                        )
                        for call in proposal.tool_calls
                    ]
                    validate_call_ids([item["call_id"] for item in proposals])
                    if self._step_manifest(run).get("model_history_protocol") in {1, 2}:
                        history_proposals = [
                            {
                                "tool": call.name,
                                "arguments": copy.deepcopy(call.arguments),
                                "call_id": actual["call_id"],
                            }
                            for call, actual in zip(proposed.tool_calls, proposals, strict=True)
                        ]
                    encoded = {**asdict(proposal), "usage": encoded["usage"]}
                    if continuation is not None:
                        encoded["continuation"] = copy.deepcopy(continuation)
            except Exception as exc:
                error = (
                    exc
                    if isinstance(exc, RalfError)
                    else ValidationError("Harness failed to produce a valid decision")
                )
                with self.store.transaction():
                    current = self._authorized(run_id)
                    target = next(item for item in current["actions"] if item["id"] == action_id)
                    target["status"] = "rejected"
                    target["decision_error"] = {"code": error.code}
                    self._commit(
                        current, "decision_rejected", {"action_id": action_id, "code": error.code}
                    )
                if error is exc:
                    raise
                raise error from exc
        with self.store.transaction():
            run = self._authorized(run_id)
            action = next(item for item in run["actions"] if item["id"] == action_id)
            if action["status"] != "response_received":
                return True
            closed = run["state"] in TERMINAL or run["state"] == "cancelling"
            action["response"] = encoded
            action["status"] = "completed"
            action["decision_skipped"] = closed
            if not closed and not proposals and "managed_memory" in self._step_manifest(run):
                action["memory_stage"] = {"schema_version": 1, "required": True}
            if not closed:
                run["actions"].extend(proposals)
                if proposals or self._step_manifest(run).get("model_history_protocol") in {1, 2}:
                    message = assistant_message(
                        encoded["output"],
                        history_proposals if history_proposals is not None else proposals,
                        received=received,
                        continuation=continuation,
                    )
                    if (
                        self._step_manifest(run).get("model_history_protocol") in {1, 2}
                        and encoded["output"] is not None
                        and not isinstance(encoded["output"], str)
                    ):
                        message["content"] = canonical(encoded["output"])
                    run["messages"].append(message)
                    from .local_session_model_history import record_native_message

                    record_native_message(self, run, action)
            self._commit(
                run,
                "decision_adopted",
                {
                    "action_id": action_id,
                    "proposed_actions": [] if closed else [item["id"] for item in proposals],
                    "decision_skipped": closed,
                },
            )
        return True

    def _tool_proposal(self, run_id, node, name, arguments, call_id=None):
        from .local_workflow_nodes import registered_tool

        tool = registered_tool(self, self._authorized(run_id), node, name)
        arguments = tool.resolve_arguments(arguments)
        proposed_id = uuid.uuid4().hex
        operation = {
            "run_id": run_id,
            "action_id": proposed_id,
            "tool": tool.manifest,
            "arguments": arguments,
            "scope": asdict(self.scope),
        }
        return {
            "id": proposed_id,
            "kind": "tool",
            "node": node,
            "tool": name,
            "arguments": copy.deepcopy(arguments),
            "digest": digest(operation),
            "effect_key": f"{self.scope.workspace}:{run_id}:{proposed_id}",
            "call_id": call_id or proposed_id,
            "approved": False,
            "status": "ready",
            "attempts": [],
        }

    def _adopt_received_evidence(self, run_id):
        if is_parallel_plan(self._authorized(run_id).get("plan")):
            from .workflow_parallel import ParallelWorkflowRuntime

            ParallelWorkflowRuntime(self).adopt(run_id)
            return
        for action in self._authorized(run_id)["actions"]:
            if action["status"] == "response_received":
                self._adopt_model_response(run_id, action["id"])
            elif action["status"] == "receipt_received":
                self._adopt_tool_observation(run_id, action["id"])

    async def _recall_pages(self, backend, operation, name, query, max_pages):
        from .recall import LegacyMemoryRecallAdapter, RecallPage, _method_backend

        method = getattr(backend, operation, None)
        if not callable(method):
            method = getattr(LegacyMemoryRecallAdapter(backend), operation)
        owner, backend_id = _method_backend(method)
        pages = min(max_pages, query.max_items, query.max_chars // 2)
        # Keep the per-page query fixed because it is part of cursor identity.
        # Allocate all limits before the first call so pagination cannot spend
        # the entire original allowance again on every page.
        page_query = replace(
            query,
            max_items=query.max_items // pages,
            max_chars=query.max_chars // pages,
            scan_limit=query.scan_limit // pages,
        )
        items = []
        cursor = None
        seen = set()
        summary = {
            "pages": 0,
            "items": 0,
            "used_chars": 2,
            "scanned": 0,
            "skipped": 0,
            "snapshot_id": None,
            "backend_bounded": True,
        }
        for _ in range(pages):
            result = self._component_result(
                await memory_call(method, self.scope, name, replace(page_query, cursor=cursor)),
                RecallPage,
                "Memory recall",
            )
            if owner is not None and owner.backend_id != backend_id:
                raise DefinitionMismatch("The actual recalling memory backend changed")
            result = RecallPage(**asdict(result))
            if (
                len(result.items) > page_query.max_items
                or result.used_chars > page_query.max_chars
                or result.scanned > page_query.scan_limit
            ):
                raise ValidationError("Memory backend exceeded the recall allowance")
            if summary["snapshot_id"] is not None and summary["snapshot_id"] != result.snapshot_id:
                raise ValidationError("Memory backend changed pagination snapshot")
            summary["snapshot_id"] = result.snapshot_id
            summary["pages"] += 1
            summary["scanned"] += result.scanned
            summary["skipped"] += result.skipped
            summary["backend_bounded"] &= result.backend_bounded
            items = result.items + items if operation == "read_page" else items + result.items
            cursor = result.next_cursor
            if cursor is None:
                break
            if cursor in seen:
                raise ValidationError("Memory backend repeated a pagination cursor")
            seen.add(cursor)
        summary["items"] = len(items)
        summary["used_chars"] = len(canonical(items))
        if (
            len(items) > query.max_items
            or summary["used_chars"] > query.max_chars
            or summary["scanned"] > query.scan_limit
        ):
            raise ValidationError("Combined memory pages exceeded the recall allowance")
        return items, summary

    async def _load_references(self, run, step):
        from .facts_store_values import facts_read_value
        from .session_store_values import session_read_value

        components = self._components(run)
        sessions, memory, policy, knowledge = (
            components.sessions,
            components.memory,
            self.recall_policy,
            components.knowledge,
        )
        recall_manifest = None
        planner = self.recall_planner
        if planner is not None:
            from .recall import MemoryRecallPolicy, RecallQuery

            proposed = self._component_result(
                planner.plan(self.scope, step["name"], run["session_id"], self._current_task(run)),
                MemoryRecallPolicy,
                "Recall planner",
            )
            policy = MemoryRecallPolicy(
                facts=RecallQuery(**asdict(proposed.facts)),
                session=RecallQuery(**asdict(proposed.session)),
                max_pages=proposed.max_pages,
            )
            self._check_release(self._authorized(run["id"]))
            if digest(
                self._component_identity(planner, ("plan",), True, "Recall planner")
            ) != digest(self._step_manifest(run)["recall_planner"]):
                raise DefinitionMismatch("The executing recall planner changed")
        if sessions is None:
            session, session_manifest = [], {"disabled": True}
        elif policy is None:
            _, session = session_read_value(
                await memory_call(sessions.read, self.scope, run["session_id"])
            )
        else:
            session, session_manifest = await self._recall_pages(
                sessions, "read_page", run["session_id"], policy.session, policy.max_pages
            )
        current = self._authorized(run["id"])
        if current["state"] in TERMINAL or current["state"] == "cancelling":
            return None
        if memory is None:
            facts, facts_manifest = [], {"disabled": True}
        elif policy is None:
            facts = facts_read_value(await memory_call(memory.facts, self.scope, step["name"]))
        else:
            facts, facts_manifest = await self._recall_pages(
                memory, "recall", step["name"], policy.facts, policy.max_pages
            )
        if policy is not None:
            recall_manifest = {"session": session_manifest, "facts": facts_manifest}
        current = self._authorized(run["id"])
        self._check_release(current)
        if (sessions.backend_id if sessions is not None else None) != self._step_manifest(run)[
            "session_backend"
        ] or (memory.backend_id if memory is not None else None) != self._step_manifest(run)[
            "memory_backend"
        ]:
            raise DefinitionMismatch("The executing memory backend differs from this Run")
        if (
            policy is not None
            and planner is None
            and digest(self._component_identity(policy, (), True, "Recall policy"))
            != digest(self._step_manifest(run)["memory_recall"])
        ):
            raise DefinitionMismatch("The executing recall policy differs from this Run")
        if current["state"] in TERMINAL or current["state"] == "cancelling":
            return None
        knowledge_refs = []
        if knowledge is not None:
            knowledge_refs = await memory_call(
                knowledge.references, self.scope, self._current_task(run)
            )
            if not isinstance(knowledge_refs, list) or any(
                not isinstance(item, dict) for item in knowledge_refs
            ):
                raise ValidationError("Knowledge context must return JSON reference objects")
            if (
                len(knowledge_refs) > knowledge.limit
                or len(canonical(knowledge_refs)) > knowledge.max_chars
            ):
                raise ValidationError("Knowledge context exceeded its reference allowance")
            knowledge_refs = copy.deepcopy(knowledge_refs)
            self._check_knowledge_release(self._authorized(run["id"]), knowledge)
        references = knowledge_refs + facts + ([{"session": session}] if session else [])
        return references, recall_manifest, knowledge_refs, knowledge, copy.deepcopy(facts), policy

    def _check_knowledge_release(self, run, knowledge):
        self._check_release(run)
        if digest(
            self._component_identity(knowledge, ("references", "validate"), False, "Knowledge")
        ) != digest(self._step_manifest(run)["knowledge"]):
            raise DefinitionMismatch("The executing knowledge context differs from this Run")

    async def _validate_knowledge(self, run_id, knowledge, references):
        run = self._authorized(run_id)
        if "knowledge" not in self._step_manifest(run):
            return
        self._check_knowledge_release(run, knowledge)
        result = await memory_call(knowledge.validate, self.scope, copy.deepcopy(references))
        self._component_result(result, type(None), "Knowledge validation")
        self._check_knowledge_release(self._authorized(run_id), knowledge)

    async def _validate_memory_references(self, run_id, references, memory):
        if not references:
            return
        from .recall import LegacyMemoryRecallAdapter, _method_backend

        run = self._authorized(run_id)
        self._check_release(run)
        if memory.backend_id != self._step_manifest(run)["memory_backend"]:
            raise DefinitionMismatch("The validating memory backend differs from this Run")
        self._check_reference_expiry(references)
        method = getattr(memory, "validate_facts", None)
        if not callable(method):
            method = LegacyMemoryRecallAdapter(memory).validate_facts
        owner, backend_id = _method_backend(method)
        namespace = self._agent_step(run)["name"]
        result = await memory_call(method, self.scope, namespace, copy.deepcopy(references))
        self._component_result(result, type(None), "Memory reference validation")
        if owner is not None and owner.backend_id != backend_id:
            raise DefinitionMismatch("The actual validating memory backend changed")
        self._check_release(self._authorized(run_id))
        if memory.backend_id != self._step_manifest(run)["memory_backend"]:
            raise DefinitionMismatch("The validating memory backend differs from this Run")
        self._check_reference_expiry(references)

    @staticmethod
    def _check_reference_expiry(references, *, knowledge=False):
        for reference in references:
            if not isinstance(reference, dict):
                raise ValidationError("Context references must be JSON records")
            source = reference.get("_knowledge", {}) if knowledge else reference
            if not isinstance(source, dict):
                raise ValidationError("Context references require valid source metadata")
            expiry = _validate_expires_at(source.get("expires_at"))
            if expiry is not None and expiry <= time.time():
                raise ValidationError("Context source is no longer available")

    async def _validate_model_references(self, run_id, knowledge, action, memory):
        from .context_artifacts import validate_snapshot

        await validate_snapshot(self, run_id, action)
        await self._validate_knowledge(run_id, knowledge, action.get("knowledge_references", []))
        # Knowledge validation can suspend. Check facts after it, at the last
        # boundary before actual model disclosure, including snapshot retries.
        await self._validate_memory_references(run_id, action.get("memory_references", []), memory)
        self._check_reference_expiry(action.get("memory_references", []))
        self._check_reference_expiry(action.get("knowledge_references", []), knowledge=True)

    async def _model(self, run_id):
        self._checkpoint_deadline(run_id)
        run = self._authorized(run_id)
        if run["state"] in TERMINAL or run["state"] == "cancelling":
            return True
        step = self._agent_step(run)
        existing = next(
            (
                item
                for item in run["actions"]
                if item["node"] == run["node"]
                and item["kind"] == "model"
                and item["status"] != "completed"
                and "argument_feedback" not in item
            ),
            None,
        )
        if existing and existing["status"] == "response_received":
            return self._adopt_model_response(run_id, existing["id"])
        if existing is None and run["decisions"] >= step["max_decisions"]:
            raise ValidationError("Agent decision limit reached")
        self._check_release(run)
        components = self._components(run)
        knowledge, memory = components.knowledge, components.memory
        if existing:
            action = existing
            messages = copy.deepcopy(action["snapshot"])
            descriptions = copy.deepcopy(action["request"]["tools"])
        else:
            from .context_preparation import prepare_context

            prepared = await prepare_context(self, run_id, step, components.context)
            if prepared is None:
                return True
            messages, context_manifest, knowledge_refs, facts = prepared
            run = self._authorized(run_id)
            request, manifest = self._prepare_model_request(run, step, messages, context_manifest)
            messages, descriptions = request.messages, request.tools
            action = {
                "id": uuid.uuid4().hex,
                "kind": "model",
                "node": run["node"],
                "status": "ready",
                "snapshot": copy.deepcopy(messages),
                "request": {
                    "messages": copy.deepcopy(messages),
                    "tools": copy.deepcopy(descriptions),
                },
                "context_manifest": manifest,
                "attempts": [],
            }
            if "context_preparation" in context_manifest:
                action["context_preparation"] = copy.deepcopy(
                    context_manifest["context_preparation"]
                )
            if knowledge is not None:
                action["knowledge_references"] = knowledge_refs
            if (
                knowledge is not None
                or self.recall_policy is not None
                or self.recall_planner is not None
            ):
                action["memory_references"] = facts
        provider = components.provider
        if "vision_images" in run and (
            run["plan"]["nodes"][run["node"]].get("include_images") is True
            if is_graph(run)
            else run["node"] == 0
        ):
            from .vision import prepare_vision_messages, vision_prompt

            image_digest = digest(run["vision_images"])
            if existing and action["request"].get("vision_images_digest") != image_digest:
                raise DefinitionMismatch("The original model image input changed")
            action["request"]["vision_images_digest"] = image_digest
            messages = prepare_vision_messages(
                provider, messages, vision_prompt(run["input"]), run["vision_images"]
            )
        from .specialist_approval import validate_specialist_request

        validate_specialist_request(step["name"], run["messages"], messages)
        self._preflight_provider_request(run_id, provider, step["provider"], messages, descriptions)
        await self._validate_model_references(run_id, knowledge, action, memory)
        attempt_id = f"{action['id']}:{len(action['attempts']) + 1}"
        with self.store.transaction():
            run = self._authorized(run_id)
            if run["state"] == "cancelling" or run["state"] in TERMINAL:
                return True
            self._check_release(run)
            if existing is not None:
                action = next(item for item in run["actions"] if item["id"] == action["id"])
            self.store.reserve(run_id, attempt_id, step["model_credits"])
            action["attempts"].append({"id": attempt_id, "status": "executing"})
            action["status"] = "executing"
            if existing is None:
                run["actions"].append(action)
                run["decisions"] += 1
            self._commit(
                run, "model_dispatched", {"action_id": action["id"], "attempt_id": attempt_id}
            )
        dispatch_started = False
        try:
            await self._validate_model_references(run_id, knowledge, action, memory)
            self._preflight_provider_request(
                run_id, provider, step["provider"], messages, descriptions
            )
            self._checkpoint_deadline(run_id)
            current = self._authorized(run_id)
            if current["state"] in TERMINAL or current["state"] == "cancelling":
                self._record_not_dispatched(run_id, action["id"], attempt_id, "cancelled")
                return True
            complete = provider.complete
            dispatch_started = True
            from .local_stream_updates import reporting
            from .model_retry import model_retry_admission
            from .streamed_provider import StreamedModelProvider

            async def admit_retry():
                from .node_coding_projection import original_engine

                self._checkpoint_deadline(run_id)
                state = original_engine(self)._authorized(run_id)["state"]
                if state in TERMINAL or state == "cancelling":
                    raise ValidationError("Original Run closed before model retry")

            with (
                reporting(self, run_id, action["id"], attempt_id, "model"),
                model_retry_admission(admit_retry),
            ):
                try:
                    with invocation_span(
                        self._telemetry,
                        "local",
                        "model",
                        run_id,
                        action["id"],
                        attempt_id,
                        metrics=self._metrics,
                    ):
                        operation = complete(copy.deepcopy(messages), copy.deepcopy(descriptions))
                        if self.interrupt_model_streams and isinstance(
                            provider, StreamedModelProvider
                        ):
                            response = await self._await_model_stream(run_id, operation)
                        else:
                            response = await operation
                except ModelOutputSchemaMismatch as exc:
                    encoded = snapshot_model_rejection(exc)
                else:
                    if not isinstance(response, ModelResponse):
                        raise ValidationError("Model provider must return ModelResponse")
                    encoded = snapshot_model_response(response)
                if self._metrics is not None:
                    self._metrics._record_tokens("local", encoded["usage"])
                self._record_model_response(run_id, action["id"], attempt_id, encoded)
        except Exception as exc:
            if not dispatch_started:
                code = exc.code if isinstance(exc, RalfError) else "validation_error"
                self._record_not_dispatched(run_id, action["id"], attempt_id, code)
                if isinstance(exc, RalfError):
                    raise
                raise ValidationError("Cannot dispatch the pinned model request") from exc
            with self.store.transaction():
                run = self._authorized(run_id)
                action = next(item for item in run["actions"] if item["id"] == action["id"])
                if action.get("received_response") is not None:
                    self.store.emit(
                        run_id, "model_response_processing_error", {"action_id": action["id"]}
                    )
                    return False
                action["status"] = "outcome_unknown"
                action["attempts"][-1]["status"] = "unknown"
                self.store.mark_unknown(attempt_id)
                from .node_coding_projection import original_engine

                original = original_engine(self)._authorized(run_id)
                cause = original.get("error") or {}
                if "local_deadlines" in original and cause.get("code") in {
                    "deadline_exceeded",
                    "approval_expired",
                }:
                    run["error"] = copy.deepcopy(cause)
                    self.store.emit(
                        run_id,
                        "late_model_error",
                        {
                            "action_id": action["id"],
                            "code": exc.code
                            if isinstance(exc, RalfError)
                            else "model_call_unknown",
                        },
                    )
                else:
                    run["error"] = {
                        "code": exc.code if isinstance(exc, RalfError) else "model_call_unknown"
                    }
                if run["state"] not in TERMINAL:
                    run["state"] = (
                        "cancelled"
                        if run["state"] == "cancelling"
                        else "failed"
                        if isinstance(
                            exc, (ValidationError, AuthorizationDenied, DefinitionMismatch)
                        )
                        else "waiting_reconciliation"
                    )
                self._commit(run, "model_attempt_unknown", {"action_id": action["id"]})
            return False
        self._check_provider_release(self._authorized(run_id), provider, step["provider"])
        return self._adopt_model_response(run_id, action["id"])

    async def _await_model_stream(self, run_id, operation):
        from .node_coding_projection import original_engine

        task = asyncio.create_task(operation)
        streams = self._model_streams.setdefault(run_id, set())
        streams.add(task)
        try:
            return await task
        except asyncio.CancelledError as error:
            current = original_engine(self)._authorized(run_id)
            if asyncio.current_task().cancelling() or current["state"] != "cancelling":
                raise
            raise _ModelStreamInterrupted("Cancelled while reading the model stream") from error
        finally:
            streams.remove(task)
            if not streams:
                del self._model_streams[run_id]

    def _check_provider_release(self, run, provider, name):
        self._check_provider_method(provider)
        if self._components(run).provider is not provider:
            raise DefinitionMismatch("The executing model Provider is no longer selected")
        self._check_release(run)
        if digest(self._component_identity(provider, ("complete",), False, "Provider")) != digest(
            self._step_manifest(run)["providers"][name]
        ):
            raise DefinitionMismatch("The executing model Provider differs from this Run")

    def _check_provider_method(self, provider):
        from .binding_artifacts import _same_binding
        from .task_controls import _binding

        current = list(self.providers.values())
        if self.binding_catalog is not None:
            current.extend(
                component
                for (role, _, _), (component, _) in self.binding_catalog._entries.items()
                if role == "provider"
            )
        self._provider_method_pins[:] = [
            entry
            for entry in self._provider_method_pins
            if any(entry[0] is value for value in current)
        ]
        if not any(provider is value for value in current):
            raise DefinitionMismatch("The executing model Provider is no longer configured")
        binding = _binding(provider.complete)
        for owner, expected in self._provider_method_pins:
            if owner is provider:
                if not _same_binding(binding, expected):
                    raise DefinitionMismatch("The live model Provider method changed")
                return
        self._provider_method_pins.append((provider, binding))

    def _preflight_provider_request(self, run_id, provider, name, messages, descriptions):
        """Optional pure validation before reserving or starting a model call."""
        from .ports import is_sync_callable

        self._check_provider_release(self._authorized(run_id), provider, name)
        validate = getattr(provider, "validate_request", None)
        if validate is not None:
            if not is_sync_callable(validate):
                raise ValidationError("Model request validation must be synchronous")
            try:
                self._component_result(
                    validate(copy.deepcopy(messages), copy.deepcopy(descriptions)),
                    type(None),
                    "Model request validation",
                )
            except RalfError:
                raise
            except Exception as exc:
                raise ValidationError("Model request is unsupported by this Provider") from exc
        self._check_provider_release(self._authorized(run_id), provider, name)

    def _record_not_dispatched(self, run_id, action_id, attempt_id, code):
        with self.store.transaction():
            run = self._authorized(run_id)
            action = next(item for item in run["actions"] if item["id"] == action_id)
            action["attempts"][-1]["status"] = "not_dispatched"
            action["status"] = (
                "outcome_unknown"
                if any(attempt["status"] == "unknown" for attempt in action["attempts"])
                else "not_dispatched"
            )
            self.store.settle(attempt_id, 0, {"dispatch": "not_started"})
            self._commit(
                run,
                f"{action['kind']}_dispatch_rejected",
                {"action_id": action_id, "attempt_id": attempt_id, "code": code},
            )

    def _record_tool_observation(self, run_id, action_id, observation, receipt):
        from .stream_reporting import current_end

        self._component_result(observation, EffectObservation, "ToolExecutor")
        result = observation.result
        canonical(result)
        with self.store.transaction():
            run = self._authorized(run_id)
            action = next(item for item in run["actions"] if item["id"] == action_id)
            if action["status"] == "completed":
                self._tool_result(run, action, result, receipt)
                return False
            if "effect_observation" in action:
                known = action["effect_observation"]["result"]
                self.store.emit(
                    run_id,
                    "late_effect_evidence",
                    {
                        "action_id": action_id,
                        "source": receipt["source"],
                        "result_digest": digest(result),
                        "matches_committed_result": digest(result) == digest(known),
                    },
                )
                return True
            action["effect_observation"] = {
                "result": copy.deepcopy(result),
                "receipt": copy.deepcopy(receipt),
            }
            action["status"] = "receipt_received"
            attempt = self._last_dispatched_attempt(action)
            if attempt is not None:
                attempt["status"] = "receipt_received"
            self._commit(
                run,
                "tool_receipt_recorded",
                {
                    "action_id": action_id,
                    "source": receipt["source"],
                    "result_digest": digest(result),
                    **current_end("tool", action_id, receipt.get("attempt_id")),
                },
            )
        return True

    def _adopt_tool_observation(self, run_id, action_id):
        with self.store.transaction():
            run = self._authorized(run_id)
            action = next(item for item in run["actions"] if item["id"] == action_id)
            if action["status"] != "receipt_received":
                return False
            observation = action["effect_observation"]
            committed = self._tool_result(
                run, action, observation["result"], observation["receipt"]
            )
            if committed:
                self._commit(run, "tool_result_committed", {"action_id": action_id})
        return committed

    def _tool_result(self, run, action, result, receipt):
        canonical(result)
        if "delegated_execution" in action:
            from .local_delegated_coding import delegated_stop_settled

            if not delegated_stop_settled(run):
                raise ValidationError(
                    "Delegated tool result requires original stop and fencing evidence"
                )
            if (
                run["state"] in {"cancelling", "cancelled", "failed"}
                or "cancel" in action["delegated_execution"]
            ):
                raise ValidationError("Cancelled delegated ToolAction cannot publish a result")
            action["delegated_execution"]["effect_case"] = "confirmed"
        if action["status"] == "completed":
            # Evidence can arrive from a handler, automatic query and operator
            # concurrently. The first ResultCommit is immutable; later evidence
            # is retained for audit without remerging the model's tool message.
            self.store.emit(
                run["id"],
                "late_effect_evidence",
                {
                    "action_id": action["id"],
                    "source": receipt["source"],
                    "result_digest": digest(result),
                    "matches_committed_result": digest(result) == digest(action["result"]),
                },
            )
            return False
        action["status"] = "completed"
        action["result"] = copy.deepcopy(result)
        action["receipt"] = receipt
        attempt = self._last_dispatched_attempt(action)
        if attempt is not None:
            attempt["status"] = "completed"
            self.store.settle(
                attempt["id"],
                self._step_manifest(run, action["node"])["tools"][action["tool"]]["cost"],
                {"effect": "confirmed"},
            )
        from .tool_output_policy import publish_tool_result

        tool_manifest = self._step_manifest(run, action["node"])["tools"][action["tool"]]
        public, blocked = publish_tool_result(action, tool_manifest, result)
        if blocked:
            if run["state"] not in TERMINAL and run["state"] != "cancelling":
                run["state"], run["error"] = "failed", {"code": "guardrail_rejected"}
                if is_graph(run):
                    node = run["workflow"]["current"]
                    if node is not None:
                        run["workflow"]["nodes"][node]["state"] = "failed"
                self.store.emit(run["id"], "run_failed", run["error"])
            return True
        run["messages"].append(
            {"role": "tool", "tool_call_id": action["call_id"], "content": canonical(public)}
        )
        from .local_session_model_history import record_native_message

        record_native_message(self, run, action)
        return True

    @staticmethod
    def _last_dispatched_attempt(action):
        return next(
            (item for item in reversed(action["attempts"]) if item["status"] != "not_dispatched"),
            None,
        )

    async def _tool(self, run_id, action_id, *, defer_adoption=False):
        self._checkpoint_deadline(run_id)
        run = self._authorized(run_id)
        if run["state"] in TERMINAL or run["state"] == "cancelling":
            return True
        action = next(a for a in run["actions"] if a["id"] == action_id)
        if action["status"] == "completed":
            return True
        if action["status"] == "receipt_received":
            self._adopt_tool_observation(run_id, action_id)
            return True
        from .local_workflow_nodes import execution_component, registered_tool

        tool = registered_tool(self, run, action["node"], action["tool"])
        self._check_release(run)
        tool.validate(action["arguments"])
        if self.policy is not None:
            policy = self.policy
            self._validate_policy(policy)
            decision = policy(self.scope, tool.spec, copy.deepcopy(action["arguments"]))
            if decision is not None:
                if inspect.iscoroutine(decision) or inspect.isgenerator(decision):
                    decision.close()
                raise ValidationError("Synchronous authorization policy must return None")
            self._check_release(self._authorized(run_id))
            run = self._authorized(run_id)
            if run["state"] in TERMINAL or run["state"] == "cancelling":
                return True
            action = next(a for a in run["actions"] if a["id"] == action_id)
            if action["status"] == "completed":
                return True
            if action["status"] == "receipt_received":
                self._adopt_tool_observation(run_id, action_id)
                return True
        if tool.spec.effect != "read_only":
            unresolved = self.store.unresolved_effect(
                self.scope, action["tool"], action["arguments"], action_id
            )
            if unresolved:
                with self.store.transaction():
                    run["state"] = "waiting_reconciliation"
                    run["error"] = {"code": "prior_effect_unknown", **unresolved}
                    self._commit(run, "prior_effect_blocks_write", run["error"])
                return False
        from .user_input import input_tool_policy

        input_policy = input_tool_policy(tool)
        if input_policy is not None:
            if (
                self._step_manifest(run, action["node"])
                .get("user_input_tools", {})
                .get(action["tool"])
                != input_policy.identity
            ):
                raise DefinitionMismatch("Input tool differs from its pinned original policy")
            from .local_user_input import request_tool

            return request_tool(self, run_id, action_id, input_policy)
        from .local_mcp_forms import continuation
        from .mcp_form_checkpoint import MCPFormCheckpoint
        from .tool_approval import requires_tool_approval
        from .tool_sources import execute_mcp_form, mcp_form_config

        manifest = self._step_manifest(run)["tools"][action["tool"]]
        managed_forms = mcp_form_config(manifest["config"]) is not None
        if requires_tool_approval(manifest, action):
            with self.store.transaction():
                action["status"] = "waiting_approval"
                run["state"] = "waiting_approval"
                from .local_deadlines import approval

                approval(self, run, action)
                self._commit(
                    run, "approval_requested", {"action_id": action_id, "digest": action["digest"]}
                )
            from .local_deadlines import start_watch

            start_watch(self, run_id)
            return False
        from .delegated_coding import registered_coding_tool

        if registered_coding_tool(tool) is not None:
            from .local_delegated_coding import tool as coding_tool

            return await coding_tool(self, run_id, action_id)
        previous_attempt = self._last_dispatched_attempt(action)
        context = InvocationContext(
            self.scope,
            run_id,
            action_id,
            previous_attempt["id"] if previous_attempt is not None else "",
            action["effect_key"],
            self.owner,
        )
        executor = execution_component(self, run, action)
        if action["status"] == "outcome_unknown":
            try:
                with invocation_span(
                    self._telemetry,
                    "local",
                    "reconcile",
                    run_id,
                    action_id,
                    context.attempt_id,
                    metrics=self._metrics,
                ):
                    observation = await executor.reconcile(
                        DispatchEnvelope(context, manifest, action["arguments"], action["digest"])
                    )
            except RalfError:
                raise
            except Exception:
                observation = None
            if observation is not None:
                self._component_result(observation, EffectObservation, "ToolExecutor.reconcile")
                self._record_tool_observation(
                    run_id,
                    action_id,
                    observation,
                    {"source": observation.source, "attempt_id": context.attempt_id},
                )
            self._check_executor_release(self._authorized(run_id), executor, action)
            if observation is not None:
                self._adopt_tool_observation(run_id, action_id)
                return True
            current = next(a for a in self._authorized(run_id)["actions"] if a["id"] == action_id)
            if current["status"] == "completed":
                return True
            if managed_forms or tool.spec.effect not in {"read_only", "idempotent_write"}:
                with self.store.transaction():
                    run = self._authorized(run_id)
                    if run["state"] not in TERMINAL and run["state"] != "cancelling":
                        run["state"] = "waiting_reconciliation"
                    self._commit(run, "effect_unknown", {"action_id": action_id})
                return False
        resume = continuation(self, run, action) if managed_forms else None
        attempt_id = (
            previous_attempt["id"]
            if resume is not None
            else f"{action_id}:{len(action['attempts']) + 1}"
        )
        with self.store.transaction():
            run = self._authorized(run_id)
            if run["state"] == "cancelling" or run["state"] in TERMINAL:
                return True
            self._check_release(run)
            action = next(a for a in run["actions"] if a["id"] == action_id)
            # A callback or evidence confirmation may have settled the Action.
            # Reservation must never reopen an immutable ResultCommit.
            if action["status"] == "completed":
                return True
            if action["status"] == "receipt_received":
                self._adopt_tool_observation(run_id, action_id)
                return True
            if resume is None:
                self.store.reserve(run_id, attempt_id, tool.spec.cost)
                action["attempts"].append({"id": attempt_id, "status": "executing"})
            else:
                action["attempts"][-1]["status"] = "executing"
            action["status"] = "executing"
            self._commit(
                run,
                "tool_dispatch_intent" if resume is None else "mcp_form_continuation_intent",
                {
                    "action_id": action_id,
                    "attempt_id": attempt_id,
                    "digest": action["digest"],
                    "effect_key": action["effect_key"],
                },
            )
        context = InvocationContext(
            self.scope, run_id, action_id, attempt_id, action["effect_key"], self.owner
        )
        dispatch_started = resume is not None
        try:
            envelope = DispatchEnvelope(context, manifest, action["arguments"], action["digest"])
            current = self._authorized(run_id)
            self._check_executor_release(current, executor, action)
            self._checkpoint_deadline(run_id)
            current = self._authorized(run_id)
            if current["state"] in TERMINAL or current["state"] == "cancelling":
                if resume is not None:
                    raise ValidationError("Cancelled MCP continuation retains its prior effect")
                self._record_not_dispatched(run_id, action_id, attempt_id, "cancelled")
                return True
            execute = executor.execute
            dispatch_started = True
            from .local_stream_updates import reporting

            with reporting(self, run_id, action_id, attempt_id, "tool"):
                with invocation_span(
                    self._telemetry,
                    "local",
                    "tool",
                    run_id,
                    action_id,
                    attempt_id,
                    metrics=self._metrics,
                ):
                    observation = (
                        await execute_mcp_form(executor, envelope, *(resume or (None, None)))
                        if managed_forms
                        else await execute(envelope)
                    )
                if managed_forms and type(observation) is MCPFormCheckpoint:
                    from .local_mcp_forms import adopt

                    self._check_executor_release(self._authorized(run_id), executor, action)
                    adopt(self, run_id, context, observation)
                    return False
                self._component_result(observation, EffectObservation, "ToolExecutor.execute")
                self._record_tool_observation(
                    run_id,
                    action_id,
                    observation,
                    {"source": observation.source, "attempt_id": attempt_id},
                )
            self._check_executor_release(self._authorized(run_id), executor, action)
            if not defer_adoption:
                self._adopt_tool_observation(run_id, action_id)
            return True
        except (Exception, asyncio.CancelledError) as exc:
            if isinstance(exc, asyncio.CancelledError) and not defer_adoption:
                raise
            if not dispatch_started:
                code = exc.code if isinstance(exc, RalfError) else "validation_error"
                self._record_not_dispatched(run_id, action_id, attempt_id, code)
                if isinstance(exc, RalfError):
                    raise
                raise ValidationError("Cannot dispatch the pinned tool request") from exc
            with self.store.transaction():
                run = self._authorized(run_id)
                action = next(a for a in run["actions"] if a["id"] == action_id)
                if action["status"] == "completed":
                    self.store.emit(
                        run_id,
                        "late_effect_error",
                        {"action_id": action_id, "attempt_id": attempt_id},
                    )
                    return False
                if action["status"] == "receipt_received":
                    self.store.emit(
                        run_id,
                        "tool_receipt_processing_error",
                        {"action_id": action_id, "attempt_id": attempt_id},
                    )
                    raise
                action["status"] = "outcome_unknown"
                action["attempts"][-1]["status"] = "unknown"
                self.store.mark_unknown(attempt_id)
                if not defer_adoption and run["state"] not in TERMINAL:
                    run["state"] = (
                        "cancelled" if run["state"] == "cancelling" else "waiting_reconciliation"
                    )
                self._commit(run, "effect_unknown", {"action_id": action_id})
            return False

    def _check_executor_release(self, run, executor, action=None):
        self._check_release(run)
        from .workflow_executors import is_alias

        if action is not None and is_alias(action["tool"]):
            from .local_workflow_nodes import execution_component

            current = execution_component(self, run, action)
            if executor is not current:
                raise DefinitionMismatch("The executing Workflow node adapter changed")
            return
        if digest(
            self._component_identity(executor, ("execute", "reconcile"), False, "Executor")
        ) != digest(self._step_manifest(run)["tool_executor"]):
            raise DefinitionMismatch("The executing ToolExecutor differs from this Run")
