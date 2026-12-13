"""Local task hosting and resource lifecycle, with observation-only waiters."""

import asyncio
import math
import time
from dataclasses import dataclass

from .agent_harness import AgentHarness
from .agent_run import ControlWaitResult, RunRef, WaitResult
from .engine import LocalEngine
from .errors import (
    AuthorizationDenied,
    CloseIncomplete,
    DefinitionMismatch,
    RuntimeClosed,
    ValidationError,
)
from .ports import is_sync_callable
from .run_supervisor import PAUSED, TERMINAL, RunTaskSupervisor
from .runtime_lifecycle import RuntimeInstance
from .runtime_metrics import metrics_option
from .types import RUN_INTERACTION_CLOSED_STATES, digest
from .workflow_checkpoint import WorkflowCheckpoint
from .workflow_fork import USE_SOURCE_INPUT
from .workflow_node_checkpoint import WorkflowNodeCheckpoint
from .workflow_plan_revision import WorkflowPlanRevision
from .workflow_progress import WorkflowProgress


def seconds(value, label):
    try:
        valid = type(value) in {int, float} and math.isfinite(value) and value >= 0
    except OverflowError:
        valid = False
    if not valid:
        raise ValidationError(f"{label} must be finite non-negative seconds")
    return value


def _validate_wait_options(wait_timeout, terminal_only):
    if type(terminal_only) is not bool:
        raise ValidationError("terminal_only must be bool")
    return None if wait_timeout is None else seconds(wait_timeout, "Wait timeout")


@dataclass(frozen=True)
class CloseReport:
    state: str
    parked: tuple[RunRef, ...]
    owned: bool


class Runtime:
    def __init__(
        self,
        engine,
        *,
        owned=False,
        authority_locator=None,
        close_timeout=30,
        close_policy="drain",
        metrics=None,
    ):
        local = engine._engine if isinstance(engine, RuntimeInstance) else engine
        if not isinstance(local, LocalEngine) or type(owned) is not bool:
            raise ValidationError(
                "H2a Runtime requires a Local execution authority and explicit ownership"
            )
        if close_policy not in {"drain", "cancel"}:
            raise ValidationError(
                "Local close policy supports drain/cancel; handoff is unsupported"
            )
        self._metrics = (
            getattr(local, "_metrics", None) if metrics is None else metrics_option(metrics)
        )
        self._engine, self._owned = engine, owned
        backend = getattr(local.store, "backend_id", None)
        if authority_locator is None and not isinstance(backend, str):
            raise ValidationError(
                "Custom execution stores require a stable opaque authority locator"
            )
        self._authority_locator = (
            "local-" + digest(["local-facade", backend])
            if authority_locator is None
            else authority_locator
        )
        # Validate the locator before any business acceptance.
        RunRef(
            self.authority_locator,
            local.scope.workspace,
            local.scope.principal,
            "preflight",
            "0" * 64,
        )
        self._scope, self._local = local.scope, local
        self.close_timeout, self.close_policy = (
            seconds(close_timeout, "Close timeout"),
            close_policy,
        )
        self.state, self._loop = "open", None
        self._close_authority, self._close_stage = "local", "unknown"
        self._supervisor = RunTaskSupervisor(engine, unresolved=self._pending_controls)
        self._close_task, self.close_report = None, None
        self._drained = False

    @property
    def engine(self):
        return self._engine

    @property
    def owned(self):
        return self._owned

    @property
    def scope(self):
        return self._scope

    @property
    def authority_locator(self):
        return self._authority_locator

    def _check(self, *, accepting=False):
        if self.state == "closed" or accepting and self.state != "open":
            raise RuntimeClosed("Runtime is closed or no longer accepting work")
        if self._local.scope != self._scope:
            raise DefinitionMismatch("The hosted execution Scope changed")
        if isinstance(self.engine, RuntimeInstance):
            # Refuse before binding this facade or accepting intent on a loop
            # that cannot use or clean up its already-created async resources.
            self.engine._context._check_loop()
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif loop is not self._loop:
            raise ValidationError("Runtime must use its hosting event loop")

    @property
    def capabilities(self):
        store = self._local.store
        sessions = is_sync_callable(getattr(store, "create_session_admission", None))
        version = getattr(store, "session_admission_version", 1)
        composite = sessions and type(version) is int and version in {2, 3, 4, 5}
        namespaces = sessions and type(version) is int and version in {3, 4, 5}
        remote = sessions and type(version) is int and version in {4, 5}
        return {
            "schema_version": 1,
            "local_hosting": True,
            "observation_only_wait": True,
            "shared_sessions": sessions,
            "durable_turns": sessions,
            "session_definitions": (
                ["agent", "sequence"] + (["graph", "team", "dynamic"] if composite else [])
                if sessions
                else []
            ),
            "session_storage": "colocated-sqlite" if sessions else None,
            "conversation_namespaces": namespaces,
            "remote_session_definitions": ["agent", "sequence"]
            + (["graph", "team", "dynamic"] if version == 5 else [])
            if remote
            else [],
            "queue": False,
            "deadline": self._local._deadline_store_pin is not None,
            "handoff": False,
            "temporal_facade": False,
        }

    async def root_capacity(self):
        """Observe this Scope's original root admission slots."""
        self._check()
        return self._report_root_capacity(self.engine.root_capacity())

    def _report_root_capacity(self, view):
        if self._metrics is not None and view is not None:
            self._metrics._report_capacity(self._close_authority, view)
        return view

    async def sample_run_metrics(self, references):
        """Read the supplied Runs once each and report a snapshot for this cohort."""
        self._check()
        unique = {}
        for ref in references:
            if not isinstance(ref, RunRef):
                raise ValidationError("Run metric samples require immutable RunRef values")
            unique[ref] = None
        observations = [await self._aobserve(ref, "timing") for ref in unique]
        if self._metrics is not None:
            self._metrics._report_cohort(self._close_authority, observations)
        return tuple(observations)

    @property
    def hosting_status(self):
        self._check()
        return self._supervisor.status

    @classmethod
    def from_profile(cls, profile, db_path, *, builder=None, scope=None, metrics=None, **options):
        from .runtime_builder import RuntimeBuilder

        cls._profile_options(options)
        assembly_options = {"scope": scope}
        if metrics is not None:
            assembly_options["metrics"] = metrics_option(metrics)
        if builder is None:
            builder = RuntimeBuilder()
        built = builder.build(profile, db_path, **assembly_options)
        try:
            return cls(built, owned=True, **options)
        except BaseException as error:
            try:
                built.close()
            except BaseException:
                from .runtime_builder import RuntimeBuildError

                raise RuntimeBuildError(built) from error
            raise

    @classmethod
    def from_temporal(cls, engine, **options):
        from .temporal_agent_runtime import TemporalClientRuntime

        return TemporalClientRuntime(engine, **options)

    @classmethod
    async def afrom_profile(
        cls, profile, db_path, *, builder=None, scope=None, metrics=None, **options
    ):
        from .runtime_builder import RuntimeBuilder

        cls._profile_options(options)
        assembly_options = {"scope": scope}
        if metrics is not None:
            assembly_options["metrics"] = metrics_option(metrics)
        if builder is None:
            builder = RuntimeBuilder()
        built = await builder.abuild(profile, db_path, **assembly_options)
        try:
            return cls(built, owned=True, **options)
        except BaseException as error:
            try:
                await built.aclose()
            except BaseException:
                from .runtime_builder import RuntimeBuildError

                raise RuntimeBuildError(built) from error
            raise

    @staticmethod
    def _profile_options(options):
        if set(options) - {"authority_locator", "close_timeout", "close_policy"}:
            raise ValidationError("Unknown Runtime profile options")
        seconds(options.get("close_timeout", 30), "Close timeout")
        if options.get("close_policy", "drain") not in {"drain", "cancel"}:
            raise ValidationError("Unsupported Local close policy")
        locator = options.get("authority_locator")
        if locator is not None:
            RunRef(locator, "default", "local-owner", "preflight", "0" * 64)

    def _session_authority(self):
        from .local_sessions import LocalSessionAuthority

        if not hasattr(self, "_session_host"):
            self._session_host = LocalSessionAuthority(
                self._local,
                self.authority_locator,
                hosting=lambda run_id: (
                    run_id in self._supervisor.tasks and not self._supervisor.tasks[run_id].done()
                ),
            )
        return self._session_host

    async def open_session(self, harness, session_id, *, command_id, **options):
        from .agent_session import AgentSession
        from .session_types import SessionRef

        self._check(accepting=True)
        receipt = self._session_authority().open(
            harness, session_id, command_id=command_id, **options
        )
        ref = SessionRef.from_dict(receipt.outcome["session_ref"])
        self._session_authority().validate(ref)
        return AgentSession(self, ref, receipt=receipt)

    def attach_session(self, ref):
        from .agent_session import AgentSession

        self._check()
        if self._drained:
            raise RuntimeClosed("Execution resources are closing")
        self._session_authority().validate(ref)
        return AgentSession(self, ref)

    def create_agent(self, definition):
        from .agent import Agent

        if self.state != "open":
            raise RuntimeClosed("Runtime is not accepting new Agent entries")
        return Agent(runtime=self, definition=definition)

    def reference(self, run_id):
        self._check()
        info = self.engine.diagnostics(run_id)
        return RunRef(
            self.authority_locator,
            self.scope.workspace,
            self.scope.principal,
            run_id,
            info.release_digest,
        )

    def _validate_reference(self, ref):
        self._check()
        if self._drained:
            raise RuntimeClosed(
                "Execution resources are closing; retry cleanup or explicitly reconnect"
            )
        if not isinstance(ref, RunRef):
            raise ValidationError("Attach requires an immutable RunRef")
        if (ref.workspace, ref.principal) != (self.scope.workspace, self.scope.principal):
            raise AuthorizationDenied("RunRef belongs to another trusted Scope")
        if ref.authority_locator != self.authority_locator:
            raise DefinitionMismatch("RunRef differs from the original authority or release")

    def _validate(self, ref):
        self._validate_reference(ref)
        if self.engine.diagnostics(ref.run_id).release_digest != ref.release_digest:
            raise DefinitionMismatch("RunRef differs from the original authority or release")

    def attach(self, ref):
        self._validate(ref)
        return AgentRun(self, ref)

    async def areference(self, run_id):
        return self.reference(run_id)

    async def aattach(self, ref):
        return self.attach(ref)

    async def _aobserve(self, ref, kind, **options):
        if kind in {"workflow_progress", "plan_revision", "plan_checkpoint", "node_checkpoint"}:
            self._validate_reference(ref)
            return getattr(self.engine, kind)(
                ref.run_id, release_digest=ref.release_digest, **options
            )
        self._validate(ref)
        return getattr(self.engine, kind)(ref.run_id, **options)

    async def _apending(self, ref, *, for_control_wait=False):
        return self._pending_controls(ref, for_control_wait=for_control_wait)

    async def _afailure_trace(self, ref):
        from .run_failure import failure_trace

        async def read_child(parent, _info, call):
            run_id = call["run_id"]
            if self.engine.parent_run_id(run_id) != parent:
                raise DefinitionMismatch("Failed child does not belong to its observed parent")
            return self.engine.diagnostics(run_id)

        return await failure_trace(ref, await self._aobserve(ref, "diagnostics"), read_child)

    async def _await_root(self, ref):
        return self._root_reference(ref)

    def _check_wait_errors(self, ref, root):
        self._supervisor.check_error(ref.run_id)
        self._supervisor.check_error(root.run_id)

    async def _acontrol(self, ref, method, *args, **kwargs):
        self._validate(ref)
        root = self._root_reference(ref)
        receipt = getattr(self.engine, method)(ref.run_id, *args, **kwargs)
        if method != "send_input" or receipt.apply_state == "applied":
            self._supervisor.start(root)
        return receipt

    def _root_reference(self, ref):
        seen = set()
        while ref.run_id not in seen:
            seen.add(ref.run_id)
            parent = self.engine.parent_run_id(ref.run_id)
            if parent is None:
                return ref
            if len(seen) > 16:
                break
            ref = self.reference(parent)
        raise DefinitionMismatch("Managed parent references are cyclic or exceed depth")

    def _pending_controls(self, ref, *, for_control_wait=False):
        pending, todo, seen = [], [(ref, False)], set()
        while todo:
            owner, closed = todo.pop()
            if owner.run_id in seen or len(seen) >= 4096:
                raise DefinitionMismatch("Managed controls exceed bounded ownership traversal")
            seen.add(owner.run_id)
            self._validate(owner)
            info = self.engine.diagnostics(owner.run_id)
            closed = closed or info.snapshot.state in RUN_INTERACTION_CLOSED_STATES
            from .remote_session_saves import pending_remote_saves

            pending.extend(
                {"ref": owner.to_dict(), **item}
                for item in pending_remote_saves(self._local, self._local._authorized(owner.run_id))
            )
            from .local_session_model_history import pending_native_saves

            pending.extend(
                {"ref": owner.to_dict(), **item}
                for item in pending_native_saves(self._local._authorized(owner.run_id))
            )
            for stage in self._local.memory_stages(owner.run_id):
                if stage["status"] in {"proposing", "prepared", "outcome_unknown"}:
                    pending.append(
                        {
                            "kind": "auxiliary",
                            "source": "memory",
                            "node": stage["node"],
                            "status": stage["status"],
                            "ref": owner.to_dict(),
                        }
                    )
            for stage in self._local.context_stages(owner.run_id):
                if stage["status"] in {
                    "prepared",
                    "executing",
                    "response_received",
                    "outcome_unknown",
                }:
                    pending.append(
                        {
                            "kind": "auxiliary",
                            "source": "context",
                            "node": stage["node"],
                            "status": stage["status"],
                            "ref": owner.to_dict(),
                        }
                    )
            from .control_discovery import snapshot_inputs

            if not closed:
                pending.extend(
                    {"ref": owner.to_dict(), **question}
                    for question in snapshot_inputs(
                        info.snapshot, self.scope, release_digest=owner.release_digest
                    )
                )
                pending.extend(
                    {"kind": "approval", "ref": owner.to_dict(), **action}
                    for action in info.snapshot.pending
                    if action.get("kind") != "input"
                )
            checking_effects = (
                for_control_wait
                and info.snapshot.state == "running"
                and owner.run_id in self._local._active
            )
            for action in info.snapshot.actions:
                if (
                    not checking_effects
                    and action["kind"] == "tool"
                    and action["status"] == "outcome_unknown"
                ):
                    pending.append(
                        {
                            "kind": "reconciliation",
                            "ref": owner.to_dict(),
                            "action_id": action["id"],
                            "digest": action["digest"],
                        }
                    )
            for child in (info.workflow or {}).get("children", []):
                todo.append((self.reference(child["run_id"]), closed))
        return pending

    def _record_stream_release(self, definition):
        from .local_parallel_reads import publish_sequence
        from .record_stream import RECORD_STREAM_KINDS
        from .spec_codec import agent_steps

        self._check(accepting=True)
        declared = definition.to_dict()
        manifest = self.engine._orchestration.manifest(declared)
        if manifest["orchestration"]["planner"].get("kind") not in RECORD_STREAM_KINDS:
            raise ValidationError("Continuation requires a registered record stream policy")
        publish_sequence(self.engine, manifest, declared)
        return digest(
            {
                "definition": {**declared, "steps": agent_steps(declared)},
                "manifest": manifest,
            }
        )

    async def submit(
        self,
        harness,
        input,
        *,
        command_id,
        budget=32,
        session_id=None,
        deadline_at=None,
        queue=False,
        _expected_release_digest=None,
    ):
        self._check(accepting=True)
        if session_id is not None or queue is not False:
            raise ValidationError(
                "H2a supports stateless Local runs; Session/Turn/queue are unsupported"
            )
        harness = harness if isinstance(harness, AgentHarness) else AgentHarness(harness)
        options = {} if deadline_at is None else {"deadline_at": deadline_at}
        if _expected_release_digest is not None:
            options["_expected_release_digest"] = _expected_release_digest
        receipt = self.engine.submit(
            harness.definition, input, command_id=command_id, budget=budget, **options
        )
        ref = self.reference(receipt.run_id)
        self._supervisor.start(ref)
        return AgentRun(self, ref, receipt=receipt.receipt)

    async def resume(self, ref):
        self._validate(ref)
        self._supervisor.start(self._root_reference(ref))
        return AgentRun(self, ref)

    async def _afork_from_checkpoint(self, ref, node_id, **options):
        self._check(accepting=True)
        self._validate_reference(ref)
        handle = self.engine.fork_from_checkpoint(
            ref.run_id, node_id, release_digest=ref.release_digest, **options
        )
        branch = self.reference(handle.run_id)
        turn = None
        if "turn" in handle.receipt.outcome:
            from .session_types import TurnAdmission

            turn = TurnAdmission.from_dict(handle.receipt.outcome["turn"])
            if turn.run != branch:
                raise DefinitionMismatch("Branch receipt differs from its original Turn")
        self._supervisor.start(branch)
        return AgentRun(self, branch, receipt=handle.receipt, turn=turn)

    async def __aenter__(self):
        self._check(accepting=True)
        return self

    async def __aexit__(self, kind, error, trace):
        try:
            await self.aclose()
        except BaseException as closing:
            if error is None:
                raise
            error.add_note("Runtime close is incomplete; retain the Runtime and retry aclose")
            raise error.with_traceback(trace) from closing

    async def _shutdown(self):
        try:
            if not self._drained:
                if self.close_policy == "cancel":
                    for ref in tuple(self._supervisor.refs.values()):
                        self.engine.cancel(
                            ref.run_id, command_id="facade-close-cancel:" + ref.run_id
                        )
                        self._supervisor.start(ref)
                self._close_stage = "run_drain"
                await self._supervisor.drain()
                self._drained = True
            parked = tuple(self._supervisor.refs.values())
            if self.owned:
                self._close_stage = "authority_close"
                if isinstance(self.engine, RuntimeInstance):
                    await self.engine.aclose()
                else:
                    self.engine.close()
            self.close_report = CloseReport("closed", parked, self.owned)
            self.state = "closed"
            self._supervisor.refs.clear()
            return self.close_report
        except BaseException:
            self.state = "close_failed"
            raise

    def _preflight_close(self, *, close_timeout=None):
        if self.state == "closed":
            return None
        timeout = seconds(
            self.close_timeout if close_timeout is None else close_timeout, "Close timeout"
        )
        self._check()
        if isinstance(self.engine, RuntimeInstance):
            self.engine._context._check_cleanup_origin()
        return timeout

    async def aclose(self, *, close_timeout=None):
        if self.state == "closed":
            return self.close_report
        timeout = self._preflight_close(close_timeout=close_timeout)
        return await self._close_resources(close_timeout=timeout)

    async def _close_resources(self, *, close_timeout=None):
        """Drain retained work after the owning lifecycle validates its origin."""
        if self.state == "closed":
            return self.close_report
        timeout = (
            self.close_timeout if close_timeout is None else seconds(close_timeout, "Close timeout")
        )
        if self._close_task is None or self._close_task.done():
            if self._close_task is not None and not self._close_task.cancelled():
                self._close_task.exception()
            self.state = "quiescing"
            self._close_task = asyncio.create_task(self._shutdown())
            self._close_task.add_done_callback(
                lambda task: None if task.cancelled() else task.exception()
            )
        try:
            return await asyncio.wait_for(asyncio.shield(self._close_task), timeout=timeout)
        except Exception as exc:
            from .close_diagnostics import enrich_close_diagnostics

            report = CloseReport(self.state, tuple(self._supervisor.refs.values()), self.owned)
            error = CloseIncomplete(
                report, diagnostics=exc.diagnostics if isinstance(exc, CloseIncomplete) else None
            )
            stage = self._close_stage
            blockers = {}
            if stage in {"run_drain", "rpc_drain"}:
                blockers["run" if stage == "run_drain" else "rpc"] = len(self._supervisor.tasks)
            if (
                stage == "authority_close"
                and isinstance(self.engine, RuntimeInstance)
                and self.engine._engine_closed
            ):
                stage = "resource_close"
                blockers["resource"] = len(self.engine._context._resources)
            enrich_close_diagnostics(
                error,
                authority=self._close_authority,
                stage=stage,
                ownership="owned" if self.owned else "borrowed",
                blockers=blockers,
            )
            raise error from exc


class _RunEventSource:
    """Borrow one fixed reference; every observation keeps Runtime validation."""

    def __init__(self, runtime, ref):
        self._runtime, self._ref = runtime, ref

    @property
    def scope(self):
        # The subscription rechecks this even before buffered delivery, so
        # closing the Runtime also closes access to already-buffered records.
        self._runtime._check()
        if self._runtime._drained:
            raise RuntimeClosed("Execution resources are closing; retry cleanup or reconnect")
        return self._runtime.scope

    async def status(self, run_id):
        if run_id != self._ref.run_id:
            raise AuthorizationDenied("Event observation belongs to another Run")
        return await self._runtime._aobserve(self._ref, "status")

    async def diagnostics(self, run_id):
        if run_id != self._ref.run_id:
            raise AuthorizationDenied("Event observation belongs to another Run")
        return await self._runtime._aobserve(self._ref, "diagnostics")

    async def events(self, run_id, *, after=0, limit=1000):
        if run_id != self._ref.run_id:
            raise AuthorizationDenied("Event observation belongs to another Run")
        return await self._runtime._aobserve(self._ref, "events", after=after, limit=limit)


class AgentRun:
    def __init__(self, runtime, ref, *, receipt=None, turn=None):
        self._runtime, self.ref, self.receipt, self.turn = runtime, ref, receipt, turn
        self._input_wait_supported = None

    async def status(self):
        return await self._runtime._aobserve(self.ref, "status")

    async def timing(self):
        """Read acceptance and first terminal timestamps, when available."""
        return await self._runtime._aobserve(self.ref, "timing")

    async def events(self, *, after=0, limit=1000):
        return await self._runtime._aobserve(self.ref, "events", after=after, limit=limit)

    def subscribe_events(
        self,
        *,
        after=0,
        page_size=100,
        follow=True,
        poll_interval=0.1,
        read_timeout=30,
        max_events=None,
    ):
        """Observe committed events; closing/cancelling never cancels the Run."""
        from .event_stream import RunEventSubscription

        return RunEventSubscription(
            _RunEventSource(self._runtime, self.ref),
            self.ref.run_id,
            after=after,
            page_size=page_size,
            follow=follow,
            poll_interval=poll_interval,
            read_timeout=read_timeout,
            max_events=max_events,
        )

    async def diagnostics(self):
        return await self._runtime._aobserve(self.ref, "diagnostics")

    async def workflow_progress(self) -> WorkflowProgress | None:
        """Read the current adopted graph and original node owners."""
        return await self._runtime._aobserve(self.ref, "workflow_progress")

    async def plan_revision(self, revision: int | None = None) -> WorkflowPlanRevision | None:
        """Read the latest or a numbered adopted dynamic DAG topology."""
        return await self._runtime._aobserve(self.ref, "plan_revision", revision=revision)

    async def plan_checkpoint(self, revision: int | None = None) -> WorkflowCheckpoint | None:
        """Read the latest or a retained numbered DAG state checkpoint."""
        return await self._runtime._aobserve(self.ref, "plan_checkpoint", revision=revision)

    async def node_checkpoint(
        self, node_id: str, *, plan_revision: int | None = None
    ) -> WorkflowNodeCheckpoint:
        """Read a node's original adoption. Dynamic DAGs require the event's plan revision."""
        return await self._runtime._aobserve(
            self.ref, "node_checkpoint", node_id=node_id, plan_revision=plan_revision
        )

    async def fork_from_checkpoint(
        self,
        node_id: str,
        *,
        command_id: str,
        input=USE_SOURCE_INPUT,
        budget: int = 32,
        plan_revision: int | None = None,
        session_id: str | None = None,
    ) -> "AgentRun":
        """Start a graph branch, with a fresh Session ID for a Local Session Turn."""
        fork = getattr(self._runtime, "_afork_from_checkpoint", None)
        if fork is None:
            raise ValidationError(
                "The current execution authority does not support checkpoint forks"
            )
        options = {} if plan_revision is None else {"plan_revision": plan_revision}
        if session_id is not None:
            options["session_id"] = session_id
        return await fork(
            self.ref, node_id, command_id=command_id, input=input, budget=budget, **options
        )

    async def failure_trace(self):
        """Observe the original failed Run path and rejected approval identities."""
        return await self._runtime._afailure_trace(self.ref)

    async def parent_completion(self):
        """Inspect original verification revisions and verdicts without waking the Run."""
        return await self._runtime._aobserve(self.ref, "parent_completion")

    async def coding_status(self):
        """Read the Local Codex Action's display-only progress and stop evidence."""
        from .coding_view import coding_status

        details = await self.diagnostics()
        return coding_status(details.snapshot, details.manifest)

    def stream_updates(self, **options):
        """Typed run facts and marked deltas over the original resumable cursor."""
        from .stream_updates import AgentStreamSubscription

        return AgentStreamSubscription(self.subscribe_events(**options))

    def stream_tree_updates(self, *, stop_on_control=False, **options):
        """Observe the Run tree with an optional pause at actionable controls."""
        from .run_tree_stream import RunTreeSubscription

        if type(stop_on_control) is not bool:
            raise ValidationError("Run tree stop_on_control must be boolean")

        async def observe_control():
            snapshot = await self.status()
            observed_at = time.time()
            if snapshot.state in TERMINAL:
                return self._wait_result(snapshot, "state_reached", observed_at, ())
            controls = await self._actionable_controls()
            reason = "control_available" if controls else "observation_timeout"
            return self._wait_result(snapshot, reason, observed_at, controls)

        return RunTreeSubscription(
            self.ref,
            read_reference=self._runtime.areference,
            event_source=lambda ref: _RunEventSource(self._runtime, ref),
            observe_control=observe_control if stop_on_control else None,
            **options,
        )

    async def context_stages(self):
        """Read original-authority context evidence without starting execution."""
        return await self._runtime._aobserve(self.ref, "context_stages")

    async def memory_stages(self):
        """Local auxiliary receipts; explicit resume inspects unknown memory evidence."""
        return await self._runtime._aobserve(self.ref, "memory_stages")

    async def context_artifacts(self):
        """Local artifact intent and receipts; observation performs no artifact I/O."""
        return await self._runtime._aobserve(self.ref, "context_artifacts")

    async def pending(self):
        return await self._runtime._apending(self.ref)

    async def _input_available(self):
        if self._input_wait_supported is None:
            info = await self._runtime._aobserve(self.ref, "diagnostics")
            self._input_wait_supported = info.manifest.get("user_input_protocol") == 1
        if not self._input_wait_supported:
            return False
        return any(item["kind"] == "input" for item in await self.pending())

    async def wait(self, *, wait_timeout=None, terminal_only=False):
        timeout = _validate_wait_options(wait_timeout, terminal_only)
        return await self._observe_wait(self._wait(timeout, terminal_only))

    async def wait_for_control(self, *, wait_timeout=None):
        """Observe actionable controls or a terminal Run without waking execution."""
        timeout = _validate_wait_options(wait_timeout, False)
        return await self._observe_wait(self._wait(timeout, False, for_control=True))

    async def _actionable_controls(self):
        return tuple(
            item
            for item in await self._runtime._apending(self.ref, for_control_wait=True)
            if item["kind"] in {"approval", "coding_file_approval", "input"}
            or (item["kind"] == "reconciliation" and "action_id" in item)
        )

    async def _observe_wait(self, operation):
        metrics = getattr(self._runtime, "_metrics", None)
        if metrics is None:
            return await operation
        return await metrics._wait(self._runtime._close_authority, operation)

    def _wait_result(self, snapshot, reason, observed_at, controls=None):
        args = self.ref, snapshot, reason, observed_at
        return WaitResult(*args) if controls is None else ControlWaitResult(*args, controls)

    async def _wait(self, wait_seconds, terminal_only, *, for_control=False):
        loop = asyncio.get_running_loop()
        deadline = None if wait_seconds is None else loop.time() + wait_seconds
        root = await self._runtime._await_root(self.ref)
        empty = () if for_control else None
        while True:
            snapshot = await self.status()
            observed_at = time.time()
            if snapshot.state in TERMINAL:
                return self._wait_result(snapshot, "state_reached", observed_at, empty)
            self._runtime._check_wait_errors(self.ref, root)
            if for_control:
                controls = await self._actionable_controls()
                if controls:
                    self._runtime._check_wait_errors(self.ref, root)
                    return self._wait_result(snapshot, "control_available", observed_at, controls)
            elif not terminal_only:
                if snapshot.state in PAUSED:
                    return self._wait_result(snapshot, "state_reached", observed_at)
                if any(item.get("kind") == "coding_file_approval" for item in snapshot.pending):
                    return self._wait_result(snapshot, "control_available", observed_at)
                if await self._input_available():
                    self._runtime._check_wait_errors(self.ref, root)
                    return self._wait_result(snapshot, "control_available", observed_at)
            if deadline is not None and loop.time() >= deadline:
                return self._wait_result(snapshot, "observation_timeout", observed_at, empty)
            await asyncio.sleep(
                0.01 if deadline is None else min(0.01, max(0, deadline - loop.time()))
            )

    async def resume(self):
        return await self._runtime.resume(self.ref)

    async def _control(self, method, *args, **kwargs):
        return await self._runtime._acontrol(self.ref, method, *args, **kwargs)

    async def approve(self, action_id, target_digest, *, command_id, approved=True):
        return await self._control(
            "approve", action_id, target_digest, command_id=command_id, approved=approved
        )

    async def cancel(self, *, command_id):
        return await self._control("cancel", command_id=command_id)

    async def send_input(
        self, pending_id, target_digest, value, *, command_id, expected_state_revision=None
    ):
        return await self._control(
            "send_input",
            pending_id,
            target_digest,
            value,
            command_id=command_id,
            expected_state_revision=expected_state_revision,
        )

    async def patch_plan(self, proposal, *, expected_plan_revision: int, command_id: str):
        """Patch pending nodes of the original dynamic DAG using its current revision."""
        from .dag_planning import DAGProposal

        if not isinstance(proposal, DAGProposal):
            raise ValidationError("DAG patch requires a DAGProposal")
        return await self._control(
            "patch_plan",
            proposal,
            expected_plan_revision=expected_plan_revision,
            command_id=command_id,
        )

    async def reconcile(self, action_id, result, *, command_id):
        return await self._control("reconcile", action_id, result, command_id=command_id)
