"""Temporal-only startup that seals a source read before running the original scheduler."""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

from .temporal_parent_workflow import TemporalParentWorkflow

with workflow.unsafe.imports_passed_through():
    from . import temporal_session_checkpoint_fork as session_fork
    from .errors import DefinitionMismatch, RalfError
    from .temporal_bindings import request_release_digest
    from .temporal_deployment_checkpoint_fork import MARKER, PUBLIC_WORKFLOW
    from .temporal_deployment_checkpoint_fork import validate_request as validate_public_fork
    from .temporal_graph_fork import (
        ACTIVITY,
        DAG_WORKFLOW,
        WORKFLOW,
        branch_request,
        decode_source,
        require_release,
    )
    from .temporal_parent_state import TemporalParentState
    from .types import RUN_TERMINAL_STATES, digest
    from .workflow_fork import reused_dag_results


@workflow.defn(name=WORKFLOW)
class TemporalGraphForkWorkflow(TemporalParentWorkflow):
    source_kind = "graph"
    public_fork = False

    @workflow.init
    def __init__(self, accepted: dict):
        super().__init__(accepted)
        self._initialize_fork(accepted)

    def _initialize_fork(self, accepted):
        self.fork = (
            validate_public_fork(self.state.request, self.state.manifest)
            if self.public_fork
            else accepted["fork"]
        )
        self.fork_provenance = None
        self.command_id = accepted["command_id"]
        # Coding composition verifies the canonical release against its actual
        # request. Its fork identity is already part of that admitted request.
        if self.state.manifest.get("deployment_admission_protocol", {}).get("version") != 3:
            self.state.release_digest = digest(
                {"base_release": self.state.release_digest, "graph_fork": self.fork}
            )
            self.state.event_log[0]["data"]["release_digest"] = self.state.release_digest
        if not self.public_fork:
            self.state.receipts[self.command_id] = self.state._receipt(
                self.command_id, "fork_graph", {"state_revision": 0}
            )

    async def _adopt_source(self, activity_timeout):
        state = self.state
        require_release(state.manifest)
        expected_run_id = (
            state.deployment_admission["root"]["run_id"]
            if self.public_fork
            else "ralf-temporal-" + digest([state.scope, self.command_id])
        )
        if (
            workflow.info().parent is not None
            or state.kind != self.source_kind
            or state.run_id != expected_run_id
            or (self.public_fork and state.deployment_receipt is None)
        ):
            raise DefinitionMismatch("Graph branch requires its original scoped Workflow identity")
        response = await workflow.execute_activity(
            ACTIVITY,
            {"scope": state.scope, "manifest": state.manifest, "fork": self.fork},
            start_to_close_timeout=activity_timeout,
            schedule_to_close_timeout=activity_timeout * 2,
            retry_policy=RetryPolicy(maximum_attempts=2),
            activity_id="original-graph-checkpoint",
        )
        if state.state in RUN_TERMINAL_STATES:
            return
        if self.source_kind == "dynamic" and type(response) is bytes:
            source = decode_source(response, self.fork["intent"]["source"]["plan_revision"])
        elif response["ok"]:
            source = response["source"]
        else:
            state.state, state.error = "failed", {"code": response["code"]}
            state._emit("run_failed", state.error)
            return
        provenance = source["provenance"]
        request = branch_request(source, self.fork["intent"])
        if self.public_fork:
            request[MARKER] = self.fork
        if (
            digest(source) != self.fork["digest"]
            or request != state.request
            or request_release_digest(state.request, state.manifest) != source["base_release"]
            or digest(source["plan"]) != provenance["plan_digest"]
        ):
            raise DefinitionMismatch("Temporal branch differs from the original adopted checkpoint")
        self._install_source(source)
        self.fork_provenance = provenance
        state._emit("graph_fork_adopted", provenance)

    def _install_source(self, source):
        if {node["id"] for node in source["plan"]["nodes"]} != set(self.state.dag["nodes"]):
            raise DefinitionMismatch("Temporal branch differs from the original static graph")
        self.state.dag["plan"] = source["plan"]
        self.state.dag["nodes"].update(source["seeds"])

    @workflow.run
    async def run(self, accepted: dict) -> None:
        if self.state.state not in RUN_TERMINAL_STATES:
            try:
                await self._adopt_source(timedelta(seconds=accepted["activity_timeout"]))
            except (RalfError, ActivityError) as exc:
                if self.state.state not in RUN_TERMINAL_STATES:
                    self.state.state = "failed"
                    self.state.error = {
                        "code": getattr(exc, "code", "graph_fork_source_unavailable")
                    }
                    self.state._emit("run_failed", self.state.error)
        await super().run(accepted)

    @workflow.query(name="view")
    def view(self, request: dict) -> dict:
        if request.get("kind") == "fork_submission":
            try:
                self.state.authorize(request.get("scope"))
            except RalfError as exc:
                return {"error": exc.code}
            if (
                request.get("command_id") != self.command_id
                or request.get("intent") != self.fork["intent"]
            ):
                return {"error": "idempotency_conflict"}
            return self.state.receipts[self.command_id]
        result = super().view(request)
        if request.get("kind") == "diagnostics" and "workflow" in result:
            result["workflow"]["fork"] = self.fork_provenance
        return result


class _ForkDAGState(TemporalParentState):
    def planning_request(self):
        value = super().planning_request()
        return {**value, "results": [*self.fork_results, *value["results"]]}


@workflow.defn(name=DAG_WORKFLOW)
class TemporalDAGForkWorkflow(TemporalGraphForkWorkflow):
    source_kind = "dynamic"

    @workflow.init
    def __init__(self, accepted: dict):
        self._initialize_dag(accepted)
        self._initialize_fork(accepted)

    def _initialize_dag(self, accepted):
        info = workflow.info()
        self.state = _ForkDAGState(
            info.workflow_id,
            accepted["scope"],
            accepted["command_id"],
            accepted["request"],
            accepted["manifest"],
            info.run_id,
        )
        self.state.fork_results = []
        self._initialize_timing()
        self.wake_revision = 0
        self._check_session_parent(info)
        self._check_composition_parent(info)
        self._initialize_deployment(accepted, info)

    def _install_source(self, source):
        proposal, plan = source["proposal"], source["plan"]
        seeds, provenance = source["seeds"], source["provenance"]
        node_ids = {node["id"] for node in proposal["nodes"]}
        if (
            self.state.definition.get("plan_mode") != "dag"
            or digest(proposal) != provenance["proposal_digest"]
            or node_ids != {node["id"] for node in plan["nodes"]}
            or set(seeds) - node_ids
        ):
            raise DefinitionMismatch("Temporal branch differs from the original dynamic DAG")
        self.state.plan_revision = 0
        self.state.stage = "execute"
        self.state.planning_conclusion = None
        self.state.dag = {
            "plan": plan,
            "proposal": proposal,
            "nodes": {
                node_id: seeds.get(node_id, {"state": "pending"}) for node_id in sorted(node_ids)
            },
        }
        self.state.fork_results = reused_dag_results(proposal, seeds, prefix="0:")
        self.state._emit("plan_revision_adopted", {"plan_revision": 0})

    @workflow.run
    async def run(self, accepted: dict) -> None:
        await super().run(accepted)


@workflow.defn(name=PUBLIC_WORKFLOW)
class TemporalDeploymentForkWorkflow(TemporalDAGForkWorkflow):
    public_fork = True

    @workflow.init
    def __init__(self, accepted: dict):
        self._initialize_dag(accepted)
        self.source_kind = self.state.kind
        self._initialize_fork(accepted)

    def _install_source(self, source):
        if self.source_kind == "dynamic":
            super()._install_source(source)
        else:
            TemporalGraphForkWorkflow._install_source(self, source)

    @workflow.run
    async def run(self, accepted: dict) -> None:
        self._check_deployment_initialization()
        activity_timeout = timedelta(seconds=accepted["activity_timeout"])
        while not await self._ensure_deployment_admission(activity_timeout):
            await self._wait_deployment_admission()
        await super().run(accepted)


@workflow.defn(name=session_fork.CHILD_WORKFLOW)
class TemporalSessionCheckpointForkWorkflow(TemporalDAGForkWorkflow):
    @workflow.init
    def __init__(self, accepted: dict):
        self._initialize_dag(accepted)
        self.checkpoint = accepted[session_fork.MARKER]
        self.namespace_id = accepted["namespace_id"]
        self.fork_provenance = None

    async def _adopt_source(self, activity_timeout):
        source = session_fork.child_seed(
            self.state, self.checkpoint, self.namespace_id, workflow.info()
        )
        if self.state.kind == "dynamic":
            self._install_source(source)
        else:
            TemporalGraphForkWorkflow._install_source(self, source)
        self.fork_provenance = source["provenance"]
        self.state._emit("graph_fork_adopted", self.fork_provenance)

    @workflow.run
    async def run(self, accepted: dict) -> None:
        if session_fork.public_supported(self.state.manifest):
            self._check_deployment_initialization()
            activity_timeout = timedelta(seconds=accepted["activity_timeout"])
            while not await self._ensure_deployment_admission(activity_timeout):
                await self._wait_deployment_admission()
        await super().run(accepted)

    @workflow.query(name="view")
    def view(self, request: dict) -> dict:
        result = TemporalParentWorkflow.view(self, request)
        if request.get("kind") == "diagnostics" and "workflow" in result:
            result["workflow"]["fork"] = self.fork_provenance
        return result
