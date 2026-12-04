"""Accepted DAG state and patches; only the parent Engine commits execution."""

import asyncio
import copy

from .dag_planning import DAGProposal, PlanningConclusion
from .errors import ValidationError
from .orchestration_types import ChildCall
from .record_stream import RECORD_STREAM_KINDS
from .types import canonical, digest
from .workflow import StaticWorkflowCompiler, _choices, resolve_node_input, validate_output
from .workflow_compensation import compensation_sources, confirmed_effect, member_write_node
from .workflow_events import node_transition
from .workflow_join import (
    JOIN_FAILURES,
    admitted_dependencies,
    alternative_sources,
    failure_sources,
)

CLOSED = {"succeeded", "failed", "cancelled", "cancelling"}


class DAGRuntime:
    def __init__(self, orchestration):
        self.orchestration = orchestration
        self.engine = orchestration.engine

    def _validate(self, run, proposal):
        proposal.validate_members(run["definition"]["members"])
        remaining = run["definition"]["max_steps"] - len(run["orchestration"]["children"])
        if len(proposal.nodes) > remaining:
            raise ValidationError("DAG exceeds the remaining child step allowance")

    def _compile(self, run, proposal):
        definition = run["definition"]
        proposal.validate_quorum(definition["members"], run["manifest"]["tools"])
        proposal.validate_failure_routes(definition["members"], run["manifest"]["tools"])
        return (
            StaticWorkflowCompiler()
            .compile(
                proposal.graph(
                    state=definition.get("state"),
                    max_concurrency=definition["max_concurrency"],
                    members=definition["members"],
                    tools=run["manifest"]["tools"],
                )
            )
            .to_dict()
        )

    def adopt(self, run):
        state = run["orchestration"]
        value = state["proposal"]
        if value.get("status") in {"refused", "needs_input"}:
            conclusion = PlanningConclusion(**value)
            state["revisions"].append(
                {
                    "revision": state["revision"],
                    "proposal": value,
                    "conclusion": conclusion.to_dict(),
                }
            )
            self.engine._commit(run, "planning_conclusion_adopted")
            return False
        proposal = DAGProposal.from_dict(value)
        self._validate(run, proposal)
        plan = self._compile(run, proposal)
        state["plan_revision"] = state.get("plan_revision", -1) + 1
        state["dag"] = {
            "proposal": proposal.to_dict(),
            "plan": plan,
            "nodes": {node["id"]: {"state": "pending"} for node in proposal.nodes},
        }
        state["revisions"].append(
            {
                "revision": state["revision"],
                "plan_revision": state["plan_revision"],
                "proposal": proposal.to_dict(),
                "digest": digest(proposal.to_dict()),
            }
        )
        state["stage"] = "execute"
        self.engine._commit(run, "plan_revision_adopted")
        return True

    def _observe(self, run_id):
        run = self.orchestration.observe(run_id)
        if run["state"] in CLOSED:
            return run
        from .orchestration import ChildRunFailed

        state = run["orchestration"]
        dag = state["dag"]
        revision, transitions = state["plan_revision"], []
        settled_paths = dag["plan"]["schema_version"] in (5, 6)
        incremental = (
            settled_paths
            or run["manifest"]["orchestration"]["planner"].get("kind") in RECORD_STREAM_KINDS
        )
        alternatives = alternative_sources(dag["plan"]["nodes"])
        routed_sources = failure_sources(dag["plan"]["nodes"])
        write_sources = compensation_sources(dag["plan"]["nodes"])
        for declared in dag["proposal"]["nodes"]:
            record = dag["nodes"][declared["id"]]
            if "call_id" not in record:
                continue
            call = next(c for c in state["children"] if c["id"] == record["call_id"])
            child = self.engine._authorized(call["run_id"])
            if settled_paths and child["state"] in {"failed", "cancelled"}:
                if (
                    declared["id"] not in alternatives
                    or child["state"] != "failed"
                    or (child.get("error") or {}).get("code") not in JOIN_FAILURES
                ):
                    raise ChildRunFailed("A DAG child did not succeed")
                if call["settled"] and record["state"] != "failed":
                    record["state"] = "failed"
                    if declared["id"] in routed_sources:
                        record["failure"] = {
                            "node_id": declared["id"],
                            "code": child["error"]["code"],
                        }
                    call["tolerated_failure"] = True
                    transitions.append(
                        node_transition(declared["id"], "failed", revision=revision, call=call)
                    )
            if (
                child["state"] == "succeeded"
                and record["state"] not in {"completed", "failed"}
                and (not incremental or call["settled"])
            ):
                alternative = declared["id"] in alternatives
                try:
                    result = validate_output(child["result"], declared["output_schema"])
                except ValidationError as error:
                    if not alternative:
                        raise
                    record["state"] = "failed"
                    if declared["id"] in routed_sources:
                        record["failure"] = {"node_id": declared["id"], "code": error.code}
                    call["node_output_rejected"] = True
                    state["results"].pop(call["id"], None)
                    transitions.append(
                        node_transition(declared["id"], "failed", revision=revision, call=call)
                    )
                    continue
                if alternative:
                    state["results"][call["id"]] = copy.deepcopy(result)
                if settled_paths:
                    record["completion_order"] = 1 + sum(
                        node["state"] == "completed" for node in dag["nodes"].values()
                    )
                if declared["id"] in write_sources:
                    member = run["definition"]["members"][declared["member"]]
                    original = member_write_node(member)
                    settled = child["workflow"]["nodes"][original["id"]]
                    if settled["state"] != "completed":
                        raise ValidationError("Compensation source has no completed write node")
                    record["confirmed_effect"] = confirmed_effect(
                        {**original, "id": declared["id"]},
                        child["id"],
                        child["actions"],
                        settled["result"],
                    )
                record.update(state="completed", result=result)
                transitions.append(
                    node_transition(declared["id"], "completed", revision=revision, call=call)
                )
        if transitions:
            with self.engine.store.transaction():
                self.engine._commit(run, "dag_nodes_completed", {"workflow_nodes": transitions})
        return run

    async def execute(self, run_id):
        active = {}
        try:
            return await self._execute(run_id, active)
        except BaseException:
            if active:
                self.orchestration.cancel_children(self.engine._authorized(run_id))
            raise
        finally:
            if active:
                await asyncio.shield(asyncio.gather(*active.values(), return_exceptions=True))

    async def _execute(self, run_id, active):
        from .orchestration import ChildRunFailed
        from .workflow import ExecutionPlan

        engine, attempted = self.engine, set()
        while True:
            for child_id, task in list(active.items()):
                if task.done():
                    del active[child_id]
                    task.result()
            run = self._observe(run_id)
            if run["state"] in CLOSED:
                return False
            state, dag = run["orchestration"], run["orchestration"]["dag"]
            settled_paths = dag["plan"]["schema_version"] in (5, 6)
            incremental = (
                settled_paths
                or run["manifest"]["orchestration"]["planner"].get("kind") in RECORD_STREAM_KINDS
            )
            if not settled_paths and any(
                c["state"] in {"failed", "cancelled"} and not c.get("tolerated_failure")
                for c in state["children"]
            ):
                raise ChildRunFailed("A DAG child did not succeed")
            pending = [
                c
                for c in state["children"]
                if (
                    not c["settled"]
                    if incremental
                    else c["state"] not in {"succeeded", "failed", "cancelled"}
                )
            ]
            choices = copy.deepcopy(dag["nodes"])
            for record in choices.values():
                if record["state"] == "running":
                    call = next(c for c in pending if c["id"] == record["call_id"])
                    if call["state"] in {
                        "waiting_approval",
                        "waiting_reconciliation",
                        "outcome_unknown",
                        "waiting_input",
                    }:
                        from .local_user_input import pause_state

                        record["state"] = (
                            "waiting_reconciliation"
                            if incremental and call["state"] == "outcome_unknown"
                            else pause_state([call["state"]])
                        )
            plan = ExecutionPlan(dag["plan"])
            ready, skipped, settled, result = _choices(plan, run["input"], choices, parallel=True)
            if skipped:
                with engine.store.transaction():
                    latest = engine._authorized(run_id)
                    for node_id in skipped:
                        latest["orchestration"]["dag"]["nodes"][node_id] = {"state": "skipped"}
                    revision = latest["orchestration"]["plan_revision"]
                    engine._commit(
                        latest,
                        "dag_nodes_skipped",
                        {
                            "nodes": list(skipped),
                            "workflow_nodes": [
                                node_transition(node_id, "skipped", revision=revision)
                                for node_id in skipped
                            ],
                        },
                    )
                continue
            slots = run["definition"]["max_concurrency"] - len(pending)
            if ready and slots > 0:
                for graph_node in ready[:slots]:
                    declared = next(n for n in dag["proposal"]["nodes"] if n["id"] == graph_node.id)
                    bound = resolve_node_input(graph_node, run["input"], settled, plan)
                    with engine.store.transaction():
                        latest = engine._authorized(run_id)
                        if latest["state"] in CLOSED:
                            return False
                        latest_node = latest["orchestration"]["dag"]["nodes"].get(graph_node.id)
                        if latest_node is None or latest_node["state"] != "pending":
                            continue
                        call = self.orchestration.delegate(
                            run_id, ChildCall(graph_node.id, declared["member"], bound)
                        )
                        latest = engine._authorized(run_id)
                        latest["orchestration"]["dag"]["nodes"][graph_node.id].update(
                            state="running", input=bound, call_id=call["id"]
                        )
                        if graph_node.min_successes is not None:
                            latest["orchestration"]["dag"]["nodes"][graph_node.id]["joined"] = (
                                admitted_dependencies(graph_node.to_dict(), settled)
                            )
                        engine._commit(
                            latest,
                            "dag_node_dispatched",
                            {
                                "node_id": graph_node.id,
                                "call_id": call["id"],
                                "workflow_nodes": [
                                    node_transition(
                                        graph_node.id,
                                        "scheduled",
                                        revision=latest["orchestration"]["plan_revision"],
                                        call=call,
                                    )
                                ],
                            },
                        )
                continue
            unattempted = [
                call
                for call in pending
                if call["run_id"] not in attempted
                and (not incremental or call["state"] not in {"failed", "cancelled", "succeeded"})
            ]
            if unattempted:
                attempted.update(call["run_id"] for call in unattempted)
                if incremental:
                    for call in unattempted:
                        child_id = call["run_id"]
                        active[child_id] = asyncio.create_task(engine.drive(child_id))
                else:
                    await self.orchestration._drive_children(run_id, unattempted)
                    continue
            if active:
                await asyncio.wait(active.values(), return_when=asyncio.FIRST_COMPLETED)
                continue
            if pending:
                with engine.store.transaction():
                    latest = engine._authorized(run_id)
                    if latest["state"] not in CLOSED:
                        from .local_user_input import pause_state

                        states = {c["state"] for c in pending}
                        if incremental:
                            if "outcome_unknown" in states:
                                states.add("waiting_reconciliation")
                            latest["state"] = pause_state(states, fallback="waiting_reconciliation")
                        elif latest["manifest"].get("user_input_protocol") == 1:
                            latest["state"] = pause_state(states)
                        else:
                            latest["state"] = (
                                "waiting_approval"
                                if "waiting_approval" in states
                                else "outcome_unknown"
                            )
                        engine._commit(latest, "children_waiting")
                return False
            if ready:
                raise ValidationError("DAG has no available execution capacity")
            with engine.store.transaction():
                latest = engine._authorized(run_id)
                latest["orchestration"]["dag"]["result"] = result
                engine._commit(latest, "dag_completed")
            return True

    def patch(self, run_id, proposal, expected_revision, command_id):
        if (
            not isinstance(proposal, DAGProposal)
            or type(expected_revision) is not int
            or expected_revision < 0
        ):
            raise ValidationError("DAG patch requires a typed proposal and non-negative revision")
        engine = self.engine
        payload = {
            "run_id": run_id,
            "proposal": proposal.to_dict(),
            "expected_plan_revision": expected_revision,
        }

        def apply():
            run = engine._authorized(run_id)
            engine._check_release(run)
            if (
                run["manifest"].get("orchestration", {}).get("planner", {}).get("kind")
                in RECORD_STREAM_KINDS
            ):
                raise ValidationError("Record stream pages do not accept external plan patches")
            state = run.get("orchestration", {})
            if (
                run["definition"].get("plan_mode") != "dag"
                or state.get("stage") != "execute"
                or run["state"] in CLOSED
                or (state["dag"]["plan"]["schema_version"] in (5, 6) and "result" in state["dag"])
            ):
                raise ValidationError("Only an active accepted DAG may be patched")
            if state["plan_revision"] != expected_revision:
                raise ValidationError("Plan revision conflict")
            proposal.validate_members(run["definition"]["members"])
            old = {node["id"]: node for node in state["dag"]["proposal"]["nodes"]}
            new = {node["id"]: node for node in proposal.nodes}
            frozen = {
                key for key, record in state["dag"]["nodes"].items() if record["state"] != "pending"
            }
            if any(key not in new or canonical(old[key]) != canonical(new[key]) for key in frozen):
                raise ValidationError("A patch cannot alter dispatched or settled nodes")
            proposal.validate_quorum_patch(state["dag"]["proposal"], frozen)
            proposal.validate_failure_patch(state["dag"]["proposal"], frozen)
            proposal.validate_compensation_patch(state["dag"]["proposal"], frozen)
            graph_state = run["definition"].get("state")
            if graph_state is not None:
                proposal.validate_writer_order(state["dag"]["proposal"], frozen)
            remaining = run["definition"]["max_steps"] - len(state["children"])
            if len(new.keys() - frozen) > remaining:
                raise ValidationError("DAG patch exceeds remaining steps")
            plan = self._compile(run, proposal)
            from .workflow_checkpoint import archive_local

            archive_local(run, "patch")
            state["plan_revision"] += 1
            state["dag"] = {
                "proposal": proposal.to_dict(),
                "plan": plan,
                "nodes": {
                    key: copy.deepcopy(state["dag"]["nodes"].get(key, {"state": "pending"}))
                    for key in new
                },
            }
            state["revisions"].append(
                {
                    "revision": state["revision"],
                    "plan_revision": state["plan_revision"],
                    "proposal": proposal.to_dict(),
                    "source": "patch",
                    "digest": digest(proposal.to_dict()),
                }
            )
            engine._commit(run, "plan_patched", {"plan_revision": state["plan_revision"]})
            return {"state_revision": run["revision"], "plan_revision": state["plan_revision"]}

        return engine.store.command(engine.scope, command_id, "patch_plan", payload, run_id, apply)
