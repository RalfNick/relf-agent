"""Independent Worker for the parent verifier's actual handler and reply boundaries."""

import asyncio
import json
import os
from pathlib import Path

import relf_agent as r
from relf_agent.spec_codec import decode_spec
from relf_agent.temporal_activities import TemporalRuntime

from .temporal_workflow_nodes_worker import audit, close_runtime
from .test_executor_parent_verification import Audit, selected
from .test_temporal_deployment_public_service import SQLiteEffectEvidence

AUDIT_TOOL = "__relf_node__:audit"
REPAIR = "Verify the quote again in a new planning revision."


class ProcessAudit(Audit):
    identity = {"kind": "process-receipt-audit-fixture", "version": "1"}

    def __init__(self, root, *, hold, replan):
        super().__init__()
        self.root, self.hold, self.replan = root, hold, replan

    async def execute(self, input, config, context):
        audit(
            self.root,
            "execute",
            action_id=context.action_id,
            effect_key=context.effect_key,
            revision=input["revision"],
        )
        if self.hold:
            await asyncio.Event().wait()
        verdict = await super().execute(input, config, context)
        if self.replan and input["revision"] == 0:
            return {**verdict, "status": "replan", "feedback": REPAIR}
        return verdict


class RevisionPlanner:
    identity = {"kind": "process-verifier-dag-planner-fixture", "version": "1"}

    def __init__(self, root):
        self.root = root

    async def plan(self, request, caller):
        value = request.to_dict()
        audit(
            self.root,
            "plan",
            revision=value["revision"],
            feedback=value.get("verification_feedback"),
        )
        return r.DAGProposal(
            [r.DAGNode("calculation", "calculation", input=r.Literal({"task": value["task"]}))],
            output=r.ValueRef("calculation"),
        )


class LostReplyRuntime(TemporalRuntime):
    async def execute_tool(self, request, **options):
        response = await super().execute_tool(request, **options)
        if self.cut and request["tool"] == AUDIT_TOOL and response.get("ok"):
            assert await self.wait_context_executions(wait_timeout=10)
            lose_reply(self.fixture_root, request, response)
        return response


def lose_reply(root, request, response):
    audit(
        root,
        "reply-lost",
        action_id=request["action_id"],
        effect_key=request["effect_key"],
        result=response["result"],
    )
    os._exit(77)


def make_runtime(root, mode, label, queue):
    initial = label == "initial"
    deployment = mode.startswith("deployment-")
    window = mode.removeprefix("deployment-")
    replan = window == "reply-lost-replan"
    spec, options, _ = selected(
        "dynamic" if replan else "team",
        required_approval=True,
        component=ProcessAudit(root, hold=initial and window == "running", replan=replan),
    )
    if replan:
        spec = decode_spec(
            {**spec.to_dict(), "plan_mode": "dag", "planner": "repair", "max_revisions": 2}
        )
        options["planners"] = {"repair": RevisionPlanner(root)}
    if deployment:
        options.update(
            admission_policy=r.DeploymentAdmissionPolicy(queue, max_active_root_runs=1),
            enable_deployment_workflow_nodes=True,
        )
    runtime = LostReplyRuntime(
        **options,
        tool_execution=r.ToolExecutionOwner(version="verifier-worker-test", max_calls=8),
        journal=SQLiteEffectEvidence(root / "effects.sqlite"),
    )
    runtime.cut = initial and (not deployment and window != "running" or window == "inner-ended")
    runtime.fixture_root = root
    return runtime, spec


async def main(root, mode, label):
    from temporalio import activity
    from temporalio.client import Client
    from temporalio.worker import ActivityInboundInterceptor, Interceptor

    from relf_agent.temporal_deployment_release import check_owner
    from relf_agent.temporal_state import TOOL_ACTIVITY

    cutting, active = False, 0
    drained = asyncio.Event()

    class LostDeploymentReply(ActivityInboundInterceptor):
        async def execute_activity(self, value):
            nonlocal cutting, active
            if cutting:
                # This attempt has entered the SDK, but has never entered the
                # deployment wrapper or acquired an actual-call ledger entry.
                await asyncio.Future()
            active += 1
            info = activity.info()
            try:
                response = await self.next.execute_activity(value)
                if info.activity_type != TOOL_ACTIVITY or not response.get("ok"):
                    return response
                request = value.args[0]["_deployment_activity_request"]
                if request["tool"] != AUDIT_TOOL:
                    return response
                cutting = True
            finally:
                active -= 1
                if cutting and active == 0:
                    drained.set()
            await asyncio.wait_for(drained.wait(), 10)
            assert await runtime.wait_context_executions(wait_timeout=10)
            assert await check_owner(runtime).wait(wait_timeout=10)
            handle = client.get_workflow_handle(info.workflow_id, run_id=info.workflow_run_id)
            proof = await handle.query(
                "view", {"scope": request["scope"], "kind": "deployment_closure"}
            )
            (call,) = (
                entry
                for entry in proof["calls"].values()
                if entry["identity"]["activity_id"] == info.activity_id
                and entry["identity"]["attempt"] == info.attempt
            )
            assert call["stopped"] and call["end_proof"] == call["identity"]
            lose_reply(root, request, response)

    class CrashWindow(Interceptor):
        def intercept_activity(self, next):
            return LostDeploymentReply(next)

    client = await Client.connect(
        os.environ["RALF_TEST_TEMPORAL_ADDRESS"],
        namespace=os.environ["RALF_TEST_TEMPORAL_NAMESPACE"],
    )
    queue = os.environ["RALF_NODE_SERVICE_QUEUE"]
    runtime, _ = make_runtime(root, mode, label, queue)
    cut_deployment = label == "initial" and mode.startswith("deployment-reply-lost")
    async with r.build_temporal_worker(
        client,
        task_queue=queue,
        runtime=runtime,
        interceptors=[CrashWindow()] if cut_deployment else [],
    ):
        path = root / ("ready-" + label + ".json")
        temporary = path.with_suffix(".tmp")
        temporary.write_text(
            json.dumps({"package": r.__file__, "release": runtime.orchestration_release})
        )
        temporary.replace(path)
        try:
            while not (root / ("stop-" + label)).exists():  # noqa: ASYNC110 -- parent owns stop marker
                await asyncio.sleep(0.02)
        finally:
            await runtime.close_deployment_execution(wait_timeout=10)
            await close_runtime(runtime)


if __name__ == "__main__":
    from tests.temporal_executor_verifier_worker import main as worker_main

    asyncio.run(
        worker_main(
            Path(os.environ["RALF_NODE_SERVICE_ROOT"]),
            os.environ["RALF_NODE_SERVICE_MODE"],
            os.environ["RALF_NODE_SERVICE_LABEL"],
        )
    )
