"""Managed RELF DAG with an original write and an approved compensation."""

import asyncio
from dataclasses import asdict

import relf_agent as r
from evals.recovery_comparison.fixture import ApprovalMismatch
from evals.unknown_effect_comparison.fixture import ConfirmationRejected
from relf_agent.errors import IdempotencyConflict, ValidationError


class Writer:
    def __init__(self, ledger, step):
        self.ledger, self.step = ledger, step
        self.identity = {"kind": "compensation-comparison-writer", "version": "1", "step": step}

    async def execute(self, input, config, context):
        return self.ledger.write(self.step, context.effect_key, input.get("original"))


class Verify:
    identity = {"kind": "compensation-comparison-verifier", "version": "1"}

    async def complete(self, messages, tools):
        return r.ModelResponse()


class Planner:
    identity = {"kind": "compensation-comparison-plan", "version": "1"}

    async def plan(self, request, caller):
        return r.DAGProposal(
            [
                r.DAGNode("reserve", "reserve"),
                r.DAGNode("verify", "verify", depends_on=("reserve",), input=r.ValueRef("reserve")),
                r.DAGNode(
                    "release",
                    "release",
                    depends_on=("reserve", "verify"),
                    on_failure_of="verify",
                    compensates="reserve",
                    input=r.InputMap({"original": r.ValueRef("$effect")}),
                ),
            ],
            output=r.ValueRef("release"),
        )


def member(name):
    return r.GraphWorkflowSpec(
        name, [r.GraphNode("write", executor=name)], output=r.ValueRef("write")
    )


async def view(host, root):
    snapshot = await root.status()
    result = {"ref": root.ref.to_dict(), "state": snapshot.state, "result": snapshot.result}
    targets = await root.pending()
    if targets:
        (item,) = targets
        owner = await host.aattach(r.RunRef.from_dict(item["ref"]))
        (action,) = (await owner.status()).actions
        result["state"] = (
            "waiting_reconciliation" if item.get("kind") == "reconciliation" else "waiting_approval"
        )
        result["target"] = {
            "owner": item["ref"],
            "step": action["tool"].split(":")[-1],
            "action_id": action["id"],
            "digest": action["digest"],
            "effect_key": action["effect_key"],
            "arguments": action["arguments"]["input"],
        }
    if snapshot.state == "failed":
        trace = await root.failure_trace()
        if any(item.code == "approval_rejected" for item in trace):
            result.update(state="rejected")
    return result


async def actionable(host, root):
    # A persisted parent pause can briefly outlive its child's accepted command.
    # Wait for an actual control target or a terminal snapshot.
    async with asyncio.timeout(10):
        while True:  # noqa: ASYNC110 -- observe durable parent and child state
            result = await view(host, root)
            if "target" in result or result["state"] in {
                "succeeded",
                "failed",
                "cancelled",
                "rejected",
            }:
                return result
            await asyncio.sleep(0.01)


async def run(directory, ledger, request):
    nodes = r.NodeExecutorRegistry()
    for name in ("reserve", "release"):
        nodes.register(
            r.NodeExecutorSpec(name, name, effect="unqueryable_write", requires_approval=True),
            Writer(ledger, name),
        )
    definition = r.DynamicWorkflowSpec(
        "compensation-comparison",
        {
            "reserve": member("reserve"),
            "verify": r.AgentSpec("verify", "Verify the reservation"),
            "release": member("release"),
        },
        planner="compensation",
        plan_mode="dag",
        max_steps=8,
    )
    engine = r.LocalEngine(
        r.SQLiteStore(directory / "runtime.sqlite"),
        providers={"default": Verify()},
        tools=r.ToolRegistry(),
        workflow_executors=nodes,
        planners={"compensation": Planner()},
    )
    async with r.Runtime(engine, owned=True) as host:
        phase = request["phase"]
        if phase == "prepare":
            root = await host.create_agent(definition).submit({}, command_id="submit")
            return await actionable(host, root)
        root = await host.aattach(r.RunRef.from_dict(request["ref"]))
        if phase == "observe":
            return await view(host, root)
        command = request.get("command")
        receipt = None
        if command is not None:
            owner = await host.aattach(r.RunRef.from_dict(command["owner"]))
            try:
                if phase == "approve":
                    receipt = await owner.approve(
                        command["action_id"],
                        command["digest"],
                        command_id=command["command_id"],
                        approved=command["approved"],
                    )
                else:
                    (original,) = (await owner.status()).actions
                    if command["action_id"] != original["id"]:
                        raise ConfirmationRejected
                    ledger.verify_confirmation(
                        command["step"], original["effect_key"], command["result"]
                    )
                    receipt = await owner.reconcile(
                        command["action_id"],
                        command["result"],
                        command_id=command["command_id"],
                    )
            except (ValidationError, IdempotencyConflict) as error:
                raise (ApprovalMismatch if phase == "approve" else ConfirmationRejected) from error
        await root.resume()
        result = await actionable(host, root)
        if receipt is not None:
            result["command_receipt"] = asdict(receipt)
        return result


def step(directory, ledger, request):
    return asyncio.run(run(directory, ledger, request))
