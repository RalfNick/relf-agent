"""RELF's managed approval, effect intent, and receipt reconciliation."""

import asyncio
from dataclasses import asdict

import relf_agent as r
from relf_agent.errors import ValidationError

from .fixture import OPERATION, ApprovalMismatch


class ReleaseOrder:
    identity = {"kind": "comparison-order-release", "version": "1"}

    def __init__(self, ledger, crash):
        self.ledger, self.crash = ledger, crash

    async def execute(self, input, config, context):
        return self.ledger.write(input, crash=self.crash)

    async def reconcile(self, input, config, context):
        receipt = self.ledger.lookup(input)
        return r.EffectObservation(receipt, "comparison-ledger") if receipt is not None else None


def observe(snapshot):
    result = {"ref": snapshot.run_id, "state": snapshot.state, "result": snapshot.result}
    if snapshot.state == "waiting_approval":
        [pending] = snapshot.pending
        result["approval"] = {"action_id": pending["action_id"], "digest": pending["digest"]}
    elif snapshot.error == {"code": "approval_rejected"}:
        result.update(state="rejected", native_state=snapshot.state)
    return result


def step(directory, ledger, phase, reference, command, *, crash):
    nodes = r.NodeExecutorRegistry()
    nodes.register(
        r.NodeExecutorSpec(
            "release",
            "Release the synthetic order",
            effect="idempotent_write",
            requires_approval=True,
        ),
        ReleaseOrder(ledger, crash),
    )
    workflow = r.GraphWorkflowSpec(
        "release-order", [r.GraphNode("release", executor="release")], output=r.ValueRef("release")
    )
    with r.LocalEngine(
        r.SQLiteStore(directory / "runtime.sqlite"),
        providers={},
        tools=r.ToolRegistry(),
        workflow_executors=nodes,
    ) as engine:
        if phase == "prepare":
            handle = engine.submit(workflow, OPERATION, command_id="release-order", budget=8)
            return observe(asyncio.run(engine.drive(handle.run_id)))
        if phase == "observe":
            return observe(engine.status(reference))
        try:
            receipt = engine.approve(
                reference,
                command["action_id"],
                command["digest"],
                command_id=command["command_id"],
                approved=command["approved"],
            )
        except ValidationError as error:
            raise ApprovalMismatch from error
        snapshot = asyncio.run(engine.drive(reference))
        return {**observe(snapshot), "approval_receipt": asdict(receipt)}
