"""The managed NodeExecutor write and the original manual reconciliation API."""

import asyncio
from dataclasses import asdict

import relf_agent as r
from evals.recovery_comparison.fixture import OPERATION
from evals.recovery_comparison.relf_workflow import observe
from relf_agent.errors import IdempotencyConflict, ValidationError

from .fixture import ConfirmationRejected


class ReleaseOrder:
    identity = {"kind": "write-only-comparison-order", "version": "1"}

    def __init__(self, orders):
        self.orders = orders

    async def execute(self, input, config, context):
        return self.orders.release(input)


def view(snapshot):
    result = observe(snapshot)
    [action] = snapshot.actions
    return {
        **result,
        "action_id": action["id"],
        "action_status": action["status"],
        "attempt_count": len(action["attempts"]),
    }


def step(directory, orders, phase, reference, command):
    registry = r.NodeExecutorRegistry()
    registry.register(
        r.NodeExecutorSpec(
            "release",
            "Release the synthetic order",
            effect="unqueryable_write",
            requires_approval=True,
        ),
        ReleaseOrder(orders),
    )
    workflow = r.GraphWorkflowSpec(
        "release-order", [r.GraphNode("release", executor="release")], output=r.ValueRef("release")
    )
    with r.LocalEngine(
        r.SQLiteStore(directory / "runtime.sqlite"),
        providers={},
        tools=r.ToolRegistry(),
        workflow_executors=registry,
    ) as engine:
        if phase == "prepare":
            handle = engine.submit(workflow, OPERATION, command_id="release-order", budget=8)
            return view(asyncio.run(engine.drive(handle.run_id)))
        if phase == "observe":
            return view(engine.status(reference))
        if phase == "approve":
            engine.approve(
                reference, command["action_id"], command["digest"], command_id=command["command_id"]
            )
        confirmation = None
        if phase == "confirm":
            try:
                confirmation = engine.reconcile(
                    reference,
                    command["action_id"],
                    command["result"],
                    command_id=command["command_id"],
                )
            except (ValidationError, IdempotencyConflict) as exc:
                raise ConfirmationRejected from exc
        result = view(asyncio.run(engine.drive(reference)))
        if confirmation is not None:
            result["confirmation_receipt"] = asdict(confirmation)
        return result
