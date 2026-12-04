"""Bounded dispatch of trusted reads within the original Local decision."""

import asyncio
import inspect

from .approval_feedback import tool_pending
from .executors import PythonToolExecutor
from .tool_functions import TypedFunctionHandler

SEQUENCE_PROTOCOL = "parallel_read_sequence_protocol"


def _contains_sequence(definition):
    if definition.get("kind") == "sequence":
        return True
    return any(_contains_sequence(member) for member in definition.get("members", {}).values())


def publish_sequence(engine, manifest, definition, *, selected=True):
    if not selected or not _contains_sequence(definition):
        return
    from .local_deadlines import policy_identity

    policy = policy_identity(engine) or {}
    if (
        policy.get("max_parallel_read_tools", 1) > 1
        and engine.policy is None
        and type(engine.tool_executor) is PythonToolExecutor
    ):
        manifest[SEQUENCE_PROTOCOL] = 1


def parallelism(run):
    kind = run["definition"]["kind"]
    if kind != "agent" and not (kind == "sequence" and run["manifest"].get(SEQUENCE_PROTOCOL) == 1):
        return 1
    policy = run["manifest"].get("execution_policy") or {}
    return policy.get("max_parallel_read_tools", 1)


def pending_tools(run):
    return (
        action
        for action in run["actions"]
        if action["node"] == run["node"] and action["kind"] == "tool" and tool_pending(action)
    )


def parallel_safe_tool(tool):
    if (
        tool.spec.config.get("relf_parallel_safe") is not True
        or tool.spec.effect != "read_only"
        or tool.spec.requires_approval
        or tool._source_check is not None
        or tool._input_guard is not None
    ):
        return False
    handler = tool.handler
    function = handler.function if type(handler) is TypedFunctionHandler else handler
    return inspect.iscoroutinefunction(function)


def _wave(engine, run):
    width = parallelism(run)
    if (
        width == 1
        or engine.policy is not None
        or type(engine.tool_executor) is not PythonToolExecutor
    ):
        return ()
    budget = engine.store.budget(run["id"])
    remaining = budget["limit"] - budget["held"] - budget["spent"]
    ready = []
    for action in pending_tools(run):
        if action["status"] != "ready" or action["attempts"]:
            break
        tool = engine.tools.get(action["tool"])
        if not parallel_safe_tool(tool) or tool.spec.cost > remaining:
            break
        ready.append(action["id"])
        remaining -= tool.spec.cost
        if len(ready) == width:
            break
    return ready


async def dispatch(engine, run, pending):
    run_id = run["id"]
    wave = _wave(engine, run)
    if len(wave) < 2:
        return await engine._tool(run_id, pending["id"])

    # Each original Action reserves and records its receipt separately. Collect
    # all started calls even when a peer fails. Publish only the contiguous
    # successful prefix so a later receipt cannot precede an unresolved call.
    results = await asyncio.gather(
        *(engine._tool(run_id, action_id, defer_adoption=True) for action_id in wave),
        return_exceptions=True,
    )
    engine._check_release(engine._authorized(run_id))
    for action_id, result in zip(wave, results, strict=True):
        if isinstance(result, BaseException):
            raise result
        if result:
            engine._adopt_tool_observation(run_id, action_id)
            continue
        with engine.store.transaction():
            current = engine._authorized(run_id)
            if current["state"] == "running":
                current["state"] = "waiting_reconciliation"
                engine._commit(
                    current, "tool_batch_waiting_reconciliation", {"action_id": action_id}
                )
                return False
    return True
