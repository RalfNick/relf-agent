"""Use original managed child Runs, streamed observation and command receipts."""

import json
from contextlib import aclosing
from dataclasses import asdict

import relf_agent as r

from .fixture import (
    CATALOG,
    CRASH_PROBE,
    PARAMETERS,
    PROGRESS,
    calls_or_answer,
    decode,
    encode,
    lookup_release,
    release,
    specialist,
    task,
)


class RuleProvider:
    def __init__(self, member, case, directory):
        self.member, self.case, self.directory = member, case, directory
        self.identity = {"kind": "manager-comparison-rules", "version": "1", "member": member}

    async def complete(self, messages, tools):
        payload = decode(next(item["content"] for item in messages if item["role"] == "user"))
        # A model tool message wraps the specialist’s JSON response text as a string.
        outputs = {
            item["tool_call_id"]: decode(decode(item["content"]))
            for item in messages
            if item["role"] == "tool"
        }
        if self.member == "manager":
            offered = [item["function"]["name"] for item in tools]
            calls, result = calls_or_answer(
                self.directory,
                self.case,
                payload,
                {name.removeprefix("call_"): value for name, value in outputs.items()},
                offered,
            )
            if calls:
                return r.ModelResponse(
                    output=PROGRESS["manager"],
                    tool_calls=tuple(
                        r.ToolCall(name, args, "call_" + name) for name, args in calls
                    ),
                )
            return r.ModelResponse(output=encode(result))
        result = specialist(self.directory, self.member, payload, messages, list(outputs.values()))
        if result is None:
            return r.ModelResponse(
                output=PROGRESS[self.member],
                tool_calls=(r.ToolCall("release_order", payload, "call_release_order"),),
            )
        return r.ModelResponse(output=encode(result))

    async def stream(self, messages, tools):
        result = await self.complete(messages, tools)
        yield r.ModelStreamEvent("text", text=result.output)
        yield r.ModelStreamEvent("response", response=result)


def definition(case, directory):
    tools = r.ToolRegistry()
    queryable = (directory / CRASH_PROBE).is_file()

    async def release_order(order: str) -> dict:
        """Release the approved order."""
        return release(directory, order)

    async def reconcile(arguments, context):
        return lookup_release(directory, arguments["order"])

    tools.register_function(
        release_order,
        effect="queryable_write" if queryable else "idempotent_write",
        requires_approval=True,
        approval_rejection="model_feedback",
        reconciler=reconcile if queryable else None,
    )

    models = {
        name: r.StreamedModelProvider(RuleProvider(name, case, directory), chunk_chars=1)
        for name in (*CATALOG, "manager")
    }
    providers = {**models, "manager": r.AgentToolModelProvider(models["manager"])}
    team = r.TeamSpec(
        "order-manager",
        {
            "manager": r.AgentToolTeam.manager_agent(),
            "stock": r.AgentSpec("stock", "Check stock", provider="stock"),
            "billing": r.AgentSpec(
                "billing", "Release the order", ("release_order",), provider="billing"
            ),
        },
        strategy="agent-tools",
        strategy_config={
            "manager": "manager",
            "tools": {
                name: {"description": description, "parameters": PARAMETERS}
                for name, description in CATALOG.items()
            },
        },
        max_concurrency=2,
        max_steps=4,
        turn_history=4,
    )
    return team, providers, tools, models


async def run(case, directory, phase):
    team, providers, tools, models = definition(case, directory)
    checkpoint = directory / "checkpoint.json"
    engine = r.LocalEngine(
        r.SQLiteStore(directory / "runs.sqlite"),
        providers=providers,
        tools=tools,
        team_strategies={"agent-tools": r.AgentToolTeam()},
        stream_updates=r.StreamUpdatePolicy(),
    )
    receipt = None
    original = None
    try:
        async with r.Runtime(engine, owned=True) as host:
            if phase == "start":
                root = await host.create_agent(team).submit(task(case), command_id="order")
                after = None
            else:
                saved = json.loads(checkpoint.read_text())
                root = await host.aattach(r.RunRef.from_dict(saved["root"]))
                original = saved["approval"]
                owner = await host.aattach(r.RunRef.from_dict(original["ref"]))
                receipt = await owner.approve(
                    original["action_id"],
                    original["digest"],
                    command_id="decision",
                    approved=case == "approve",
                )
                after = r.RunTreeCursor.from_dict(saved["cursor"])
            progress = {}
            async with aclosing(
                root.stream_tree_updates(after=after, stop_on_control=True)
            ) as view:
                async for update in view:
                    if update.event.kind == "model_delta":
                        key = update.path[-1]
                        progress[key] = progress.get(key, "") + update.event.data["text"]
            snapshot = await root.status()
            evidence = {
                "state": snapshot.state,
                "result": decode(snapshot.result),
                "progress": list(progress.values()),
            }
            if snapshot.error is not None:
                evidence["error"] = snapshot.error
            if view.control is not None:
                (control,) = view.control.controls
                if control["kind"] == "approval" and phase == "start":
                    checkpoint.write_text(
                        encode(
                            {
                                "root": root.ref.to_dict(),
                                "approval": control,
                                "cursor": view.cursor.to_dict(),
                            }
                        )
                    )
                    evidence["state"] = "waiting_approval"
                    evidence["approval"] = control["action_id"]
                    original = control
                    owner = await host.aattach(r.RunRef.from_dict(control["ref"]))
                else:
                    assert control["kind"] == "reconciliation" and original is not None
                    assert control["ref"] == original["ref"], control
                    assert control["action_id"] == original["action_id"], control
                    evidence["native_state"] = snapshot.state
                    evidence["state"] = "waiting_reconciliation"
            if receipt is not None:
                evidence["receipt"] = asdict(receipt)
                evidence["approval"] = original["action_id"]
            if original is not None and (directory / CRASH_PROBE).is_file():
                effect = next(
                    action
                    for action in (await owner.status()).actions
                    if action["id"] == original["action_id"]
                )
                evidence["effect"] = {
                    "owner": owner.ref.to_dict(),
                    "action_id": effect["id"],
                    "digest": effect["digest"],
                    "effect_key": effect["effect_key"],
                    "status": effect["status"],
                    "attempts": len(effect["attempts"]),
                }
                evidence["held_credits"] = (await root.diagnostics()).budget["held"]
            return evidence
    finally:
        for model in models.values():
            await model.aclose()
