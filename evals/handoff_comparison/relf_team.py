"""Drive the installed Local Team and its durable approval receipt."""

import json
from dataclasses import asdict

import relf_agent as r

from .fixture import INPUT_SCHEMA, WAITING, billing, encode, route, settle, task_for


class Provider:
    def __init__(self, member, directory):
        self.member, self.directory = member, directory
        self.identity = {"kind": "handoff-comparison", "member": member, "version": "1"}

    async def complete(self, messages, tools):
        payload = json.loads(next(m["content"] for m in messages if m["role"] == "user"))
        if self.member == "intake":
            return r.ModelResponse(output=route(self.directory, payload, None))
        assert self.member == "billing"
        results = [json.loads(m["content"]) for m in messages if m["role"] == "tool"]
        result = billing(self.directory, {"payload": payload, "wire": messages}, results)
        if result is None:
            return r.ModelResponse(tool_calls=[r.ToolCall("settle", payload, "settle-102")])
        return r.ModelResponse(output={"kind": "finish", "result": result})


def definition():
    return r.TeamSpec(
        "handoff-comparison",
        {
            "intake": r.AgentSpec(
                "intake",
                "Route billing cases",
                provider="intake",
                output_schema=r.HandoffTeam.output_schema("billing", "restricted"),
            ),
            "billing": r.AgentSpec(
                "billing",
                "Settle a case",
                ("settle",),
                provider="billing",
                output_schema=r.HandoffTeam.output_schema(),
            ),
            "restricted": r.AgentSpec("restricted", "Restricted support", provider="restricted"),
        },
        strategy="handoff",
        strategy_config={
            "entry": "intake",
            "routes": {"intake": ["billing"]},
            "input_schemas": {"billing": INPUT_SCHEMA},
        },
        child_budget=6,
    )


async def run(case, directory, phase):
    providers = {
        member: Provider(member, directory) for member in ("intake", "billing", "restricted")
    }
    tools = r.ToolRegistry()

    @tools.tool(name="settle", effect="idempotent_write", requires_approval=True)
    async def settle_case(case: str) -> dict:
        return settle(directory, case)

    engine = r.LocalEngine(
        r.SQLiteStore(directory / "execution.sqlite"),
        providers=providers,
        tools=tools,
        team_strategies={"handoff": r.HandoffTeam()},
    )
    checkpoint = directory / "checkpoint.json"
    async with r.Runtime(engine, owned=True) as host:
        if phase == "start":
            handle = await host.create_agent(definition()).submit(
                task_for(case), command_id="submit"
            )
            if case in WAITING:
                waiting = await handle.wait(wait_timeout=20)
                assert waiting.snapshot.state == "waiting_approval", waiting
                (approval,) = await handle.pending()
                checkpoint.write_text(encode({"ref": handle.ref.to_dict(), "approval": approval}))
                return {"state": "waiting_approval", "approval": approval["action_id"]}
        else:
            saved = json.loads(checkpoint.read_text())
            handle = await host.aattach(r.RunRef.from_dict(saved["ref"]))
            approval = saved["approval"]
            owner = await host.aattach(r.RunRef.from_dict(approval["ref"]))
            if phase == "resume":
                assert await handle.pending() == [approval]
            receipt = await owner.approve(
                approval["action_id"],
                approval["digest"],
                command_id="decision",
                approved=case == "approve",
            )

        result = (await handle.wait(wait_timeout=20, terminal_only=True)).snapshot
        response = {"state": result.state, "result": result.result, "error": result.error}
        if phase != "start":
            response["approval"] = approval["action_id"]
            response["receipt"] = asdict(receipt)
        if case == "deny":
            response["child_error"] = (await owner.status()).error
        return response
