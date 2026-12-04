"""Run the task through RELF's real Local Team, SQLite and approval controls."""

import json

import relf_agent as r

from .fixture import MEMBERS, TASKS, business_turn, choose, encode, record, terminal


class Provider:
    def __init__(self, member, mode, directory):
        self.member = member
        self.mode = mode
        self.directory = directory
        self.identity = {"kind": "team-comparison", "version": "1", "member": member}

    async def complete(self, messages, tools):
        request = json.loads(next(m["content"] for m in messages if m["role"] == "user"))
        task = request["task"]
        turns = [{key: row[key] for key in ("member", "result")} for row in request["turns"]]
        if self.member == "chooser":
            candidates = [row["member"] for row in request["candidates"]]
            selected = choose(task, turns)
            record(
                self.directory,
                event="selection",
                candidates=candidates,
                member=selected,
                seen=turns,
            )
            if selected is None:
                assert request["may_finish"]
                return r.ModelResponse(output={"kind": "finish"})
            assert selected in candidates
            return r.ModelResponse(output={"kind": "select", "member": selected})

        if (
            self.member == "reviewer"
            and len(turns) == 1
            and not any(m["role"] == "tool" for m in messages)
        ):
            record(self.directory, event="approval_requested")
            return r.ModelResponse(tool_calls=(r.ToolCall("proof", {}, "first-review"),))
        result = business_turn(self.directory, self.member, task, turns)
        if self.mode == "round-robin" and self.member == "reviewer":
            return r.ModelResponse(
                output={"kind": "finish" if terminal(result) else "continue", "result": result}
            )
        return r.ModelResponse(output=result)


def definition(mode):
    members = {
        "writer": r.AgentSpec("writer", "Draft the change", provider="writer"),
        "reviewer": r.AgentSpec(
            "reviewer",
            "Review the change",
            ("proof",),
            provider="reviewer",
            output_schema=r.RoundRobinTeam.output_schema() if mode == "round-robin" else None,
        ),
    }
    if mode == "round-robin":
        config = {"finish_members": ["reviewer"]}
    else:
        members["clarifier"] = r.AgentSpec("clarifier", "Clarify the target", provider="clarifier")
        members["chooser"] = r.ModelSelectorTeam.selector_agent(provider="chooser")
        config = {"selector": "chooser"}
    return r.TeamSpec(
        "team-comparison",
        members,
        strategy=mode,
        strategy_config=config,
        max_steps=12 if mode == "model-selector" else 6,
        turn_history=6,
        child_budget=4,
    )


async def run(mode, task_name, directory, phase):
    registry = r.ComponentRegistry()
    registry.register(
        "provider", "fixture", lambda config, _: Provider(config["member"], mode, directory)
    )
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True, context_parameter="context")
    async def proof(*, context):
        record(directory, event="proof_read", effect_key=context.effect_key)
        return {"checked": True}

    registry.register("tools", "fixture", lambda _config, _context: tools)
    providers = {
        name: {"adapter": "fixture", "config": {"member": name}} for name in (*MEMBERS, "chooser")
    }
    components = {"tools": {"adapter": "fixture"}, "team_strategies": {"adapter": mode}}
    profile = r.RuntimeProfile("team-comparison", "1", providers, components)
    builder = r.RuntimeBuilder(registry, base_dir=directory)
    checkpoint = directory / "checkpoint.json"
    async with r.Runtime.from_profile(
        profile, directory / "runs.sqlite", builder=builder
    ) as runtime:
        if phase == "resume":
            saved = json.loads(checkpoint.read_text())
            handle = await runtime.aattach(r.RunRef.from_dict(saved["ref"]))
            approval = saved["approval"]
            assert handle.ref.to_dict() == saved["ref"]
            assert await handle.pending() == [approval]
            owner = await runtime.aattach(r.RunRef.from_dict(approval["ref"]))
            args = (approval["action_id"], approval["digest"])
            receipt = await owner.approve(*args, command_id="approve-proof")
            assert await owner.approve(*args, command_id="approve-proof") == receipt
            record(directory, event="duplicate_approval_same_receipt")
        else:
            handle = await runtime.create_agent(definition(mode)).submit(
                TASKS[task_name], command_id="start", budget=48
            )

        paused = phase == "start" and task_name == "revision"
        result = await handle.wait(wait_timeout=25, terminal_only=not paused)
        if paused:
            assert result.snapshot.state == "waiting_approval", result
            (approval,) = await handle.pending()
            checkpoint.write_text(encode({"ref": handle.ref.to_dict(), "approval": approval}))
            return {"state": "waiting_approval"}
        assert result.snapshot.state == "succeeded", result
        assert not await handle.pending()
        return {"state": "succeeded", "result": result.snapshot.result}
