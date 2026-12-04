import asyncio

import relf_agent as r


def test_local_unknown_write_matches_canonical_json_arguments(tmp_path):
    def write(arguments, context):
        if arguments["value"] is False:
            raise RuntimeError("response lost")
        return arguments

    async def run():
        tools = r.ToolRegistry()
        tools.register(
            r.ToolSpec("write", "Write", {"type": "object"}, effect="unqueryable_write"), write
        )
        spec = r.GraphWorkflowSpec("write", [r.GraphNode("apply", tool="write")])
        with r.LocalEngine(
            r.SQLiteStore(tmp_path / "execution.sqlite"), providers={}, tools=tools
        ) as engine:
            first = engine.submit(
                spec, {"value": False, "region": "west"}, command_id="first", budget=1
            ).run_id
            unknown = await engine.drive(first)
            assert unknown.state == "waiting_reconciliation"
            assert unknown.actions[0]["status"] == "outcome_unknown"

            repeat = engine.submit(
                spec, {"region": "west", "value": False}, command_id="repeat", budget=1
            ).run_id
            blocked = await engine.drive(repeat)
            assert blocked.state == "waiting_reconciliation"
            assert blocked.error == {
                "code": "prior_effect_unknown",
                "run_id": first,
                "action_id": unknown.actions[0]["id"],
            }

            different = engine.submit(
                spec, {"region": "west", "value": 0}, command_id="different", budget=1
            ).run_id
            completed = await engine.drive(different)
            assert completed.state == "succeeded"
            assert type(completed.actions[0]["result"]["value"]) is int

    asyncio.run(run())
