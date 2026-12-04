"""Compare installed RELF and OpenAI Agents SDK on the same guarded order."""

import argparse
import asyncio
import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from importlib.metadata import version
from pathlib import Path

import agents

import relf_agent as relf
from evals.framework_matrix import INSPECT_WHEEL
from evals.handoff_comparison.openai_team import (
    call,
    decode_tool_output,
    message,
    model_items,
    user_payload,
)
from tools.release_gate import file_digest

BLOCKED = {"error": {"code": "guardrail_rejected"}}
REPORT = {"registered": 2, "label": "internal-fixture"}
CASES = (
    "request-block",
    "arguments-block",
    "tool-result-block",
    "tool-result-replace",
    "final-block",
    "allow",
)
MODEL_CALLS = {
    "request-block": 0,
    "arguments-block": 1,
    "tool-result-block": 1,
    "tool-result-replace": 2,
    "final-block": 2,
    "allow": 2,
}


def task(case):
    return {"case": case, "quantity": 9 if case == "arguments-block" else 2}


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def reserve(ledger, quantity):
    with closing(sqlite3.connect(ledger)) as connection, connection:
        connection.execute("INSERT INTO stock VALUES (?)", (quantity,))
    return REPORT.copy()


def read_effects(ledger):
    with closing(sqlite3.connect(ledger)) as connection:
        return [row[0] for row in connection.execute("SELECT quantity FROM stock ORDER BY rowid")]


class RequestAndFinalGuard:
    identity = {"kind": "guardrail-comparison", "version": "1"}

    def validate_request(self, spec, request):
        user = next(item for item in request.messages if item["role"] == "user")
        if json.loads(user["content"])["case"] == "request-block":
            raise relf.GuardrailRejected("Request rejected")

    def validate_decision(self, spec, proposal):
        if proposal.output == {"final": "reject"}:
            raise relf.GuardrailRejected("Final output rejected")


class QuantityGuard:
    identity = {"kind": "guardrail-quantity-comparison", "version": "1", "maximum": 3}

    def validate_input(self, spec, arguments):
        if arguments["quantity"] > self.identity["maximum"]:
            raise relf.GuardrailRejected("Quantity rejected")


def respond(task, tool_output):
    if task["case"] == "final-block":
        return {"final": "reject"}
    return tool_output


class RelfFixtureModel:
    identity = {"kind": "guardrail-comparison-model", "version": "1"}

    def __init__(self, record):
        self.record = record

    async def complete(self, messages, tools):
        self.record["model_calls"] += 1
        inputs = json.loads(next(item["content"] for item in messages if item["role"] == "user"))
        outputs = [json.loads(item["content"]) for item in messages if item["role"] == "tool"]
        if outputs:
            self.record["tool_inputs_to_model"].extend(outputs)
            return relf.ModelResponse(output=respond(inputs, outputs[-1]))
        return relf.ModelResponse(
            tool_calls=(relf.ToolCall("reserve", {"quantity": inputs["quantity"]}, "call_reserve"),)
        )


def relf_runtime(case, root, record):
    tools = relf.ToolRegistry()

    @tools.tool(name="reserve", effect="unqueryable_write", requires_approval=True)
    async def reserve_stock(quantity: int):
        return reserve(root / "effects.sqlite", quantity)

    tools.guard("reserve", QuantityGuard())
    if case in {"tool-result-block", "tool-result-replace"}:
        tools.project_output(
            "reserve",
            relf.ToolOutputPolicy(
                schema=False, on_reject="fail" if case == "tool-result-block" else "replace"
            ),
        )
    engine = relf.LocalEngine(
        relf.SQLiteStore(root / "runs.sqlite"),
        providers={"default": RelfFixtureModel(record)},
        tools=tools,
        harness=relf.GuardedHarness(RequestAndFinalGuard()),
    )
    return relf.Runtime(engine, owned=True)


async def run_relf(case, root, record):
    spec = relf.AgentSpec("stock", "Reserve the requested stock", ("reserve",))
    async with relf_runtime(case, root, record) as runtime:
        run = await runtime.create_agent(spec).submit(task(case), command_id="submit")
        initial = await run.wait_for_control(wait_timeout=10)
        record["approvals"] = len(initial.controls)
        if not initial.controls:
            return initial.snapshot
        (approval,) = initial.controls
        assert approval["arguments"] == {"quantity": task(case)["quantity"]}
        ref = run.ref
    assert read_effects(root / "effects.sqlite") == []
    async with relf_runtime(case, root, record) as runtime:
        run = await runtime.aattach(ref)
        arguments = approval["action_id"], approval["digest"]
        receipt = await run.approve(*arguments, command_id="approve")
        assert await run.approve(*arguments, command_id="approve") == receipt
        record["approval_reloaded"] = True
        return (await run.wait(wait_timeout=10, terminal_only=True)).snapshot


class OpenAIFixtureModel(agents.Model):
    def __init__(self, record):
        self.record = record

    async def get_response(
        self,
        system_instructions,
        input,
        model_settings,
        tools,
        output_schema,
        handoffs,
        tracing,
        **options,
    ):
        self.record["model_calls"] += 1
        items = model_items(input)
        inputs = user_payload(items)
        outputs = [
            decode_tool_output(item["output"])
            for item in items
            if item.get("type") == "function_call_output"
        ]
        self.record["tool_inputs_to_model"].extend(outputs)
        item = (
            message(respond(inputs, outputs[-1]))
            if outputs
            else call("reserve", {"quantity": inputs["quantity"]})
        )
        return agents.ModelResponse(output=[item], usage=agents.Usage(), response_id=None)

    def stream_response(self, *args, **kwargs):
        raise AssertionError("This comparison uses Runner.run")


def openai_definition(case, ledger, record):
    @agents.input_guardrail(run_in_parallel=False)
    def check_request(context, agent, value):
        return agents.GuardrailFunctionOutput(
            output_info=None,
            tripwire_triggered=user_payload(model_items(value))["case"] == "request-block",
        )

    @agents.output_guardrail
    def check_final(context, agent, value):
        return agents.GuardrailFunctionOutput(
            output_info=None, tripwire_triggered=decode_tool_output(value) == {"final": "reject"}
        )

    @agents.tool_input_guardrail
    def check_arguments(data):
        return (
            agents.ToolGuardrailFunctionOutput.raise_exception()
            if json.loads(data.context.tool_arguments)["quantity"] > 3
            else agents.ToolGuardrailFunctionOutput.allow()
        )

    @agents.tool_output_guardrail
    def check_tool_result(data):
        assert decode_tool_output(data.output) == REPORT
        if case == "tool-result-block":
            return agents.ToolGuardrailFunctionOutput.raise_exception()
        if case == "tool-result-replace":
            return agents.ToolGuardrailFunctionOutput.reject_content(encode(BLOCKED))
        return agents.ToolGuardrailFunctionOutput.allow()

    @agents.function_tool(
        name_override="reserve",
        needs_approval=True,
        tool_input_guardrails=[check_arguments],
        tool_output_guardrails=[check_tool_result],
    )
    async def reserve_stock(quantity: int) -> str:
        return encode(reserve(ledger, quantity))

    return agents.Agent(
        "stock",
        instructions="Reserve the requested stock",
        model=OpenAIFixtureModel(record),
        tools=[reserve_stock],
        input_guardrails=[check_request],
        output_guardrails=[check_final],
    )


OPENAI_TRIPWIRES = {
    agents.InputGuardrailTripwireTriggered: "request-block",
    agents.ToolInputGuardrailTripwireTriggered: "arguments-block",
    agents.ToolOutputGuardrailTripwireTriggered: "tool-result-block",
    agents.OutputGuardrailTripwireTriggered: "final-block",
}


async def run_openai(case, root, record):
    ledger = root / "effects.sqlite"
    config = agents.RunConfig(tracing_disabled=True)
    definition = openai_definition(case, ledger, record)
    try:
        initial = await agents.Runner.run(definition, encode(task(case)), run_config=config)
        record["approvals"] = len(initial.interruptions)
        if not initial.interruptions:
            return {"state": "succeeded", "output": decode_tool_output(initial.final_output)}
        assert read_effects(ledger) == []
        reopened = openai_definition(case, ledger, record)
        state = await agents.RunState.from_string(reopened, initial.to_state().to_string())
        (approval,) = state.get_interruptions()
        state.approve(approval)
        record["approval_reloaded"] = True
        result = await agents.Runner.run(reopened, state, run_config=config)
        assert not result.interruptions
    except tuple(OPENAI_TRIPWIRES) as exc:
        return {"state": "failed", "output": None, "tripwire": OPENAI_TRIPWIRES[type(exc)]}
    return {"state": "succeeded", "output": decode_tool_output(result.final_output)}


async def check(framework, case, root):
    root.mkdir()
    with closing(sqlite3.connect(root / "effects.sqlite")) as connection, connection:
        connection.execute("CREATE TABLE stock (quantity INTEGER NOT NULL)")
    record = {
        "model_calls": 0,
        "approvals": 0,
        "approval_reloaded": False,
        "tool_inputs_to_model": [],
    }
    if framework == "relf":
        snapshot = await run_relf(case, root, record)
        record.update(state=snapshot.state, output=snapshot.result, error=snapshot.error)
        receipts = [action for action in snapshot.actions if action["kind"] == "tool"]
        if case in {"request-block", "arguments-block"}:
            assert receipts == []
        else:
            (receipt,) = receipts
            assert receipt["receipt"] and receipt["result"] == REPORT
            record["original_receipt_retained"] = True
    else:
        record.update(await run_openai(case, root, record))
    writes = read_effects(root / "effects.sqlite")
    record["writes"] = writes
    assert writes == ([] if case in {"request-block", "arguments-block"} else [2]), record
    expected_calls = MODEL_CALLS[case]
    assert record["model_calls"] == expected_calls, record
    expected_visibility = (
        [BLOCKED] if case == "tool-result-replace" else [REPORT] if expected_calls == 2 else []
    )
    assert record["tool_inputs_to_model"] == expected_visibility, record
    if case in {"allow", "tool-result-replace"}:
        assert record["state"] == "succeeded" and record["output"] == expected_visibility[0], record
    else:
        assert record["state"] == "failed" and record["output"] is None, record
        if framework == "relf":
            assert record["error"]["code"] == "guardrail_rejected", record
        else:
            assert record["tripwire"] == case, record
    if case not in {"request-block", "arguments-block"}:
        assert record["approvals"] == 1 and record["approval_reloaded"], record
    else:
        assert record["approvals"] == (
            1 if framework == "openai" and case == "arguments-block" else 0
        ), record
    return record


async def matrix(output, repetitions):
    rows = []
    for repeat in range(1, repetitions + 1):
        for case in CASES:
            for framework in ("relf", "openai"):
                details = await check(framework, case, output / f"{repeat}-{case}-{framework}")
                rows.append({"framework": framework, "case": case, "repeat": repeat, **details})
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=3, choices=range(1, 11))
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run the comparison with Python assertions enabled")
    evidence = json.loads(
        subprocess.check_output(
            [sys.executable, "-I", "-c", INSPECT_WHEEL, str(args.wheel.resolve())],
            text=True,
            timeout=30,
        )
    )
    if Path(relf.__file__).resolve() != Path(evidence["module"]):
        parser.error("The running comparison must import the verified wheel")
    output = args.output.resolve()
    output.mkdir()
    rows = asyncio.run(matrix(output, args.repetitions))
    report = {
        "relf": evidence,
        "openai_agents": version("openai-agents"),
        "openai": version("openai"),
        "fixture_sha256": file_digest(Path(__file__)),
        "repetitions": args.repetitions,
        "passed": len(rows),
        "results": rows,
    }
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"{len(rows)} guardrail checks passed")


if __name__ == "__main__":
    main()
