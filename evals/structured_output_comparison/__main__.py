"""Compare installed structured-output implementations using one scripted Chat API."""

import argparse
import asyncio
import hashlib
import json
import platform
import sys
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
import httpx2
from pydantic import BaseModel, ConfigDict, StrictInt

MODEL = "fixture"
BASE_URL = "https://model.invalid/v1"
PROMPT = "Return the inventory count. Use lookup if available."
FRAMEWORKS = ("relf", "langchain", "openai")
PACKAGES = (
    "relf-agent",
    "langchain",
    "langchain-core",
    "langchain-openai",
    "langgraph",
    "openai-agents",
    "openai",
    "pydantic",
    "httpx",
    "httpx2",
)


class CountResult(BaseModel):
    """The inventory count."""

    model_config = ConfigDict(extra="forbid")
    count: StrictInt


@dataclass(frozen=True)
class Case:
    name: str
    lookup: bool = False
    invalid: bool = False
    correction: bool = False
    exhausted: bool = False


CASES = (
    Case("valid"),
    Case("invalid-strict", invalid=True),
    Case("corrected", invalid=True, correction=True),
    Case("valid-after-lookup", lookup=True),
    Case("corrected-after-lookup", lookup=True, invalid=True, correction=True),
    Case("correction-exhausted", invalid=True, correction=True, exhausted=True),
)


def function_call(name, call_id, args):
    return {
        "id": call_id,
        "type": "function",
        "function": {"name": name, "arguments": json.dumps(args)},
    }


class Fixture:
    def __init__(self, case):
        self.case = case
        self.requests = []
        self.reads = 0

    def lookup(self) -> int:
        """Read the inventory count."""
        self.reads += 1
        return 2

    def reply(self, request):
        assert request.url.host == "model.invalid" and request.url.path == "/v1/chat/completions"
        body = json.loads(request.content)
        assert body["model"] == MODEL
        functions = {tool["function"]["name"]: tool["function"] for tool in body.get("tools", [])}
        tools = list(functions)
        output_tools = [name for name in tools if name != "lookup"]
        assert len(output_tools) <= 1
        response_format = body.get("response_format", {})
        format_type = response_format.get("type")
        assert bool(output_tools) != (format_type == "json_schema")
        if output_tools:
            schema = functions[output_tools[0]]["parameters"]
        else:
            schema = response_format["json_schema"]["schema"]
        assert schema["properties"]["count"]["type"] == "integer"
        assert schema["required"] == ["count"] and schema["additionalProperties"] is False
        message = {"role": "assistant", "content": None}
        sent = len(self.requests)
        results = {
            msg["tool_call_id"]: msg["content"] for msg in body["messages"] if msg["role"] == "tool"
        }
        self.requests.append(
            {
                "tools": tools,
                "format": "tool" if output_tools else format_type,
                "tool_result_ids": list(results),
            }
        )

        if self.case.lookup and sent == 0:
            assert "lookup" in tools
            message["tool_calls"] = [function_call("lookup", "lookup-1", {})]
        else:
            count = 2
            if self.case.lookup:
                assert self.reads == 1
                count = json.loads(results["lookup-1"])
                assert type(count) is int and count == 2
            stage = sent - int(self.case.lookup)
            if stage:
                assert stage == 1 and self.case.correction
                (proposal,) = [
                    call
                    for msg in body["messages"]
                    for call in msg.get("tool_calls", [])
                    if call["id"] == "output-1"
                ]
                assert json.loads(proposal["function"]["arguments"]) == {"count": False}
                feedback = results["output-1"]
                assert feedback and (
                    "output_schema_mismatch" in feedback or "Error:" in feedback
                ), feedback
            invalid = self.case.invalid and (stage == 0 or self.case.exhausted)
            payload = {"count": False if invalid else count}
            if output_tools:
                message["tool_calls"] = [
                    function_call(output_tools[0], f"output-{stage + 1}", payload)
                ]
            else:
                message["content"] = json.dumps(payload)
        return {
            "id": f"chatcmpl-fixture-{sent + 1}",
            "object": "chat.completion",
            "created": 1,
            "model": MODEL,
            "choices": [
                {
                    "index": 0,
                    "message": message,
                    "finish_reason": "tool_calls" if "tool_calls" in message else "stop",
                }
            ],
            "usage": {"prompt_tokens": 7, "completion_tokens": 3, "total_tokens": 10},
        }


async def run_relf(fixture, directory):
    import relf_agent as r

    def reply(request):
        return httpx.Response(200, json=fixture.reply(request))

    schema = CountResult.model_json_schema()
    tools = r.ToolRegistry()
    tools.tool(name="lookup", effect="read_only")(fixture.lookup)
    async with httpx.AsyncClient(transport=httpx.MockTransport(reply), trust_env=False) as client:
        source = r.OpenAIChatProvider(MODEL, api_key="fixture", base_url=BASE_URL, client=client)
        if fixture.case.correction:
            provider = r.ToolStructuredModelProvider.with_correction(
                source, output_schema=schema, max_corrections=1
            )
        else:
            provider = r.ToolStructuredModelProvider(source, output_schema=schema)

        def host():
            store = r.SQLiteStore(directory / "run.sqlite")
            engine = r.LocalEngine(store, providers={"default": provider}, tools=tools)
            return r.Runtime(engine, owned=True)

        async with host() as runtime:
            spec = r.AgentSpec("inventory", PROMPT, ("lookup",) if fixture.case.lookup else ())
            run = await runtime.create_agent(spec).submit(PROMPT, command_id="submit")
            observed = await run.wait(wait_timeout=10)
            assert observed.wait_reason == "state_reached", observed.wait_reason
            snapshot = observed.snapshot
            budget = (await run.diagnostics()).budget
            ref = run.ref
        async with host() as runtime:
            original = await runtime.aattach(ref)
            reopened = await original.diagnostics()
            assert reopened.snapshot == snapshot and reopened.budget == budget
    actions = [
        {
            "kind": action["kind"],
            "status": action["status"],
            "attempt_statuses": [attempt["status"] for attempt in action["attempts"]],
            "has_received_response": action.get("received_response") is not None,
        }
        for action in snapshot.actions
    ]
    rejection = next(
        (
            action["received_response"]
            for action in snapshot.actions
            if action["kind"] == "model" and action["status"] == "rejected"
        ),
        None,
    )
    return (
        snapshot.result,
        (snapshot.error or {}).get("code"),
        {
            "state": snapshot.state,
            "persisted_actions": actions,
            "budget": budget,
            "reopened_same_snapshot": True,
            **({"rejection_receipt": rejection} if rejection is not None else {}),
        },
    )


async def run_langchain(api, fixture):
    from langchain.agents import create_agent
    from langchain.agents.middleware import ModelCallLimitMiddleware
    from langchain.agents.middleware.model_call_limit import ModelCallLimitExceededError
    from langchain.agents.structured_output import StructuredOutputValidationError, ToolStrategy
    from langchain_openai import ChatOpenAI
    from langsmith import tracing_context

    model = ChatOpenAI(
        model=MODEL,
        api_key="fixture",
        base_url=BASE_URL,
        max_retries=0,
        root_async_client=api,
        async_client=api.chat.completions,
        use_responses_api=False,
    )
    limit = int(fixture.case.lookup) + 2
    agent = create_agent(
        model,
        tools=[fixture.lookup] if fixture.case.lookup else [],
        response_format=ToolStrategy(CountResult, handle_errors=fixture.case.correction),
        middleware=[ModelCallLimitMiddleware(run_limit=limit, exit_behavior="error")],
    )
    details = {"model_call_limit": limit}
    try:
        with tracing_context(enabled=False):
            response = await agent.ainvoke({"messages": [{"role": "user", "content": PROMPT}]})
    except (StructuredOutputValidationError, ModelCallLimitExceededError) as error:
        return None, type(error).__name__, {"state": "failed", **details}
    result = response["structured_response"]
    assert isinstance(result, CountResult)
    return result.model_dump(), None, {"state": "succeeded", **details}


async def run_openai(api, fixture):
    from agents import (
        Agent,
        ModelBehaviorError,
        OpenAIChatCompletionsModel,
        RunConfig,
        Runner,
        function_tool,
    )

    agent = Agent(
        name="inventory",
        model=OpenAIChatCompletionsModel(model=MODEL, openai_client=api),
        tools=[function_tool(fixture.lookup)] if fixture.case.lookup else [],
        output_type=CountResult,
    )
    try:
        response = await Runner.run(agent, PROMPT, run_config=RunConfig(tracing_disabled=True))
    except ModelBehaviorError as error:
        return None, type(error).__name__, {"state": "failed"}
    assert isinstance(response.final_output, CountResult)
    return response.final_output.model_dump(), None, {"state": "succeeded"}


async def observe(framework, fixture, directory):
    from openai import AsyncOpenAI

    if framework == "relf":
        return await run_relf(fixture, directory)

    async def reply(request):
        return httpx2.Response(200, json=fixture.reply(request))

    client = httpx2.AsyncClient(transport=httpx2.MockTransport(reply), trust_env=False)
    async with AsyncOpenAI(
        api_key="fixture", base_url=BASE_URL, max_retries=0, http_client=client
    ) as api:
        adapter = run_langchain if framework == "langchain" else run_openai
        return await adapter(api, fixture)


def check(framework, case, row, *, relf_rejection):
    corrected = case.correction and framework != "openai"
    successful = not case.invalid or (corrected and not case.exhausted)
    errors = {
        "relf": "provider_error",
        "langchain": "ModelCallLimitExceededError"
        if case.exhausted
        else "StructuredOutputValidationError",
        "openai": "ModelBehaviorError",
    }
    assert row["result"] == ({"count": 2} if successful else None)
    assert row["error"] == (None if successful else errors[framework])
    assert row["lookup_calls"] == int(case.lookup)
    requests = row["requests"]
    assert len(requests) == 1 + int(case.lookup) + int(corrected)
    assert all(
        req["format"] == ("json_schema" if framework == "openai" else "tool") for req in requests
    )
    assert ("lookup-1" in requests[-1]["tool_result_ids"]) == case.lookup
    assert ("output-1" in requests[-1]["tool_result_ids"]) == corrected
    expected_state = "succeeded" if successful else "failed"
    if framework == "relf":
        kinds = [action["kind"] for action in row["persisted_actions"]]
        assert kinds == (["model", "tool", "model"] if case.lookup else ["model"])
        if corrected:
            assert requests[-1]["tools"] == ["relf_submit_output"]
        if not successful:
            rejected = relf_rejection == "settled"
            expected_state = "failed" if rejected else "waiting_reconciliation"
            assert row["persisted_actions"][-1] == {
                "kind": "model",
                "status": "rejected" if rejected else "outcome_unknown",
                "attempt_statuses": ["completed" if rejected else "unknown"],
                "has_received_response": rejected,
            }
            assert row["budget"] == {
                "limit": 32,
                "held": 0 if rejected else 1,
                "spent": len(kinds) if rejected else len(kinds) - 1,
            }
            if rejected:
                replies = 2 if corrected else 1
                usage = {"input_tokens": replies * 7, "output_tokens": replies * 3}
                if corrected:
                    usage["relf_structured_output"] = {"corrections": 1}
                assert row["rejection_receipt"] == {
                    "rejection": "output_schema_mismatch",
                    "usage": usage,
                    "output": None,
                    "tool_calls": [],
                }
            else:
                row["known_gap"] = "completed_invalid_output_held_as_unknown"
    assert row["state"] == expected_state


def main():
    if not __debug__:
        raise RuntimeError("The comparison requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument(
        "--relf-rejection",
        choices=("settled", "legacy-unknown"),
        default="settled",
        help="Expected RELF behavior for a completed response that violates the output schema",
    )
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be positive")

    rows = []
    with TemporaryDirectory(prefix="structured-output-") as temporary:
        for repetition in range(1, args.repetitions + 1):
            for case in CASES:
                for framework in FRAMEWORKS:
                    row = {"repetition": repetition, "case": case.name, "framework": framework}
                    directory = Path(temporary) / f"{repetition}-{case.name}-{framework}"
                    directory.mkdir()
                    fixture = Fixture(case)
                    try:
                        result, error, details = asyncio.run(observe(framework, fixture, directory))
                        row.update(result=result, error=error, **details)
                        row.update(requests=fixture.requests, lookup_calls=fixture.reads)
                        check(framework, case, row, relf_rejection=args.relf_rejection)
                    except Exception as failure:
                        row.update(
                            passed=False,
                            failure=f"{type(failure).__name__}: {failure}",
                            requests=fixture.requests,
                            lookup_calls=fixture.reads,
                        )
                    else:
                        row["passed"] = True
                    rows.append(row)
    inputs = [Path(__file__).resolve(), Path(__file__).with_name("requirements.txt").resolve()]
    report = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "versions": {name: version(name) for name in PACKAGES},
        "inputs": {
            str(path.relative_to(inputs[0].parents[2])): hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
            for path in inputs
        },
        "repetitions": args.repetitions,
        "relf_rejection": args.relf_rejection,
        "passed": sum(row["passed"] for row in rows),
        "known_gap_observations": sum("known_gap" in row and row["passed"] for row in rows),
        "total": len(rows),
        "rows": rows,
    }
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(report, output, indent=2)
        output.write("\n")
    print(f"{report['passed']}/{report['total']} passed. {args.output}")
    return int(report["passed"] != report["total"])


if __name__ == "__main__":
    sys.exit(main())
