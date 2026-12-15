"""Model-originated specialist calls keep original managed child identities."""

import asyncio
import json
import os
import uuid

import httpx
import pytest

import relf_agent as r

ARGUMENTS = {
    "type": "object",
    "properties": {"product": {"type": "string"}},
    "required": ["product"],
    "additionalProperties": False,
}


class ManagerModel:
    identity = {"kind": "agent-tool-manager-fixture", "version": "1"}

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        self.calls.append((messages, tools))
        results = [message for message in messages if message["role"] == "tool"]
        if results:
            assert len(results) == 2
            values = {
                message["tool_call_id"]: json.loads(message["content"]) for message in results
            }
            assert values == {"catalog-call": "stock: blue", "pricing-call": "price: blue"}
            return r.ModelResponse(output="The blue item is available and priced.")
        assert {entry["function"]["name"] for entry in tools} == {"catalog", "pricing"}
        return r.ModelResponse(
            tool_calls=(
                r.ToolCall("catalog", {"product": "blue"}, "catalog-call"),
                r.ToolCall("pricing", {"product": "blue"}, "pricing-call"),
            )
        )


class Specialist:
    identity = {"kind": "agent-tool-specialist-fixture", "version": "1"}

    async def complete(self, messages, tools):
        role, task = messages[:2]
        assert json.loads(task["content"]) == {"product": "blue"}
        if tools and not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=(r.ToolCall("check_price", {}, "price-proof"),))
        return r.ModelResponse(output=f"{role['content']}: blue")


def definition(*, approval=False, max_steps=4, parameters=ARGUMENTS):
    return r.TeamSpec(
        "shopping",
        {
            "manager": r.AgentToolTeam.manager_agent(provider="manager"),
            "catalog": r.AgentSpec("catalog", "stock", provider="specialist"),
            "pricing": r.AgentSpec(
                "pricing", "price", ("check_price",) if approval else (), provider="specialist"
            ),
        },
        strategy="agent-tools",
        strategy_config={
            "manager": "manager",
            "tools": {
                name: {"description": label, "parameters": parameters}
                for name, label in (("catalog", "Check stock."), ("pricing", "Read price."))
            },
        },
        max_steps=max_steps,
        turn_history=max_steps,
        max_concurrency=2,
    )


def options(calls):
    return {
        "providers": {
            "manager": r.AgentToolModelProvider(ManagerModel(calls)),
            "specialist": Specialist(),
        },
        "tools": r.ToolRegistry(),
        "team_strategies": {"agent-tools": r.AgentToolTeam()},
    }


def test_manager_consumes_native_tool_results_and_owns_final_answer(tmp_path):
    async def run():
        calls = []
        engine = r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **options(calls))
        async with r.Runtime(engine, owned=True) as runtime:
            agent = runtime.create_agent(definition())
            handle = await agent.submit("Is the blue item available? How much?", command_id="one")
            completed = await handle.wait(wait_timeout=5, terminal_only=True)
            assert completed.snapshot.state == "succeeded", await handle.diagnostics()
            assert completed.snapshot.result == "The blue item is available and priced."
            assert len(calls) == 2
            assert calls[1][1] == []  # Only the final manager step remains.
            assert len((await handle.diagnostics()).workflow["children"]) == 4

    asyncio.run(run())


@pytest.mark.parametrize("reason", ["member", "arguments", "budget", "duplicates"])
def test_invalid_manager_delegation_fails_before_dispatch(tmp_path, reason):
    class BadManager:
        identity = {"kind": "invalid-agent-tool-manager-fixture", "version": "1", "case": reason}

        async def complete(self, messages, tools):
            return r.ModelResponse(
                tool_calls={
                    "member": (r.ToolCall("invented", {"product": "blue"}, "bad"),),
                    "arguments": (r.ToolCall("catalog", {"product": False}, "bad"),),
                    "budget": (
                        r.ToolCall("catalog", {"product": "blue"}, "one"),
                        r.ToolCall("pricing", {"product": "blue"}, "two"),
                    ),
                    "duplicates": (
                        r.ToolCall("catalog", {"product": "blue"}, "same"),
                        r.ToolCall("pricing", {"product": "blue"}, "same"),
                    ),
                }[reason]
            )

    async def run():
        components = options([])
        components["providers"]["manager"] = r.AgentToolModelProvider(BadManager())
        engine = r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **components)
        async with r.Runtime(engine, owned=True) as runtime:
            agent = runtime.create_agent(definition(max_steps=3 if reason == "budget" else 4))
            handle = await agent.submit("Invalid call test", command_id="one")
            assert (
                await handle.wait(wait_timeout=5, terminal_only=True)
            ).snapshot.state == "failed"
            rows = (await handle.diagnostics()).workflow["children"]
            assert [child["member"] for child in rows] == ["manager"]
            manager = await runtime.aattach(await runtime.areference(rows[0]["run_id"]))
            assert (await manager.status()).state == "succeeded"  # The model proposal was saved.

    asyncio.run(run())


@pytest.mark.parametrize("reuse_id", [False, True])
def test_manager_can_call_one_specialist_twice_with_distinct_native_identities(tmp_path, reuse_id):
    class TwoWaves:
        identity = {"kind": "agent-tool-two-waves-fixture", "version": "1", "reuse_id": reuse_id}

        async def complete(self, messages, tools):
            previous = [m["tool_call_id"] for m in messages if m["role"] == "tool"]
            if len(previous) == 2:
                assert previous == ["call-1", "call-2"]
                return r.ModelResponse(output="Two checks completed")
            call_id = "call-1" if not previous or reuse_id else "call-2"
            return r.ModelResponse(
                tool_calls=(r.ToolCall("catalog", {"product": "blue"}, call_id),)
            )

    async def run():
        components = options([])
        components["providers"]["manager"] = r.AgentToolModelProvider(TwoWaves())
        engine = r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **components)
        async with r.Runtime(engine, owned=True) as runtime:
            handle = await runtime.create_agent(definition(max_steps=5)).submit(
                "check", command_id="one"
            )
            finished = (await handle.wait(wait_timeout=5, terminal_only=True)).snapshot
            runs = (await handle.diagnostics()).workflow["children"]
            if reuse_id:
                assert finished.state == "failed"
                assert [entry["member"] for entry in runs] == ["manager", "catalog", "manager"]
            else:
                assert (finished.state, finished.result) == ("succeeded", "Two checks completed")
                assert [entry["member"] for entry in runs] == [
                    "manager",
                    "catalog",
                    "manager",
                    "catalog",
                    "manager",
                ]
                assert len({entry["run_id"] for entry in runs}) == 5

    asyncio.run(run())


def test_agent_tool_schema_rejects_a_remote_reference():
    from relf_agent.errors import ValidationError

    with pytest.raises(ValidationError, match="local pointers"):
        definition(parameters={"type": "object", "$ref": "https://example.test/schema"})


def test_native_chat_wire_preserves_group_and_original_tool_call_ids(tmp_path):
    wire = []

    async def chat(request):
        payload = json.loads(request.content)
        wire.append(payload)
        if len(wire) == 1:
            assert {tool["function"]["name"] for tool in payload["tools"]} == {"catalog", "pricing"}
            reply = {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": name + "-call",
                        "type": "function",
                        "function": {"name": name, "arguments": '{"product":"blue"}'},
                    }
                    for name in ("catalog", "pricing")
                ],
            }
        else:
            assert not payload.get("tools")
            assistant, left, right = payload["messages"][-3:]
            assert [call["id"] for call in assistant["tool_calls"]] == [
                "catalog-call",
                "pricing-call",
            ]
            assert left["role"] == right["role"] == "tool"
            assert (left["tool_call_id"], json.loads(left["content"])) == (
                "catalog-call",
                "stock: blue",
            )
            assert (right["tool_call_id"], json.loads(right["content"])) == (
                "pricing-call",
                "price: blue",
            )
            reply = {"role": "assistant", "content": "Combined native result"}
        return httpx.Response(
            200,
            json={
                "id": "fixture-completion",
                "choices": [{"message": reply}],
                "usage": {"prompt_tokens": 7, "completion_tokens": 5},
            },
        )

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(chat)) as client:
            base = r.OpenAIChatProvider("fixture", api_key="fixture", client=client)
            components = options([])
            components["providers"]["manager"] = r.AgentToolModelProvider(base)
            engine = r.LocalEngine(r.SQLiteStore(tmp_path / "native.sqlite"), **components)
            async with r.Runtime(engine, owned=True) as runtime:
                handle = await runtime.create_agent(definition()).submit(
                    "Combined?", command_id="one"
                )
                outcome = (await handle.wait(wait_timeout=5, terminal_only=True)).snapshot
                assert (outcome.state, outcome.result) == ("succeeded", "Combined native result")
        assert len(wire) == 2

    asyncio.run(run())


def assembly(calls, effects):
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True, context_parameter="context")
    async def check_price(*, context):
        effects.append(context.effect_key)
        return "price evidence"

    registry = r.ComponentRegistry()
    registry.register(
        "provider",
        "agent-tool-test",
        lambda config, _: ManagerModel(calls) if config["role"] == "manager" else Specialist(),
    )
    registry.register("tools", "agent-tool-test", lambda config, _: tools)
    providers = {
        "manager": {
            "adapter": "agent-tools",
            "config": {"provider": {"adapter": "agent-tool-test", "config": {"role": "manager"}}},
        },
        "specialist": {"adapter": "agent-tool-test", "config": {"role": "specialist"}},
    }
    components = {
        "tools": {"adapter": "agent-tool-test"},
        "team_strategies": {"adapter": "agent-tools"},
    }
    return registry, providers, components


async def paused(host, calls, effects):
    handle = await host.create_agent(definition(approval=True)).submit(
        "Check", command_id="workflow"
    )
    async with asyncio.timeout(20):
        wait = await handle.wait_for_control(wait_timeout=19)
    assert wait.wait_reason == "control_available" and not effects and len(calls) == 1, (
        await handle.diagnostics(),
        len(calls),
        effects,
    )
    (approval,) = wait.controls
    assert approval["kind"] == "approval"
    return handle.ref, approval


async def approve_original(host, ref, approval, calls, effects):
    root = await host.aattach(ref)
    assert await root.pending() == [approval]
    owner = await host.aattach(r.RunRef.from_dict(approval["ref"]))
    args = approval["action_id"], approval["digest"]
    command = await owner.approve(*args, command_id="approve-price")
    assert await owner.approve(*args, command_id="approve-price") == command
    result = (await root.wait(wait_timeout=24, terminal_only=True)).snapshot
    assert (result.state, result.result) == ("succeeded", "The blue item is available and priced.")
    assert len(calls) == 2 and len(effects) == 1
    children = (await root.diagnostics()).workflow["children"]
    assert owner.ref.run_id == next(c["run_id"] for c in children if c["member"] == "pricing")
    return children


def test_local_manager_profile_reopens_original_calls(tmp_path):
    async def run():
        calls, effects = [], []
        registry, providers, components = assembly(calls, effects)
        profile = r.RuntimeProfile("agent-tools", "1", providers, components)
        builder = r.RuntimeBuilder(registry, base_dir=tmp_path)
        db = tmp_path / "runs.sqlite"
        async with r.Runtime.from_profile(profile, db, builder=builder) as host:
            ref, approval = await paused(host, calls, effects)
        async with r.Runtime.from_profile(profile, db, builder=builder) as host:
            await approve_original(host, ref, approval, calls, effects)

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_manager_restores_original_tool_batch_after_worker_replacement(tmp_path):
    from temporalio.client import Client

    from relf_agent.temporal import replay_temporal_history

    async def run():
        calls, effects = [], []
        registry, providers, components = assembly(calls, effects)
        builder = r.TemporalRuntimeBuilder(registry, base_dir=tmp_path)
        profile = r.TemporalProfile("agent-tools", "1", providers, components)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "agent-tools-" + uuid.uuid4().hex
        scope = r.Scope("agent-tools", queue)
        for first in (True, False):
            composition = await builder.abuild(profile, scope=scope)
            try:
                if first:
                    release = composition.release
                else:
                    assert composition.release == release
                await composition.start_worker(client, task_queue=queue)
                engine = composition.create_engine(client, task_queue=queue, activity_timeout=10)
                async with r.Runtime.from_temporal(engine) as host:
                    if first:
                        ref, approval = await paused(host, calls, effects)
                    else:
                        children = await approve_original(host, ref, approval, calls, effects)
                if not first:
                    for run_id in [ref.run_id, *(child["run_id"] for child in children)]:
                        history = await client.get_workflow_handle(run_id).fetch_history()
                        await replay_temporal_history(history, namespace=client.namespace)
            finally:
                await composition.aclose()

    asyncio.run(asyncio.wait_for(run(), 80))
