"""Only validated, pinned argument values can use a tool approval exemption."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError

from .http_tool_fixture import endpoint
from .test_record_stream import approved, pending_count
from .test_tool_source_approval_feedback import ADAPTERS, declaration

EXEMPTION = {
    "type": "object",
    "properties": {"amount": {"type": "integer", "maximum": 100}},
    "required": ["amount"],
}


class Provider:
    identity = {"kind": "tool-approval-exemption-test", "version": "1"}

    async def complete(self, messages, tools):
        result = next((item["content"] for item in messages if item["role"] == "tool"), None)
        if result is not None:
            return r.ModelResponse(json.loads(result))
        return r.ModelResponse(
            tool_calls=[r.ToolCall("transfer", json.loads(messages[1]["content"]), "transfer")]
        )


def registered_tools(effects, exemption=EXEMPTION):
    tools = r.ToolRegistry()

    @tools.tool(
        effect="idempotent_write",
        requires_approval=True,
        approval_exemption=exemption,
    )
    async def transfer(amount: int = 500) -> dict:
        """Transfer the synthetic amount."""
        effects.append(amount)
        return {"transferred": amount}

    return tools


def test_configured_schema_exempts_original_action(tmp_path):
    async def run():
        calls = []
        tools = r.ToolRegistry()
        tools.register(
            r.ToolSpec(
                "transfer",
                "Transfer",
                {"type": "object", "properties": {"amount": {"type": "integer"}}},
                effect="read_only",
                requires_approval=True,
                config={"approval_exemption": EXEMPTION},
            ),
            lambda args, ctx: calls.append(args["amount"]) or {"transferred": args["amount"]},
        )
        with r.LocalEngine(
            r.SQLiteStore(tmp_path / "rules.sqlite"), providers={"default": Provider()}, tools=tools
        ) as engine:
            handle = engine.submit(
                r.AgentSpec("payer", "Pay", ("transfer",)), {"amount": 100}, command_id="small"
            )
            done = await engine.drive(handle.run_id)
            assert (done.state, done.result) == ("succeeded", {"transferred": 100}), done
            assert calls == [100]

    asyncio.run(run())


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_declared_source_policy_validates_optional_exemption(tmp_path, adapter):
    declared, policy = declaration(adapter, tmp_path, "http://127.0.0.1:1/fixed")
    policy.update(requires_approval=True, approval_exemption=EXEMPTION)
    r.ComponentRegistry().prepare("tools", declared)
    policy["approval_exemption"] = {"$ref": "https://example.invalid/approval"}
    with pytest.raises(ValidationError, match="Approval exemption"):
        r.ComponentRegistry().prepare("tools", declared)


@pytest.mark.parametrize("config", [{"delegated_runner": {}}, {"node_executor": {}}])
def test_managed_tool_roles_cannot_declare_an_exemption(config):
    with pytest.raises(ValidationError, match="regular tool"):
        r.ToolSpec(
            "reserved",
            "Reserved",
            {"type": "object"},
            requires_approval=True,
            config={**config, "approval_exemption": EXEMPTION},
        )


def test_exemption_is_detached_and_requires_an_approval_tool():
    rules = {"properties": {"amount": {"maximum": 100}}, "required": ["amount"]}
    spec = r.ToolSpec(
        "transfer",
        "Transfer",
        {"type": "object"},
        requires_approval=True,
        config={"approval_exemption": rules},
    )
    rules["properties"]["amount"]["maximum"] = 500
    assert spec.config["approval_exemption"]["properties"]["amount"]["maximum"] == 100
    with pytest.raises(ValidationError, match="explicit approval"):
        r.ToolPolicy(version="1", requires_approval=False, approval_exemption=rules)


def test_compensation_keeps_unconditional_review():
    from relf_agent.workflow_compensation import validate_compensation_tools

    nodes = [
        {"id": "send", "tool": "send"},
        {"id": "abort", "tool": "abort", "compensates": "send"},
    ]
    registered = {
        "send": {"effect": "idempotent_write"},
        "abort": {"effect": "idempotent_write", "requires_approval": True},
    }
    validate_compensation_tools(nodes, registered)
    registered["abort"]["config"] = {"approval_exemption": EXEMPTION}
    with pytest.raises(ValidationError, match="Compensation write requires explicit approval"):
        validate_compensation_tools(nodes, registered)


def test_http_profile_executes_only_the_declared_exempt_arguments(tmp_path):
    async def run(url, effects):
        tool, policy = declaration("http-json", tmp_path, url + "/normal")
        policy.update(
            requires_approval=True,
            approval_exemption={"properties": {"value": {"const": 7}}, "required": ["value"]},
        )
        profile = r.RuntimeProfile(
            "approved-http", "1", {"default": {"adapter": "offline-echo"}}, {"tools": tool}
        )
        spec = r.GraphWorkflowSpec(
            "query", [r.GraphNode("read", tool="http_read")], output=r.ValueRef("read")
        )
        async with await r.RuntimeBuilder().abuild(profile, tmp_path / "http.sqlite") as engine:
            small = engine.submit(spec, {"value": 7}, command_id="exempt")
            outcome = await engine.drive(small.run_id)
            assert (outcome.state, outcome.result) == ("succeeded", {"value": 7}), outcome
            large = engine.submit(spec, {"value": 8}, command_id="review")
            assert (await engine.drive(large.run_id)).state == "waiting_approval"
            assert len(effects) == 1

    with endpoint() as (url, effects, _, _):
        asyncio.run(run(url, effects))


def test_reopening_with_a_different_exemption_cannot_dispatch_a_parked_call(tmp_path):
    async def run():
        db = tmp_path / "pinned.sqlite"
        effects = []
        spec = r.AgentSpec("payer", "Pay", ("transfer",))
        provider = Provider()
        with r.LocalEngine(
            r.SQLiteStore(db), providers={"default": provider}, tools=registered_tools(effects)
        ) as engine:
            handle = engine.submit(spec, {}, command_id="parked")
            assert (await engine.drive(handle.run_id)).state == "waiting_approval"
        expanded = {"properties": {"amount": {"maximum": 1000}}, "required": ["amount"]}
        with r.LocalEngine(
            r.SQLiteStore(db),
            providers={"default": provider},
            tools=registered_tools(effects, expanded),
        ) as engine:
            with pytest.raises(DefinitionMismatch):
                await engine.drive(handle.run_id)
            assert engine.status(handle.run_id).state == "waiting_approval"
        assert effects == []

    asyncio.run(run())


def test_recorded_review_cannot_be_reclassified_as_exempt(tmp_path, monkeypatch):
    from relf_agent import tool_approval

    async def run():
        effects = []
        tools = registered_tools(effects)
        options = {"providers": {"default": Provider()}, "tools": tools}
        path = tmp_path / "existing-review.sqlite"
        with r.LocalEngine(r.SQLiteStore(path), **options) as engine:
            spec = r.AgentSpec("payer", "Pay", ("transfer",))
            with monkeypatch.context() as previous:
                previous.setattr(tool_approval, "requires_tool_approval", lambda *args: True)
                handle = engine.submit(spec, {"amount": 100}, command_id="existing-review")
                pending = await engine.drive(handle.run_id)
                assert pending.state == "waiting_approval"
                (original,) = pending.pending
        with r.LocalEngine(r.SQLiteStore(path), **options) as engine:
            parked = await engine.drive(handle.run_id)
            assert parked.state == "waiting_approval" and parked.pending == pending.pending
            assert effects == []
            command = (handle.run_id, original["action_id"], original["digest"])
            assert engine.approve(*command, command_id="approve") == engine.approve(
                *command, command_id="approve"
            )
            outcome = await engine.drive(handle.run_id)
            assert outcome.state == "succeeded" and outcome.result == {"transferred": 100}
            assert effects == [100]

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["local", "temporal"])
@pytest.mark.parametrize("shape", ["agent", "direct"])
def test_exempt_and_reviewed_calls_preserve_the_original_authority(tmp_path, backend, shape):
    remote = backend == "temporal"
    if remote and not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires actual Temporal")

    async def run():
        effects = []
        tools = registered_tools(effects)
        providers = {"default": Provider()}
        if shape == "direct":
            spec = r.GraphWorkflowSpec(
                "pay", [r.GraphNode("send", tool="transfer")], output=r.ValueRef("send")
            )
        else:
            spec = r.AgentSpec("payer", "Pay", ("transfer",))
        if remote:
            from temporalio.client import Client

            from .test_temporal_engine import JournalContractFixture

            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "approval-exemption-" + uuid.uuid4().hex
            execution = r.TemporalRuntime(
                providers=providers,
                tools=tools,
                journal=JournalContractFixture(),
                enable_workflow_tools=shape == "direct",
            )
            engine = r.TemporalEngine(
                client,
                task_queue=queue,
                scope=r.Scope("exemption", queue),
                release=execution.orchestration_release,
                activity_timeout=10,
            )

            @asynccontextmanager
            async def opened():
                async with (
                    r.build_temporal_worker(client, task_queue=queue, runtime=execution),
                    r.Runtime.from_temporal(engine) as runtime,
                ):
                    yield runtime
        else:

            @asynccontextmanager
            async def opened():
                local = r.LocalEngine(
                    r.SQLiteStore(tmp_path / "runs.sqlite"), providers=providers, tools=tools
                )
                async with r.Runtime(local, owned=True) as runtime:
                    yield runtime

        try:
            histories = set()
            async with opened() as host:
                entry = host.create_agent(spec)
                small = await entry.submit({"amount": 100}, command_id="small")
                done = (await small.wait(wait_timeout=20)).snapshot
                assert (done.state, done.result) == ("succeeded", {"transferred": 100}), done
                assert effects == [100]
                if remote and shape == "direct":
                    (child,) = (await small.diagnostics()).workflow["children"]
                    histories.add(child["run_id"])
                large = await entry.submit({}, command_id="default-amount")
                (target,) = await pending_count(large, 1, state="waiting_approval")
                ref = large.ref
                owner = await host.aattach(r.RunRef.from_dict(target["ref"]))
                original = next(
                    action
                    for action in (await owner.status()).actions
                    if action["id"] == target["action_id"]
                )
                assert original["arguments"] == {"amount": 500} and original["attempts"] == []
                assert effects == [100]
            async with opened() as host:
                large = await host.aattach(ref)
                assert await large.pending() == [target]
                await approved(host, target)
                done = (await large.wait(wait_timeout=20, terminal_only=True)).snapshot
                assert (done.state, done.result) == ("succeeded", {"transferred": 500}), done
                assert effects == [100, 500]
            if remote:
                histories.update({small.ref.run_id, ref.run_id, target["ref"]["run_id"]})
                for run_id in histories:
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / (run_id + ".json")).write_text(history.to_json(), encoding="utf-8")
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            if remote:
                await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 90))
